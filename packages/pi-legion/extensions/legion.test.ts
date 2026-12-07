import {
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  jest,
  mock,
  setSystemTime,
  spyOn,
  test,
} from "bun:test";
import { readFileSync } from "node:fs";
import { cp, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import {
  githubDefaultBranchWorkflowSubject,
  type IssueKey,
  isGithubDefaultBranchWorkflowSubject,
  LEGION_ROLES,
  type LegionRole,
  LISTENER_CALL_ATTEMPTS,
  roleToken,
  slackMentionTopic,
} from "@legion/contracts";
import { daemonContract } from "@legion/contracts/daemon-contract";
import {
  LegionCapabilityReport,
  type LegionCapabilityReportBody,
  type LegionControllerRegistration,
} from "@legion/contracts/legion-api";
import { deliverSubject } from "@legion/envoy-client/consumer-delivery";
import { sessionDirectory } from "@legion/envoy-client/dispatch-session-directory";
import { readSessionTitle } from "@legion/envoy-client/dispatch-session-state";
import { projectRefusal } from "@legion/envoy-client/test/subscribe-answer";
import { noteInjectedUserTurn, noteTypedUserTurn } from "@legion/pi-shared/injected-user-turns";
import {
  ENVOY_PLUGIN_INTERFACE_KEY,
  ENVOY_PLUGIN_INTERFACE_VERSION,
  type EnvoyPluginInterface,
  envoyPluginInterface,
  LEGACY_LEGION_LOADED_KEY,
  LOCAL_ENVOY_NOTICE,
  resetEnvoyPluginInterfaceForTests,
} from "@legion/pi-shared/interface";
import { OWED_READ_BOUND_MS } from "@legion/pi-shared/phase-reminder";
import {
  owedReminder,
  PHASE_STALL_ENTRY,
  reminderText,
  restorePhaseStallEntry,
} from "@legion/pi-shared/phase-stall";
import type {
  AsyncJobSnapshot,
  CommandContext,
  HostModel,
  PiApi,
  RegisteredTool,
  SessionContext,
  ZodNumberProperty,
} from "@legion/pi-shared/pi-types";
import { ACTIVITY_REPORT_BOUND_MS } from "@legion/pi-shared/session-activity";
import { DEFAULT_STALL_LIMITS } from "@legion/pi-shared/stall-limits";
import {
  STALL_EXIT_CODE,
  type StallCall,
  type StallProcessTree,
  type StallWatchdogProcesses,
} from "@legion/pi-shared/stall-watchdog";
import { answersNever } from "@legion/pi-shared/test/daemon-state";
import { hostAgentRegistryMock, testAgentRoster } from "@legion/pi-shared/test/host-registry";
import { deliveryFor } from "@legion/pi-shared/test/omp-harness";
import { bunCacheOff } from "@legion/test-fixtures/bun-child-environment";
import { restoreEnvironment } from "@legion/test-fixtures/environment";
import { turn, turnsUntil } from "@legion/test-fixtures/fake-clock";
import { fixtureSecret } from "@legion/test-fixtures/fixture-secret";
import { skipWithout } from "@legion/test-fixtures/host-tools";
import {
  temporaryDirectories,
  temporaryDirectory,
} from "@legion/test-fixtures/temporary-directories";
import { versionControlEnvironment } from "@legion/test-fixtures/version-control-environment";
import { settled, timeLeft, until } from "@legion/test-fixtures/wait";
import { logger } from "@oh-my-pi/pi-utils";
import type { ConnectionOptions, NatsConnection } from "nats";
import type envoyEntryDefault from "../../pi-envoy/extensions/envoy";
import type { resetNatsConnectForTests as ResetNatsConnectForTests } from "../../pi-envoy/extensions/envoy";
import pkg from "../package.json";
import {
  type CapabilityHost,
  ENVOY_TOOL_NAMES,
  LIVE_CAPABILITIES,
  type SearchQueryResult,
} from "../src/capability-report";
import {
  CAPABILITY_ATTEMPTS,
  CAPABILITY_FIRST_DUE_TICK,
  CAPABILITY_RETRY_TICKS,
} from "../src/capability-schedule";
import { classifySession } from "../src/classify";
import { STALL_RESTART_MESSAGE } from "../src/stall-abort";
import {
  STALL_WATCH_ENTRY,
  type StallEvidenceRecord,
  type StallStepTranscript,
  type StallWatchRecord,
} from "../src/stall-evidence";
import { stallExitsFile } from "../src/stall-exits";
import type legionEntryDefault from "./legion";
import type {
  setLegionBootstrapExitForTests as SetLegionBootstrapExitForTests,
  setLegionCapabilityBudgetsForTests as SetLegionCapabilityBudgetsForTests,
  setLegionCapabilityHostForTests as SetLegionCapabilityHostForTests,
  setLegionCapabilitySendTimeoutForTests as SetLegionCapabilitySendTimeoutForTests,
  setLegionStallProcessesForTests as SetLegionStallProcessesForTests,
} from "./legion";

// The contract this build speaks, as `legion.ts` reads it (`daemonContract`): this checkout's.
const PLUGIN_CONTRACT = daemonContract(pkg, import.meta.dir);

// The consumer answer every registration here is given is the harness's (`deliveryFor`), shared
// with the tests that run the real binary.

const natsConnections: {
  readonly name: string;
  readonly subjects: string[];
  readonly unsubscribed: string[];
  closed: boolean;
  /** The connection dies: every subscription's iterator ends, as nats.js ends them. */
  readonly drop: () => void;
}[] = [];
/** Called with each subject a NATS subscription opens on, when a test sets it; reset afterEach. */
let natsSubscribeObserver: ((subject: string) => void) | undefined;
/** A connect for a connection name calls its gate, when a test sets one, and waits on it. */
const natsConnectGates = new Map<string, () => Promise<void>>();
/**
 * Every callback a fixture context's `setTimeout` was handed, in order, until a test runs them
 * (`runScheduledTimeouts`); cleared afterEach. The host runs them on its own managed timer; a test
 * runs them when it chooses, with no clock involved.
 */
const scheduledTimeouts: (() => void | Promise<void>)[] = [];
/** Runs, in order, every callback a fixture context's `setTimeout` was handed so far. */
async function runScheduledTimeouts(): Promise<void> {
  for (const callback of scheduledTimeouts.splice(0)) await callback();
}
/** Every `ui.setWidget` call a fixture context took, in order; cleared afterEach. */
const widgetCalls: { readonly key: string; readonly lines: string[] | undefined }[] = [];
/** A fixture context's `ui.setWidget`, which records each call in `widgetCalls`. */
function recordWidget(key: string, lines: string[] | undefined): void {
  widgetCalls.push({ key, lines });
}
// The dial the Envoy entry opens NATS with, handed to it through `setNatsConnectForTests` once
// that entry is loaded below. The `nats` module itself stays as it is, so
// `@legion/envoy-client/nats-connection` resolves the NATS credential with the real nkey exports,
// and every other file in this `bun test` process reads the real module. The dial is not the
// module: the setter writes a slot of the process, not of one entry instance, so the cleanup
// below puts that slot back with `resetNatsConnectForTests` and no later file dials this
// stand-in.
const natsStandInConnect = async (options: ConnectionOptions = {}): Promise<NatsConnection> => {
  const name = options.name ?? "";
  await natsConnectGates.get(name)?.();
  const endings: (() => void)[] = [];
  // Settles when the connection is dropped, as nats.js's `closed()` settles when it closes.
  const shut = Promise.withResolvers<void>();
  const connection = {
    name,
    subjects: [] as string[],
    unsubscribed: [] as string[],
    closed: false,
    drop: () => {
      connection.closed = true;
      shut.resolve();
      for (const end of endings.splice(0)) end();
    },
  };
  natsConnections.push(connection);
  // The stand-in answers the members the entry calls, not the whole `NatsConnection`.
  return {
    close: async () => undefined,
    drain: async () => undefined,
    isClosed: () => connection.closed,
    closed: () => shut.promise,
    flush: async () => undefined,
    publish: () => undefined,
    subscribe: (subject: string) => {
      natsSubscribeObserver?.(subject);
      connection.subjects.push(subject);
      const ended = Promise.withResolvers<void>();
      endings.push(ended.resolve);
      return {
        unsubscribe: () => {
          connection.unsubscribed.push(subject);
        },
        [Symbol.asyncIterator]: () => ({
          next: async () => {
            await ended.promise;
            return { done: true, value: undefined };
          },
        }),
      };
    },
  } as unknown as NatsConnection;
};

mock.module("@oh-my-pi/pi-coding-agent", () => ({
  copyToClipboard: async () => undefined,
  ...hostAgentRegistryMock,
}));

// These host modules are unavailable in Bun tests. Use one synthetic refusal so other replies
// in this file still take their own paths.
const CYBER_POLICY_REFUSAL = "cyber_policy: flagged for possible cybersecurity risk";
const isTestCyberPolicyRefusal = (message: unknown): boolean =>
  typeof message === "object" &&
  message !== null &&
  "errorMessage" in message &&
  message.errorMessage === CYBER_POLICY_REFUSAL;
mock.module("@oh-my-pi/pi-ai/error", () => ({
  isCyberPolicyRefusal: isTestCyberPolicyRefusal,
}));

// Every name a test in this file sets or deletes. They are captured here, above the lines that
// set ENVOY_CONFIG_FILE and delete OMP_PROFILE and PI_CODING_AGENT_DIR, so what the caller's own
// process holds — a worker pane's live LEGION_* and DISPATCH_* among them — goes back after each
// test and once more when this file ends: a plain `bun test` runs every file of a package in one
// process (the package's `test` script passes `--parallel`, which gives each file a fresh one),
// and the next file reads the environment this one leaves.
const environmentKeys = [
  "ENVOY_NATS_URL",
  "ENVOY_URL",
  "LEGION_CONTROLLER",
  "LEGION_CONTROLLER_START_MESSAGE",
  "LEGION_CONTROLLER_SECRET",
  "LEGION_DAEMON_URL",
  "LEGION_BOOT_TOKEN",
  "LEGION_TREE",
  "LEGION_PROJECT",
  "LEGION_ROLE",
  "LEGION_ISSUE",
  "LEGION_WORKSPACE",
  "LEGION_STATE_DIR",
  "LEGION_SLACK_CHANNELS",
  "LEGION_STALL_REMINDER_MS",
  "LEGION_STALL_WAITING_MS",
  "LEGION_STALL_RESUME_MS",
  "LEGION_STALL_ARCHITECT_AFTER",
  "LEGION_STALL_CALL_GRACE_MS",
  "LEGION_STALL_CALL_BOUND_MS",
  "LEGION_STALL_STEP_MS",
  "HOME",
  "BUN_RUNTIME_TRANSPILER_CACHE_PATH",
  "DISPATCH_URL",
  "DISPATCH_TOKEN",
  "LEGION_BOOT_TOKEN_FILE",
  "LEGION_CONTROLLER_SECRET_FILE",
  "DISPATCH_TOKEN_FILE",
  "LEGION_WORKSPACE_RECREATED",
  "DISPATCH_STATE_DIR",
  "ENVOY_CONFIG_FILE",
  "OMP_PROFILE",
  "PI_CODING_AGENT_DIR",
  // The secrets broker and the identity this machine trades there (`brokerRouteConfigured`,
  // `@legion/envoy-client/broker-credential`). A dev box sets both, and then a listener call the
  // fixture gives no token of its own trades for one first: the trade fails here and waits to
  // try again, and "closes its controller-topic subscription once a later controller takes the
  // role" saw no unregister reach the stand-in. Unset, nothing trades.
  "AGENT_SECRETS_URL",
  "AGENT_SECRETS_MACHINE_IDENTITY",
] as const;

/** The names the Envoy entry writes for a pane this file starts, rather than a test: `PATH`,
 *  which it puts its own `bin/` first on when it loads, and the two a session's `dispatch`
 *  command reads (packages/pi-envoy/README.md, "The `dispatch` command"). They go back with the
 *  keys above and are never deleted with them: the baseline below is "not a Legion pane", and a
 *  process with no `PATH` finds none of the programs these tests run. */
const entryEnvironmentKeys = ["PATH", "DISPATCH_HOST", "DISPATCH_SESSION_ID"] as const;
restoreEnvironment([...environmentKeys, ...entryEnvironmentKeys]);

// The probe for the defect the restore above fixes: when this file ends, every name this Bun
// process started with holds the value it started with. `/proc/self/environ` is the kernel's copy
// of the process's own envp, which no `setenv` rewrites, so it says what the caller handed this
// process however many names a test has set since — a pod's live LEGION_* and DISPATCH_* among
// them. It is read rather than `process.env` because the two are the same thing only until the
// first test runs, and a list of names that forgot one would compare that name with itself.
//
// A plain `bun test` runs a package's files in one process and `afterAll` hooks run in the order
// they were registered, so the hook below is registered under this file's cleanup hook: it still
// runs after the restore above and sees what the next file would read, and Bun stops at the first
// `afterAll` that throws, so a hook registered above the cleanup would leak this file's
// temporary directories on the one run the probe exists to report. The probe is in this file,
// and not in a file of its own, because Bun runs a directory's test files in the order the
// filesystem lists them, which no file name decides: in packages/pi-legion/extensions, eight
// files named a- to h- ran in the order e, d, c, h, a, f, b, g, which is what `readdirSync`
// returns there.
const startingEnvironment = readStartingEnvironment();
if (startingEnvironment === undefined) {
  console.warn(
    `Skipped the environment probe in ${import.meta.path}. This host has no /proc/self/environ, ` +
      "which is the one record of what this process started with. Run the tests on Linux for it."
  );
}

/** Each name this process started with and its value, or undefined where the host keeps no such
 *  record. An entry with no `=`, and the empty entry a trailing separator leaves, are no name. */
function readStartingEnvironment(): Map<string, string> | undefined {
  let environ: string;
  try {
    environ = readFileSync("/proc/self/environ", "utf8");
  } catch {
    return undefined;
  }
  const started = new Map<string, string>();
  for (const entry of environ.split("\0")) {
    const equals = entry.indexOf("=");
    if (equals > 0) started.set(entry.slice(0, equals), entry.slice(equals + 1));
  }
  return started;
}

// The Envoy entry picks its envoy.json when its module loads: a file that holds no section, so
// these panes take Dispatch and Envoy from the variables each test sets, never from the caller's
// own envoy.json or Oh My Pi profile. `beforeEach` hands the same file on again.
//
// The path is reserved here; the directory is made, the file written, the environment put into
// its baseline and both entries loaded in the `beforeAll` below. Everything that hook does is
// undone by a hook — the directory by the fixture's own `afterAll`, the environment by the
// `restoreEnvironment` above and the `resetNatsConnectForTests` below — and a `bun test -t
// <pattern>` that selects no row of this file runs none of them: a module body that made the
// directory, deleted the names or handed over the NATS dial would leave all three to the next
// file of the same process.
const envoyConfigDirectory = temporaryDirectory("legion-envoy-config");
const envoyConfigFile = path.join(envoyConfigDirectory, "envoy.json");

/** The two entries, loaded by the `beforeAll` below once the environment is in place. Every row
 *  reads them from its own body: no pane starts before that hook. */
let envoyExtension: typeof envoyEntryDefault;
let legionExtension: typeof legionEntryDefault;
let resetNatsConnectForTests: typeof ResetNatsConnectForTests | undefined;
let setLegionBootstrapExitForTests: typeof SetLegionBootstrapExitForTests;
let setLegionCapabilityBudgetsForTests: typeof SetLegionCapabilityBudgetsForTests;
let setLegionCapabilityHostForTests: typeof SetLegionCapabilityHostForTests;
let setLegionCapabilitySendTimeoutForTests: typeof SetLegionCapabilitySendTimeoutForTests;
let setLegionStallProcessesForTests: typeof SetLegionStallProcessesForTests;

/** The bound of the two hooks that load the suite once: the first import of the extension entries,
 * which transpiles them and every module they reach, and the template's `jj git init`. A plain
 * `bun test` of this file keeps Bun's 5 s hook timeout (package.json's "//" note), and a fresh
 * clone's first run in a build Job comes near it. */
const COLD_LOAD_GUARD_MS = 60_000;

beforeAll(async () => {
  await writeFile(envoyConfigFile, "{}\n");
  process.env.ENVOY_CONFIG_FILE = envoyConfigFile;
  delete process.env.OMP_PROFILE;
  delete process.env.PI_CODING_AGENT_DIR;
  // The extension modules must load after their OMP host dependencies are mocked. The Envoy entry
  // is the sibling plugin's, reached by path: these panes run both, as a Legion pane does. Its
  // NATS dial is the stand-in above, handed over as soon as the entry is loaded and before any
  // pane here starts a session; the slot it goes in is the process's, so the `afterAll` below
  // puts it back and the two run together or not at all.
  const envoyEntry = await import("../../pi-envoy/extensions/envoy");
  envoyExtension = envoyEntry.default;
  resetNatsConnectForTests = envoyEntry.resetNatsConnectForTests;
  envoyEntry.setNatsConnectForTests(natsStandInConnect);
  const legionEntry = await import("./legion");
  legionExtension = legionEntry.default;
  setLegionBootstrapExitForTests = legionEntry.setLegionBootstrapExitForTests;
  setLegionCapabilityBudgetsForTests = legionEntry.setLegionCapabilityBudgetsForTests;
  setLegionCapabilityHostForTests = legionEntry.setLegionCapabilityHostForTests;
  setLegionCapabilitySendTimeoutForTests = legionEntry.setLegionCapabilitySendTimeoutForTests;
  setLegionStallProcessesForTests = legionEntry.setLegionStallProcessesForTests;
  // The suite's baseline is "not a Legion pane": every key above except HOME starts unset, and
  // `beforeEach` deletes them again before each test and hands on the Envoy entry's file as
  // ENVOY_CONFIG_FILE. Run from inside a worker pane — whose LEGION_BOOT_TOKEN_FILE,
  // DISPATCH_URL, and friends are live — the suite would otherwise boot fixtures with the pane's
  // own boot token and see a different environment from CI. The `restoreEnvironment` above puts
  // the pane's own values back. It runs below the two entry loads, which read ENVOY_CONFIG_FILE.
  for (const key of environmentKeys) {
    if (key !== "HOME") delete process.env[key];
  }
}, COLD_LOAD_GUARD_MS);

type RegisteredCommand = {
  readonly name: string;
  readonly description: string;
  readonly handler: (args: string, context: CommandContext) => Promise<void>;
};

type SentMessage = Parameters<PiApi["sendMessage"]>[0];

type TestPi = {
  readonly zod: PiApi["zod"] & {
    readonly discriminatedUnion: (key: string, options: readonly unknown[]) => unknown;
  };
  readonly agents?: PiApi["agents"];
  readonly sendMessage: PiApi["sendMessage"];
  readonly sendUserMessage: PiApi["sendUserMessage"];
  readonly appendEntry: PiApi["appendEntry"];
  readonly setSessionName: PiApi["setSessionName"];
  /** The host's `pi.setModel`, which this repository's `PiApi` no longer declares: the plugin
   * sets no model (R4 of dispatch://LINUX-2309/spec), so a call shows in `models.set`. */
  readonly setModel: (model: HostModel) => Promise<boolean>;
  readonly getActiveTools: () => readonly string[];
  readonly setActiveTools: (tools: string[]) => Promise<void>;
  readonly on: (
    event: string,
    handler: (event: unknown, context: SessionContext) => Promise<unknown> | unknown
  ) => void;
  readonly registerTool: (tool: RegisteredTool) => void;
  readonly registerCommand: (name: string, command: Omit<RegisteredCommand, "name">) => void;
  readonly registerMessageRenderer: PiApi["registerMessageRenderer"];
};

type Handler = (event: unknown, context: SessionContext) => Promise<unknown> | unknown;

/** One fixture's handler for a host event, by name: a hook a test drives must be registered. */
const hook = (handlers: Map<string, Handler>, name: string): Handler => {
  const found = handlers.get(name);
  if (found === undefined) throw new Error(`the ${name} handler was not registered`);
  return found;
};

/** The controller's registration secret: random, as a real one is, since the process holds it
 *  and every line it prints is scrubbed of it (`@legion/contracts/held-secrets`); one spelled from
 *  words would be scrubbed out of the lines that hold those words. */
const CONTROLLER_SECRET = fixtureSecret("ctl");

/** The boot token the daemon writes for the controller it launches: random for the same reason. */
const LAUNCH_BOOT_TOKEN = fixtureSecret("boot");

const originalFetch = globalThis.fetch;

const temporaryPaths: string[] = [];
const paneStateDirectory = temporaryDirectories("legion-pane-state");
const controllerStateDirectory = temporaryDirectories("legion-controller");
/** The working directory of every pane and context a test makes, and its `LEGION_WORKSPACE`: one
 * of the test's own, removed after it, since the capability report's disk row reads a pane's
 * repository and the jj overlay resolves its workspace, and a fixed path is one another row or
 * another run can write. */
const paneWorkspaceDirectory = temporaryDirectories("legion-pane-workspace");

/** The home the suite's one `jj git init` runs under, so no configuration of the developer's
 * decides what the template holds. */
const jjHomeDirectory = temporaryDirectory("legion-jj-home");

/** The repository every workspace in this file is a copy of: one `jj git init` before the tests.
 * A copy spawns no process, so a test's workspace costs none of bun's 5 s test timeout, which a
 * `jj` process, whose run time is the machine's load, would otherwise spend. */
let jjTemplate = "";

// The template the beforeAll below builds is `jj git init`'s, and every workspace a row here runs
// in is a copy of it, so a host with no jj builds nothing and runs none of them. Read once, at
// module scope: a call per row would print the warning per row. The environment probe's hook,
// registered below the cleanup, still runs when the rows do not: this gate skips tests, never a
// hook.
const skip = skipWithout("jj");

beforeAll(async () => {
  if (skip) return;
  jjTemplate = await mkdtemp(path.join(os.tmpdir(), "legion-omp-extension-template-"));
  const child = Bun.spawn(["jj", "git", "init", jjTemplate], {
    stdout: "ignore",
    stderr: "pipe",
    env: { PATH: process.env.PATH ?? "", ...versionControlEnvironment(jjHomeDirectory) },
  });
  const exitCode = await child.exited;
  if (exitCode !== 0) {
    // A spawn killed under the runner exits non-zero with nothing on stderr, so name the code and
    // signal too: the empty stderr alone reads as jj refusing the command (LEGION-243).
    const stderr = (await new Response(child.stderr as ReadableStream<Uint8Array>).text()).trim();
    const signal = child.signalCode === null ? "" : `, signal ${child.signalCode}`;
    throw new Error(
      `jj git init exited ${exitCode}${signal}: ${stderr === "" ? "no stderr" : stderr}`
    );
  }
}, COLD_LOAD_GUARD_MS);

afterAll(async () => {
  // The template was never built when the file skipped, and there is nothing to remove.
  if (jjTemplate !== "") await rm(jjTemplate, { force: true, recursive: true });
  // The stand-in dial is the process's, not this file's: the next file of this `bun test` run
  // gets nats.js's own `connect` back. It is undefined when the `beforeAll` above never ran.
  resetNatsConnectForTests?.();
});

// The environment probe's hook; what it compares is read at the top of this file, where the
// comment says why it is registered here and not there.
afterAll(() => {
  if (startingEnvironment === undefined) return;
  const changed = [...startingEnvironment]
    .filter(([name, value]) => process.env[name] !== value)
    .map(
      ([name, value]) =>
        `${name} started as ${JSON.stringify(value)} and now holds ${JSON.stringify(process.env[name])}`
    );
  expect(changed).toEqual([]);
});

beforeEach(async () => {
  // A suite run from inside a Legion pane inherits that pane's LEGION_*/DISPATCH_* launch
  // environment; every test starts from none and sets only what it declares, and a test that
  // calls out stubs `fetch` itself (`afterEach` puts the real one back). The `dispatch`
  // command's state (the session title file `titleSession` writes) goes to a scratch directory.
  for (const key of environmentKeys) delete process.env[key];
  const dispatchState = await mkdtemp(path.join(os.tmpdir(), "legion-dispatch-state-"));
  temporaryPaths.push(dispatchState);
  process.env.DISPATCH_STATE_DIR = dispatchState;
  process.env.ENVOY_CONFIG_FILE = envoyConfigFile;
});

afterEach(async () => {
  // A row that holds Bun's fake clock, or pins the system time, and is ended by the command's
  // guard never reaches its own `finally`, so the real clock comes back here first, before the
  // removals below and the next row.
  jest.useRealTimers();
  setSystemTime();
  globalThis.fetch = originalFetch;
  // OMP's `session_shutdown` removes each envoy instance from the process-wide interface's
  // role-claim bridge; this suite binds a fixture per test and never shuts it down, so it clears
  // the interface itself — otherwise a stale instance still serving a reused session id (its
  // client bound to a previous test's fetch stub) would capture a later test's claim, and one
  // test's bootstrapped session would make the next test's transcript look like a subagent's.
  resetEnvoyPluginInterfaceForTests();
  natsConnections.splice(0);
  natsSubscribeObserver = undefined;
  natsConnectGates.clear();
  scheduledTimeouts.splice(0);
  widgetCalls.splice(0);
  setLegionBootstrapExitForTests((code) => process.exit(code) as never);
  // The budgets a capability test shortened; production never sets them, and no later test may
  // inherit a 20 ms check.
  setLegionCapabilityBudgetsForTests(undefined);
  // The same for the bound on one `claims/ready` the schedule sends: back to the real 10 s.
  setLegionCapabilitySendTimeoutForTests(undefined);
  // And the stall watch's process half: back to the real `/proc` reader and `process.kill`, which
  // no test may be left pointing at.
  setLegionStallProcessesForTests(undefined);
  delete (globalThis as Record<symbol, unknown>)[LEGACY_LEGION_LOADED_KEY];
  testAgentRoster().splice(0);
  await Promise.all(
    temporaryPaths.splice(0).map((directory) => rm(directory, { force: true, recursive: true }))
  );
});

/** A custom entry as OMP stores what `pi.appendEntry` persisted, and as `getBranch()` returns it
 * to a resumed session. */
type AppendedEntry = {
  readonly type: "custom";
  readonly customType: string;
  readonly data: unknown;
};

/** The session's title as the pinned host's session manager holds it: `pi.setSessionName` stores
 * the name with `titleSource: "user"` (oh-my-pi `modes/runtime-init.ts`), a rename does the same,
 * and OMP's title model stores `auto`. A fixture holds one, since OMP keeps one session manager per
 * process and a `/new` clears its title in place. `set` records each `pi.setSessionName` call. */
type HostTitle = { name?: string; source?: "auto" | "user"; readonly set: string[] };

/** The session's model as Oh My Pi's router holds it, for the model fallback
 * (`src/model-fallback.ts`): `current` is the route serving the session, `failures` are the
 * `ctx.models.recordFailure` calls the router was given, in order, and `set` records each
 * `pi.setModel` call, which the plugin never makes. */
type HostModels = {
  readonly set: HostModel[];
  current: string;
  readonly failures: { readonly model: string; readonly failure: unknown }[];
};

/** A selector as the host resolves it. */
function hostModel(selector: string): HostModel {
  const [provider, id] = selector.split("/");
  return { provider: provider ?? "", id: id ?? "" };
}

/** A pane's `ctx.models` on the router's host: `current` names `models.current`, and
 * `recordFailure` records into `models.failures` and answers a five-minute cooldown. */
function routerModels(models: HostModels): NonNullable<SessionContext["models"]> {
  return {
    list: () => [],
    current: () => hostModel(models.current),
    resolve: (spec) => hostModel(spec),
    recordFailure: (model, failure) => {
      models.failures.push({ model: `${model.provider}/${model.id}`, failure });
      return Date.now() + 300_000;
    },
  };
}

async function createPi(
  options: {
    readonly bindEnvoy?: boolean;
    readonly agentsExposed?: boolean;
    /** The Envoy entry the pane binds; the one this file loaded unless a test loads another. */
    readonly envoyEntry?: typeof envoyExtension;
    /** The host's answer to each `sendUserMessage`: the promise the host returns, which settles
     *  when it has taken the prompt and rejects when it fails the send; taken unless a test says. */
    readonly sendUserMessage?: () => Promise<void>;
  } = {}
): Promise<{
  readonly commands: RegisteredCommand[];
  readonly handlers: Map<string, Handler>;
  /** The handlers each bound extension registered for one event, in the order they bound: the
   * last is legion.ts's, which every caller here binds after the Envoy entry this fixture binds,
   * unless the fixture was bound with `order: "legion.ts"` (`claimPane`'s and
   * `launchedController`'s option), which binds legion.ts first and the Envoy entry, where one is
   * bound, after it: then legion.ts's handlers come first and envoy.ts's last; with `bindEnvoy:
   * false` legion.ts's are both first and last. `handlers` runs them all in turn, as the host
   * does; this is how a test drives one entry's own. */
  readonly handlersFor: (event: string) => readonly Handler[];
  readonly tools: RegisteredTool[];
  readonly sentMessages: SentMessage[];
  /** Every `sendMessage` call's options, in the order of sentMessages. */
  readonly sentMessageOptions: unknown[];
  readonly sentUserMessages: string[];
  /** Every `sendUserMessage` call's options, in the order of sentUserMessages. */
  readonly sentUserMessageOptions: unknown[];
  readonly entries: AppendedEntry[];
  readonly activeTools: string[];
  readonly title: HostTitle;
  readonly models: HostModels;
  readonly pi: TestPi;
}> {
  const commands: RegisteredCommand[] = [];
  const handlers = new Map<string, Handler>();
  const registeredHandlers = new Map<string, Handler[]>();
  const tools: RegisteredTool[] = [];
  const sentMessages: SentMessage[] = [];
  const sentMessageOptions: unknown[] = [];
  const sentUserMessages: string[] = [];
  const sentUserMessageOptions: unknown[] = [];
  const entries: AppendedEntry[] = [];
  const models: HostModels = { set: [], current: "anthropic/claude-opus-5-5", failures: [] };
  const title: HostTitle = { set: [] };
  const activeTools = ["read", "task", "wait"];
  const property = (): ZodNumberProperty => ({
    optional: property,
    nullable: property,
    describe: property,
    int: property,
    min: property,
    max: property,
  });
  const optional = property;
  process.env.ENVOY_NATS_URL = "nats://nats-under-test:4222";
  process.env.LEGION_STATE_DIR ??= paneStateDirectory();
  // Nothing under the caller's own home reaches the fixture.
  process.env.HOME = "/nonexistent-home-for-legion-tests";
  Object.assign(process.env, bunCacheOff);
  const pi: TestPi = {
    zod: {
      object: (shape) => shape,
      string: optional,
      number: optional,
      boolean: optional,
      array: () => optional(),
      enum: () => optional(),
      unknown: () => optional(),
      discriminatedUnion: () => ({}),
    },
    sendMessage: (message, sendOptions) => {
      sentMessages.push(message);
      sentMessageOptions.push(sendOptions);
    },
    sendUserMessage: (content, sendOptions) => {
      if (typeof content !== "string") {
        throw new Error(
          "createPi's sendUserMessage stub tracks string content only; no legion.test.ts fixture call sends ContentBlock[] (images)"
        );
      }
      sentUserMessages.push(content);
      sentUserMessageOptions.push(sendOptions);
      return options.sendUserMessage?.() ?? Promise.resolve();
    },
    appendEntry: (customType, data) => {
      entries.push({ type: "custom", customType, data });
    },
    setSessionName: async (name) => {
      title.set.push(name);
      title.name = name;
      title.source = "user";
    },
    setModel: async (model) => {
      models.set.push(model);
      return true;
    },
    on: (eventName, handler) => {
      const eventHandlers = registeredHandlers.get(eventName);
      if (eventHandlers === undefined) registeredHandlers.set(eventName, [handler]);
      else eventHandlers.push(handler);
      handlers.set(eventName, async (event, context) => {
        let result: unknown;
        for (const registeredHandler of registeredHandlers.get(eventName) ?? []) {
          const next = await registeredHandler(event, context);
          if (next !== undefined) result = next;
        }
        return result;
      });
    },
    registerTool: (tool) => tools.push(tool),
    getActiveTools: () => activeTools,
    ...(options.agentsExposed === true
      ? {
          agents: {
            list: () => [],
            get: () => undefined,
            ensureLive: async () => {
              throw new Error("no test pane runs a task agent");
            },
            prompt: async () => undefined,
          },
        }
      : {}),
    setActiveTools: async (tools) => {
      activeTools.splice(0, activeTools.length, ...tools);
    },
    registerCommand: (name, command) => commands.push({ name, ...command }),
    registerMessageRenderer: () => undefined,
  };
  // `bindEnvoy: false` lets a test bind legion.ts before envoy.ts, so the two extensions'
  // handlers for one session event run in the opposite order to the manifest's.
  if (options.bindEnvoy !== false) await (options.envoyEntry ?? envoyExtension)(pi as never);
  return {
    commands,
    handlers,
    handlersFor: (event) => registeredHandlers.get(event) ?? [],
    tools,
    sentMessages,
    sentMessageOptions,
    sentUserMessages,
    sentUserMessageOptions,
    entries,
    activeTools,
    title,
    models,
    pi,
  };
}

/** One SessionManager per pane, exactly as OMP hands it out: `/new` mutates the manager the
 * boot-time contexts (and every handler closure) already hold, so the live id and file are
 * read through it, never frozen in a context object. */
function controllerPane(ticks: (() => void)[]): {
  readonly context: SessionContext;
  switchTo: (id: string, file: string) => void;
} {
  let liveSessionID = "ses_pane_first";
  let liveSessionFile = "/tmp/first.jsonl";
  return {
    context: {
      ...sessionContext(liveSessionID),
      sessionManager: {
        getSessionId: () => liveSessionID,
        getSessionFile: () => liveSessionFile,
        ensureOnDisk: async () => undefined,
        getEntries: () => [],
      },
      setInterval: (callback) => ticks.push(callback),
    },
    switchTo: (id, file) => {
      liveSessionID = id;
      liveSessionFile = file;
    },
  };
}

function sessionContext(
  sessionID: string,
  sessionFile = "/tmp/session.jsonl",
  ensureOnDisk: () => Promise<void> = async () => undefined,
  title?: HostTitle,
  cwd: string = paneWorkspaceDirectory()
): SessionContext {
  return {
    cwd,
    hasUI: true,
    taskDepth: 0,
    sessionManager: {
      getSessionId: () => sessionID,
      getSessionFile: () => sessionFile,
      ensureOnDisk,
      getEntries: () => [],
      ...(title === undefined ? {} : hostTitleReader(title)),
    },
    setInterval: () => undefined,
    setTimeout: (callback) => {
      scheduledTimeouts.push(callback);
    },
    ui: { notify: () => undefined, setWidget: recordWidget },
  };
}

/** The session manager's title reads, answered from `title` as OMP's are from its own state. */
function hostTitleReader(
  title: HostTitle
): Pick<SessionContext["sessionManager"], "getSessionName" | "getHeader"> {
  return {
    getSessionName: () => title.name,
    getHeader: () => ({
      ...(title.name === undefined ? {} : { title: title.name }),
      ...(title.source === undefined ? {} : { titleSource: title.source }),
    }),
  };
}

/** Lays out a `{ parentFile, childFile }` transcript pair matching OMP's own subagent
 * convention (oh-my-pi packages/coding-agent/src/session/session-manager.ts:557-577 at the
 * pinned tag): the child's transcript sits inside a directory named after the parent's
 * transcript file, minus its `.jsonl` extension, so
 * `fs.existsSync(path.dirname(childFile) + ".jsonl")` finds `parentFile`. */
async function createSubagentTranscriptPaths(): Promise<{
  readonly parentFile: string;
  readonly childFile: string;
}> {
  const baseDirectory = await mkdtemp(path.join(os.tmpdir(), "legion-subagent-"));
  temporaryPaths.push(baseDirectory);
  const parentFile = path.join(baseDirectory, "parent.jsonl");
  await writeFile(parentFile, "");
  const childDirectory = path.join(baseDirectory, "parent");
  await mkdir(childDirectory, { recursive: true });
  // Both transcripts exist on disk, as they do once `ensureOnDisk` has run for the subagent.
  const childFile = path.join(childDirectory, "child.jsonl");
  await writeFile(childFile, "");
  return { parentFile, childFile };
}
async function createJjWorkspace(): Promise<string> {
  const directory = await mkdtemp(path.join(os.tmpdir(), "legion-omp-extension-"));
  temporaryPaths.push(directory);
  await cp(jjTemplate, directory, { recursive: true });
  return directory;
}

/** `key` at repository scope for the repo `directory` belongs to, as `jj config list` prints it
 * (`user.name = "…"`), or `""` when the repository scope does not set it. `--repo` is the scope;
 * `-R` names the repo. `--include-overridden` (its `# ` marker stripped) keeps the answer the same
 * when the process running the tests — a Legion pane — carries `JJ_USER`/`JJ_EMAIL`, which would
 * otherwise hide the repository value. */
async function jjRepoConfig(directory: string, key: string): Promise<string> {
  const child = Bun.spawn(
    ["jj", "config", "list", "--repo", "--include-overridden", "-R", directory, key],
    { stdout: "pipe", stderr: "pipe" }
  );
  const [exitCode, stdout, stderr] = await Promise.all([
    child.exited,
    new Response(child.stdout as ReadableStream<Uint8Array>).text(),
    new Response(child.stderr as ReadableStream<Uint8Array>).text(),
  ]);
  if (exitCode !== 0) throw new Error(`jj config list failed: ${stderr}`);
  return stdout.trim().replace(/^# /, "");
}

async function setJjRepoConfig(directory: string, key: string, value: string): Promise<void> {
  const child = Bun.spawn(
    ["jj", "config", "set", "--repo", "-R", directory, key, JSON.stringify(value)],
    { stdout: "ignore", stderr: "pipe" }
  );
  if ((await child.exited) !== 0) {
    const stderr = await new Response(child.stderr as ReadableStream<Uint8Array>).text();
    throw new Error(`jj config set failed: ${stderr}`);
  }
}

interface DaemonRequest {
  readonly path: string;
  readonly body: unknown;
}

/** A capability host where every check passes: `oracle` and `deep-worker` resolve, the search
 * provider answers, no MCP server is configured, nothing is on disk to discover, and both commands
 * exit 0. `overrides` replace members. */
function fakeCapabilityHost(overrides: Partial<CapabilityHost> = {}): CapabilityHost {
  return {
    discoverAgents: async () => ({ agents: [{ name: "oracle" }, { name: "deep-worker" }] }),
    disabledAgents: async () => [],
    runSearchQuery: async () => ({
      content: [{ type: "text", text: "[1] Jujutsu" }],
      details: { response: { provider: "stub" } },
    }),
    loadMCPConfigs: async () => ({ configs: {}, sources: {} }),
    discoverMCPServers: async () => {
      throw new Error("no MCP server is configured in a test pane");
    },
    discoverExtensionPaths: async () => [],
    loadSkills: async () => ({ skills: [] }),
    run: async (command) =>
      command === "gh"
        ? { code: 0, stdout: "legion-reviewer[bot]\n", stderr: "" }
        : { code: 0, stdout: "REPO-43\n", stderr: "" },
    ...overrides,
  };
}

/** `fakeCapabilityHost`, wrapped so every member called pushes its name into `calls`: what proves
 * a path measures nothing. */
function recordingCapabilityHost(
  calls: string[],
  overrides?: Partial<CapabilityHost>
): CapabilityHost {
  const host = fakeCapabilityHost(overrides);
  return Object.fromEntries(
    Object.entries(host).map(([name, member]) => [
      name,
      (...args: never[]) => {
        calls.push(name);
        return (member as (...rest: never[]) => unknown)(...args);
      },
    ])
  ) as unknown as CapabilityHost;
}

interface ClaimPane {
  readonly claimToken: string;
  /** `LEGION_STATE_DIR`, the pane's own state directory: where the stall watch counts its
   * exits. */
  readonly stateDir: string;
  /** The daemon's `claims/register` answer: the claim it issued this pane. */
  readonly registration: {
    readonly claimToken: string;
    readonly tree: IssueKey;
    readonly issue: IssueKey;
    readonly role: LegionRole;
    readonly generation: number;
    readonly secret: string;
    readonly promptAgents: readonly string[];
  };
  readonly bootToken: string;
  /** Every request the pane made, daemon and Envoy listener alike, in order. */
  readonly requests: DaemonRequest[];
  readonly exits: number[];
  /** What `console.error` printed while `start()` ran. */
  readonly errors: string[];
  readonly intervals: (() => void)[];
  /** Every one-shot timer the pane armed on its session context, in order: the phase reminder's
   * and the model fallback's return. This repository's `SessionContext` slice keeps no handle to
   * clear one by, so a test fires one by calling its callback, exactly as the host does when the
   * delay is up. */
  readonly timers: {
    readonly callback: () => void | Promise<void>;
    readonly delayMs: number;
  }[];
  readonly tools: RegisteredTool[];
  readonly commands: RegisteredCommand[];
  readonly activeTools: string[];
  readonly entries: AppendedEntry[];
  readonly sentMessages: SentMessage[];
  readonly sentMessageOptions: unknown[];
  readonly title: HostTitle;
  readonly models: HostModels;
  readonly handlers: Map<string, Handler>;
  /** The handlers one extension of this pane registered for an event, in bind order:
   * `createPi`'s `handlersFor` says whose come first and whose last. */
  readonly handlersFor: (event: string) => readonly Handler[];
  readonly context: SessionContext;
  /** Runs `session_start` for the pane's session, as Oh My Pi does when the process starts. */
  readonly start: () => Promise<unknown>;
}

/** A pane the daemon launched for a claim (a root architect, or a phase worker): the identity
 * variables the tmux runtime sets (`packages/daemon/internal/runtime/tmux/spawn.go`'s
 * `panePairs`) and the boot token as a 0600 file behind `LEGION_BOOT_TOKEN_FILE`, under a state
 * directory of its own. The stub answers `extraRoutes` first, then the daemon's claim routes
 * (`register` and `ready` override their answers) and grants (`grant-<n>`), and 404s every other
 * daemon path exactly as the daemon's catch-all does, so a route the extension reached that the
 * daemon does not serve is visible in `requests` and never mistaken for a success. Each pane is an
 * Oh My Pi process of its own, so nothing an earlier pane recorded process-wide (its bootstrapped
 * session, its Envoy role bridge) carries over. `branch` is what the session's `getBranch()`
 * returns: a resumed session's transcript entries. `title` is the title the session already
 * carries when it starts. `bindEnvoy: false` loads legion.ts alone (`createPi`'s option). Nothing
 * runs until `start()`; `bootPane` is the started pane. */
async function claimPane(options: {
  readonly role: LegionRole;
  readonly tree?: IssueKey;
  readonly issue?: IssueKey;
  readonly sessionId?: string;
  readonly sessionFile?: string;
  readonly workspace?: string;
  /** The registration's `promptAgents`: the task agents the role's prompts dispatch. */
  readonly promptAgents?: readonly string[];
  /** The pane's capability host; `fakeCapabilityHost()` unless a test builds another. */
  readonly capabilityHost?: () => CapabilityHost;
  /** Whether the host exposes `pi.agents`; the subagents row fails first without it. */
  readonly agentsExposed?: boolean;
  /** The host's live idle answer (`ctx.isIdle()`), read afresh at every reading. Absent leaves
   * the context without the member, as a host that answers nothing about its idleness is. */
  readonly idle?: () => boolean;
  /** The host's `ctx.abort()`, which the stall ladder's second step ends the turn with. Absent
   * leaves the context without the member, as a host that predates it is. */
  readonly abort?: () => void | Promise<void>;
  readonly register?: () => Response | Promise<Response>;
  readonly ready?: (attempt: number) => Response | Promise<Response>;
  readonly readyPosted?: () => void;
  readonly roleHolder?: () => string | undefined;
  /** A route the stub answers ahead of the daemon's own. `init` is the request as the caller
   * made it, so a test can read what never reaches `requests`: the `AbortSignal` a bounded call
   * carries. A promise that never settles is a daemon that takes the request and never answers. */
  readonly extraRoutes?: (
    url: URL,
    body: unknown,
    init: RequestInit | undefined
  ) => Response | Promise<Response> | undefined;
  readonly ensureOnDisk?: () => Promise<void>;
  readonly branch?: readonly unknown[];
  readonly title?: { readonly name: string; readonly source: "auto" | "user" };
  readonly bindEnvoy?: boolean;
  readonly envoyEntry?: typeof envoyExtension;
  /** Which extension handles a session event first: the manifest's `envoy.ts` unless a test
   * binds `legion.ts` first. */
  readonly order?: "envoy.ts" | "legion.ts";
  /** What `ctx.getAsyncJobSnapshot()` answers; absent leaves the host without the member, as a
   * build that predates it is. */
  readonly asyncJobs?: () => AsyncJobSnapshot | null;
}): Promise<ClaimPane> {
  resetEnvoyPluginInterfaceForTests();
  const tree = options.tree ?? "REPO-42";
  const issue = options.issue ?? "REPO-43";
  const sessionId = options.sessionId ?? `ses_${options.role}`;
  const workspace = options.workspace ?? paneWorkspaceDirectory();
  const claimToken = roleToken("omp", issue, options.role);
  const registration = {
    claimToken,
    tree,
    issue,
    role: options.role,
    generation: 2,
    secret: fixtureSecret("reg"),
    promptAgents: options.promptAgents ?? [],
  };
  // Random, as the daemon's is: the pane holds it, and one spelled from the session's id would be
  // scrubbed out of every line naming the role (`@legion/contracts/held-secrets`).
  const bootToken = `boot-${crypto.randomUUID()}`;
  const stateDir = paneStateDirectory();
  const secretsDir = path.join(stateDir, "secrets");
  await mkdir(secretsDir, { mode: 0o700 });
  const bootTokenFile = path.join(secretsDir, claimToken);
  await writeFile(bootTokenFile, `${bootToken}\n`, { mode: 0o600 });
  process.env.ENVOY_URL = "http://envoy.test";
  process.env.LEGION_DAEMON_URL = "http://daemon.test";
  process.env.LEGION_BOOT_TOKEN_FILE = bootTokenFile;
  process.env.LEGION_PROJECT = "omp";
  process.env.LEGION_TREE = tree;
  process.env.LEGION_ISSUE = issue;
  process.env.LEGION_ROLE = options.role;
  process.env.LEGION_WORKSPACE = workspace;
  process.env.LEGION_STATE_DIR = stateDir;
  // An hour, so no pane's deferred role claim ever fires on its own bound: the cases that want
  // the name taken drive the session's first turn themselves (`firstTurn`), and a bound firing
  // into a later test would claim through an interface that test has reset and stop a pane
  // nobody is watching.
  process.env.LEGION_CLAIM_FIRST_TURN_BOUND_MS = "3600000";

  const requests: DaemonRequest[] = [];
  let readyAttempts = 0;
  let grants = 0;
  globalThis.fetch = (async (input, init) => {
    const url = new URL(input.toString());
    const body = init?.body == null ? undefined : JSON.parse(init.body.toString());
    requests.push({ path: url.pathname, body });
    const extra = options.extraRoutes?.(url, body, init);
    if (extra !== undefined) return extra;
    if (url.pathname === "/legion/v1/claims/register") {
      return (await options.register?.()) ?? Response.json(registration);
    }
    if (url.pathname === "/legion/v1/claims/ready") {
      readyAttempts += 1;
      options.readyPosted?.();
      return (await options.ready?.(readyAttempts)) ?? new Response(null, { status: 204 });
    }
    if (url.pathname === "/legion/v1/claims/turn-outcome") {
      return Response.json({ refusedRun: 0, failed: false });
    }
    if (url.pathname === "/legion/v1/grants") {
      grants += 1;
      return Response.json({ grantId: `grant-${grants}`, expiresAt: "2099-01-01T00:00:00Z" });
    }
    if (url.pathname.startsWith("/legion/")) {
      return Response.json({ error: "no route" }, { status: 404 });
    }
    if (url.pathname === `/v1/roles/${claimToken}`) {
      const holder = options.roleHolder?.() ?? sessionId;
      if (holder === "") {
        return Response.json({ error: `no holder for role ${claimToken}` }, { status: 404 });
      }
      return Response.json({ role: claimToken, holder, last_seen: 1 });
    }
    return Response.json({
      session_id: sessionId,
      machine_id: "machine",
      dir: workspace,
      topics: [claimToken],
      ...deliveryFor(url.pathname, body, sessionId),
    });
  }) as typeof fetch;

  const exits: number[] = [];
  setLegionBootstrapExitForTests((code) => {
    exits.push(code);
    throw new Error("process would exit");
  });
  // The pane measures its six capability rows through this host, never the production one, which
  // reaches Oh My Pi's own modules and runs the pane's `gh` and `dispatch`.
  setLegionCapabilityHostForTests(options.capabilityHost ?? (() => fakeCapabilityHost()));
  const intervals: (() => void)[] = [];
  const timers: { readonly callback: () => void | Promise<void>; readonly delayMs: number }[] = [];
  const fixture = await createPi({
    bindEnvoy: options.order === "legion.ts" ? false : options.bindEnvoy,
    agentsExposed: options.agentsExposed,
    envoyEntry: options.envoyEntry,
  });
  if (options.title !== undefined) {
    fixture.title.name = options.title.name;
    fixture.title.source = options.title.source;
  }
  legionExtension(fixture.pi);
  if (options.order === "legion.ts" && options.bindEnvoy !== false)
    await (options.envoyEntry ?? envoyExtension)(fixture.pi as never);
  const sessionStart = fixture.handlers.get("session_start");
  if (sessionStart === undefined) throw new Error("the pane's session_start was not registered");
  const base = sessionContext(
    sessionId,
    options.sessionFile ?? `/tmp/${sessionId}.jsonl`,
    options.ensureOnDisk,
    fixture.title,
    workspace
  );
  const context: SessionContext = {
    ...base,
    sessionManager: {
      ...base.sessionManager,
      // What the session was resumed with.
      getBranch: () => [...(options.branch ?? [])],
    },
    models: routerModels(fixture.models),
    setInterval: (callback) => {
      intervals.push(callback);
    },
    ...(options.asyncJobs === undefined ? {} : { getAsyncJobSnapshot: options.asyncJobs }),
    ...(options.idle === undefined ? {} : { isIdle: options.idle }),
    ...(options.abort === undefined ? {} : { abort: options.abort }),
    // The pane's own timers: this repository's `SessionContext` slice keeps no handle to clear one
    // by, so the pane keeps every one armed and a test fires the one it means to.
    setTimeout: (callback, delayMs) => {
      timers.push({ callback, delayMs });
    },
  };
  const errors: string[] = [];
  return {
    claimToken,
    stateDir,
    registration,
    bootToken,
    requests,
    exits,
    errors,
    intervals,
    timers,
    tools: fixture.tools,
    commands: fixture.commands,
    activeTools: fixture.activeTools,
    entries: fixture.entries,
    sentMessages: fixture.sentMessages,
    sentMessageOptions: fixture.sentMessageOptions,
    title: fixture.title,
    models: fixture.models,
    handlers: fixture.handlers,
    handlersFor: fixture.handlersFor,
    context,
    start: async () => {
      const errorLog = spyOn(console, "error").mockImplementation((...args: unknown[]) => {
        errors.push(args.map(String).join(" "));
      });
      try {
        return await sessionStart({}, context);
      } finally {
        errorLog.mockRestore();
      }
    },
  };
}

async function bootPane(options: Parameters<typeof claimPane>[0]): Promise<ClaimPane> {
  const pane = await claimPane(options);
  await pane.start();
  return pane;
}

/**
 * The session's first turn, which is when the claim boot takes its Envoy name (INFRA-1573): the
 * entry's own `agent_start` handler — the last registered for the event, the Envoy entry's
 * running before it — and then the claim that signal fires, which nothing of the host awaits,
 * having reached the listener.
 */
async function firstTurn(pane: ClaimPane): Promise<void> {
  const agentStart = pane.handlersFor("agent_start").at(-1);
  if (agentStart === undefined) throw new Error("the entry registered no agent_start handler");
  await agentStart({}, pane.context);
  const claimed = (): boolean =>
    pane.requests.some(
      (request) =>
        request.path === "/v1/roles/set" &&
        typeof request.body === "object" &&
        request.body !== null &&
        "role" in request.body &&
        request.body.role === pane.claimToken
    );
  await until("the session's first turn to claim its Envoy role", claimed);
}

const daemonRequests = <T extends { readonly path: string }>(requests: readonly T[]) =>
  requests.filter((request) => request.path.startsWith("/legion/"));

/** The Envoy client instance a recorded request list registered `sessionID` under: the
 * `client_instance_id` the latest `/v1/interests/subscribe` for that session carried. pi-envoy
 * mints one such id per extension instance and sends it on every registration, and a role claim
 * now carries it too. A claim's process is pinned to the registration's rather than to a literal
 * id, because a literal would pass while the session claimed its role under some other process —
 * the very thing the claim's `client_instance_id` exists to stop. */
function registeredClientInstance(requests: readonly DaemonRequest[], sessionID: string): string {
  const registration = requests.findLast(
    (request) =>
      request.path === "/v1/interests/subscribe" &&
      typeof request.body === "object" &&
      request.body !== null &&
      "session_id" in request.body &&
      request.body.session_id === sessionID
  );
  const body = registration?.body;
  const clientInstance =
    typeof body === "object" && body !== null && "client_instance_id" in body
      ? body.client_instance_id
      : undefined;
  if (typeof clientInstance !== "string") {
    throw new Error(`no registration of ${sessionID} carrying a client instance id`);
  }
  return clientInstance;
}

describe.skipIf(skip)("Legion OMP extension", () => {
  test("classifies controllers, root architects, sub-architects, phase workers, and ordinary sessions", () => {
    // The root architect's own issue key equals the tree's.
    expect(
      classifySession({
        LEGION_ROLE: "architect",
        LEGION_TREE: "REPO-42",
        LEGION_ISSUE: "REPO-42",
      })
    ).toEqual({ kind: "root-architect", tree: "REPO-42" });
    // A sub-architect on a child issue is a phase worker like any other role.
    expect(
      classifySession({
        LEGION_ROLE: "architect",
        LEGION_TREE: "REPO-42",
        LEGION_ISSUE: "REPO-43",
      })
    ).toEqual({
      kind: "phase-worker",
      role: "architect",
      tree: "REPO-42",
      issue: "REPO-43",
    });
    expect(classifySession({ LEGION_CONTROLLER: "1" })).toEqual({
      kind: "controller",
    });
    expect(
      classifySession({
        LEGION_ROLE: "reviewer",
        LEGION_TREE: "REPO-42",
        LEGION_ISSUE: "REPO-43",
      })
    ).toEqual({
      kind: "phase-worker",
      role: "reviewer",
      tree: "REPO-42",
      issue: "REPO-43",
    });
    expect(classifySession({})).toEqual({ kind: "not-legion" });
  });
  test("classifies the controller by LEGION_CONTROLLER alone, ignoring a redundant LEGION_ROLE=controller", () => {
    expect(classifySession({ LEGION_CONTROLLER: "1", LEGION_ROLE: "controller" })).toEqual({
      kind: "controller",
    });
  });
  test("rejects an unrecognized LEGION_ROLE value", () => {
    expect(() => classifySession({ LEGION_ROLE: "explorer", LEGION_TREE: "REPO-42" })).toThrow(
      'LEGION_ROLE "explorer" is not a Legion role'
    );
  });
  test("rejects a session launched with both controller and tree markers", () => {
    expect(() =>
      classifySession({
        LEGION_CONTROLLER: "1",
        LEGION_CONTROLLER_SECRET: CONTROLLER_SECRET,
        LEGION_TREE: "REPO-42",
      })
    ).toThrow("both controller and tree launch markers");
  });
  test("requires the controller capability in the interactive session environment", async () => {
    process.env.ENVOY_URL = "http://envoy.test";
    process.env.LEGION_DAEMON_URL = "http://daemon.test";
    delete process.env.LEGION_CONTROLLER;
    delete process.env.LEGION_CONTROLLER_SECRET;
    const fixture = await createPi();

    legionExtension(fixture.pi);
    const claimCommand = fixture.commands.find(
      (command) => command.name === "legion-claim-controller"
    );
    if (claimCommand === undefined) throw new Error("controller claim command was not registered");

    await expect(
      claimCommand.handler("", {
        cwd: paneWorkspaceDirectory(),
        sessionManager: {
          getSessionId: () => "ses_interactive",
          getSessionFile: () => "/tmp/session.jsonl",
          ensureOnDisk: async () => undefined,
        },
        ui: { notify: () => undefined },
        isIdle: () => true,
      })
    ).rejects.toThrow(
      "LEGION_CONTROLLER_SECRET or LEGION_CONTROLLER_SECRET_FILE is required to claim the controller. Launch OMP with one of them in its environment before running /legion-claim-controller."
    );
  });
  describe("the Envoy plugin the Legion entry claims through", () => {
    const store = globalThis as typeof globalThis & { [key: symbol]: unknown };
    /** `logger.error` lines while `run` ran, as the daemon's boot log would carry them. `run` is
     * usually an `expect(…).rejects` assertion, which bun's types declare `void` though it is
     * awaited. */
    const errorsLogged = async (run: () => unknown): Promise<string[]> => {
      const lines: string[] = [];
      const stopSink = logger.registerLogSink((entry) => {
        if (entry.level === "error") lines.push(entry.message);
      });
      try {
        await run();
      } finally {
        stopSink();
      }
      return lines;
    };
    /** The interface an Envoy entry built at `version` would have published from `from`. */
    const foreignInterface = (version: number, from: string): EnvoyPluginInterface => ({
      version,
      publishers: [from],
      roleClaim: {
        instances: [],
        managedSessions: new Set(),
        regained: undefined,
        slackRoleOwned: false,
        watchedWorkflowsRoleOwned: false,
      },
      injectedUserTurns: new Map(),
      bootstrappedSession: { file: undefined },
      startupTurn: undefined,
      taskValues: { taker: undefined },
      taskTurnPending: undefined,
    });

    test("a worker whose process has no Envoy plugin logs one line naming @sjawhar/pi-envoy, the version it needs and none, exits, and claims nothing", async () => {
      // legion.ts alone: no Envoy entry published the interface.
      const pane = await claimPane({ role: "implementer", bindEnvoy: false });

      const lines = await errorsLogged(() =>
        expect(pane.start()).rejects.toThrow("process would exit")
      );

      expect(pane.exits).toEqual([1]);
      expect(lines).toHaveLength(1);
      expect(lines[0]).toContain("@sjawhar/pi-envoy");
      expect(lines[0]).toContain(`interface version ${ENVOY_PLUGIN_INTERFACE_VERSION}`);
      expect(lines[0]).toContain("found none");
      expect(daemonRequests(pane.requests)).toEqual([]);
      expect(pane.tools.find((tool) => tool.name === "legion")).toBeUndefined();
    });

    test("a worker beside an Envoy plugin at another interface version logs one line naming both versions and exits", async () => {
      const pane = await claimPane({ role: "implementer", bindEnvoy: false });
      const other = ENVOY_PLUGIN_INTERFACE_VERSION + 1;
      store[ENVOY_PLUGIN_INTERFACE_KEY] = foreignInterface(
        other,
        "file:///plugins/pi-envoy-next/dist/envoy.js"
      );

      const lines = await errorsLogged(() =>
        expect(pane.start()).rejects.toThrow("process would exit")
      );

      expect(pane.exits).toEqual([1]);
      expect(lines).toHaveLength(1);
      expect(lines[0]).toContain("@sjawhar/pi-envoy");
      expect(lines[0]).toContain(`interface version ${ENVOY_PLUGIN_INTERFACE_VERSION}`);
      expect(lines[0]).toContain(`found version ${other}`);
      expect(lines[0]).toContain("file:///plugins/pi-envoy-next/dist/envoy.js");
      expect(daemonRequests(pane.requests)).toEqual([]);
    });

    test("a worker beside the pre-split @sjawhar/pi-legion-envoy logs one line naming both entries and the uninstall, and exits", async () => {
      const pane = await claimPane({ role: "implementer" });
      store[LEGACY_LEGION_LOADED_KEY] = "file:///plugins/pi-legion-envoy/dist/legion.js";

      const lines = await errorsLogged(() =>
        expect(pane.start()).rejects.toThrow("process would exit")
      );

      expect(pane.exits).toEqual([1]);
      expect(lines).toHaveLength(1);
      expect(lines[0]).toContain("file:///plugins/pi-legion-envoy/dist/legion.js");
      expect(lines[0]).toContain("uninstall @sjawhar/pi-legion-envoy");
      expect(lines[0]).toContain(import.meta.dir);
      expect(daemonRequests(pane.requests)).toEqual([]);
    });

    test("the launched controller is checked too", async () => {
      const controller = await launchedController({ sessionId: "ses_controller_alone" });
      // The Envoy entry's publish is gone, as in a process that never loaded it.
      resetEnvoyPluginInterfaceForTests();

      const lines = await errorsLogged(() =>
        expect(
          controller.handlers.get("session_start")?.({}, controller.context("ses_controller_alone"))
        ).rejects.toThrow("process would exit")
      );

      expect(controller.exits).toEqual([1]);
      expect(lines).toHaveLength(1);
      expect(lines[0]).toContain("@sjawhar/pi-envoy");
      expect(daemonRequests(controller.requests)).toEqual([]);
    });

    test("a person's own session is untouched: no Legion environment, no check, no exit", async () => {
      const fixture = await createPi({ bindEnvoy: false });
      const exits: number[] = [];
      setLegionBootstrapExitForTests((code) => {
        exits.push(code);
        throw new Error("process would exit");
      });
      legionExtension(fixture.pi);

      const lines = await errorsLogged(async () => {
        await expect(
          fixture.handlers.get("session_start")?.({}, sessionContext("ses_person"))
        ).resolves.toBeUndefined();
      });

      expect(exits).toEqual([]);
      expect(lines).toEqual([]);
    });

    test("/legion-claim-controller without the Envoy plugin answers the sentence, claims nothing, and never exits", async () => {
      process.env.ENVOY_URL = "http://envoy.test";
      process.env.LEGION_DAEMON_URL = "http://daemon.test";
      process.env.LEGION_PROJECT = "omp";
      process.env.LEGION_CONTROLLER_SECRET = CONTROLLER_SECRET;
      const requests: string[] = [];
      globalThis.fetch = (async (input) => {
        requests.push(new URL(input.toString()).pathname);
        return Response.json({});
      }) as typeof fetch;
      const fixture = await createPi({ bindEnvoy: false });
      const exits: number[] = [];
      setLegionBootstrapExitForTests((code) => {
        exits.push(code);
        throw new Error("process would exit");
      });
      legionExtension(fixture.pi);
      const claimCommand = fixture.commands.find(
        (command) => command.name === "legion-claim-controller"
      );
      if (claimCommand === undefined)
        throw new Error("controller claim command was not registered");

      await expect(
        claimCommand.handler("", commandContext(sessionContext("ses_interactive")))
      ).rejects.toThrow(
        `needs @sjawhar/pi-envoy at interface version ${ENVOY_PLUGIN_INTERFACE_VERSION}, found none`
      );

      expect(exits).toEqual([]);
      expect(requests).toEqual([]);
    });
  });
  // A root architect's or phase worker's pane carries its claim's boot token, which is not the
  // controller's. `/legion-claim-controller` run there is a takeover by hand, which needs the
  // operator's capability: it stops before any daemon call, so it never registers the worker's own
  // token (whose re-registration would replace its claim's capability) and never exits the worker.
  test("/legion-claim-controller in a phase worker's pane calls no daemon route and does not exit", async () => {
    const goldenState = JSON.parse(
      await readFile(
        path.join(import.meta.dir, "../../contracts/fixtures/daemon-api/state.json"),
        "utf8"
      )
    );
    const pane = await bootPane({
      role: "implementer",
      sessionId: "ses_worker",
      // The daemon serves its state for the pane's project, so a claim that went on would reach
      // claims/register.
      extraRoutes: (url) =>
        url.pathname === "/legion/v1/state"
          ? Response.json({ ...goldenState, daemon: { ...goldenState.daemon, project: "OMP" } })
          : undefined,
    });
    expect(pane.exits).toEqual([]);
    const booted = pane.requests.length;
    const claimCommand = pane.commands.find(
      (command) => command.name === "legion-claim-controller"
    );
    if (claimCommand === undefined) throw new Error("controller claim command was not registered");

    const refusal = await claimCommand.handler("", commandContext(pane.context)).then(
      () => undefined,
      (error: unknown) => error
    );
    expect(daemonRequests(pane.requests.slice(booted))).toEqual([]);
    expect(pane.exits).toEqual([]);
    expect(String(refusal)).toContain(
      "LEGION_CONTROLLER_SECRET or LEGION_CONTROLLER_SECRET_FILE is required to claim the controller."
    );
  });
  test("a claim registers, reports ready, measures nothing, and takes its Envoy role at the session's first turn", async () => {
    const calls: string[] = [];
    const pane = await bootPane({
      role: "tester",
      sessionId: "ses_worker",
      promptAgents: ["deep-worker", "oracle"],
      agentsExposed: true,
      capabilityHost: () => recordingCapabilityHost(calls),
    });

    expect(daemonRequests(pane.requests)).toEqual([
      {
        path: "/legion/v1/claims/register",
        body: {
          bootToken: pane.bootToken,
          sessionId: "ses_worker",
          ompSessionFile: "/tmp/ses_worker.jsonl",
          agentId: "ses_worker",
          pluginContract: PLUGIN_CONTRACT,
        },
      },
      {
        path: "/legion/v1/claims/ready",
        body: {
          claimToken: pane.claimToken,
          sessionId: "ses_worker",
          secret: pane.registration.secret,
          generation: pane.registration.generation,
        },
      },
    ]);
    // INFRA-1573: the name is taken last, so nothing of this session holds the role until one of
    // its turns has started. The boot is over and no role has been claimed.
    expect(pane.requests.map((request) => request.path)).not.toContain("/v1/roles/set");

    // The host's first-turn signal: `agent_start`, which `legion.ts` answers by telling the claim
    // session its turn has started, and the claim that runs behind it.
    await firstTurn(pane);

    // The Envoy role is the claim token, claimed after the registration issued it and after
    // ready. The claim names the process making it: the client instance the pane's own
    // registration carried, never a literal id, so a claim another process made under this
    // session id would not match.
    const roleClaimBody = {
      session_id: "ses_worker",
      role: pane.claimToken,
      client_instance_id: registeredClientInstance(pane.requests, "ses_worker"),
    };
    const paths = pane.requests.map((request) => request.path);
    const roleClaim = pane.requests.findIndex(
      (request) =>
        request.path === "/v1/roles/set" &&
        JSON.stringify(request.body) === JSON.stringify(roleClaimBody)
    );
    expect(roleClaim).toBeGreaterThan(paths.indexOf("/legion/v1/claims/register"));
    expect(roleClaim).toBeGreaterThan(paths.indexOf("/legion/v1/claims/ready"));
    expect(pane.exits).toEqual([]);
    // The boot measures nothing: no capability host member was called before its ready.
    expect(calls).toEqual([]);
  });

  // Contract entry 20261125170509: a registration that names the session this one replaces (the claim's session
  // the daemon forgot) has the role claim name it as `previous_session_id`, a hard claim as every
  // Legion claim is, so the listener hands that session's unread messages to this one.
  test("a claim whose registration replaces a session names it as the role claim's previous_session_id", async () => {
    let answer: Record<string, unknown> = {};
    const pane = await claimPane({
      role: "tester",
      sessionId: "ses_worker_after",
      register: () => Response.json(answer),
    });
    answer = { ...pane.registration, replaces: "ses_worker_before" };
    await pane.start();
    await firstTurn(pane);

    const roleClaims = pane.requests.filter((request) => request.path === "/v1/roles/set");
    expect(roleClaims.map((request) => request.body)).toEqual([
      {
        session_id: "ses_worker_after",
        role: pane.claimToken,
        previous_session_id: "ses_worker_before",
        client_instance_id: registeredClientInstance(pane.requests, "ses_worker_after"),
      },
    ]);
    expect(pane.exits).toEqual([]);
  });

  // dispatch://INFRA-2694: the daemon serves each caller the shape that caller's own contract
  // describes, and reads that contract from a request header. This pane states the contract of
  // the module it loaded (`daemonContract` of its own manifest) on every request it makes, a GET
  // included.
  test("every daemon request of a pane states this build's own daemon API contract", async () => {
    const stated: { readonly path: string; readonly contract: string | null }[] = [];
    const pane = await bootPane({
      role: "tester",
      sessionId: "ses_worker",
      extraRoutes: (url, _body, init) => {
        if (url.pathname.startsWith("/legion/")) {
          stated.push({
            path: url.pathname,
            contract: new Headers(init?.headers).get("Legion-Plugin-Contract"),
          });
        }
        return undefined;
      },
    });

    expect(pane.exits).toEqual([]);
    expect(stated.length).toBeGreaterThan(0);
    expect(stated.map((request) => request.contract)).toEqual(
      stated.map(() => String(PLUGIN_CONTRACT))
    );
  });
  test("does nothing for a session with no Legion environment markers", async () => {
    const requests: { readonly path: string }[] = [];
    process.env.ENVOY_URL = "http://envoy.test";
    delete process.env.LEGION_TREE;
    delete process.env.LEGION_ROLE;
    delete process.env.LEGION_CONTROLLER;
    delete process.env.LEGION_DAEMON_URL;
    globalThis.fetch = (async (input, init) => {
      const url = new URL(input.toString());
      requests.push({ path: url.pathname });
      const body = init?.body == null ? undefined : JSON.parse(init.body.toString());
      return Response.json({
        session_id: "ses_plain",
        machine_id: "machine",
        dir: "/tmp/legion-workspace",
        topics: [],
        ...deliveryFor(url.pathname, body, "ses_plain"),
      });
    }) as typeof fetch;
    const fixture = await createPi();
    legionExtension(fixture.pi);
    const sessionStart = fixture.handlers.get("session_start");
    if (sessionStart === undefined) throw new Error("session_start handler was not registered");

    await sessionStart({}, sessionContext("ses_plain"));

    // Envoy's own baseline self-registration (every session subscribes to its
    // own agent subject) still fires; nothing Legion-specific does.
    expect(requests.some((request) => request.path.startsWith("/legion/"))).toBe(false);
    expect(requests.some((request) => request.path === "/v1/roles/set")).toBe(false);
    expect(fixture.tools.find((tool) => tool.name === "legion")).toBeUndefined();
    expect(fixture.title.set).toEqual([]);
  });
  for (const [kind, role, issue] of [
    ["root-architect", "architect", "REPO-42"],
    ["phase-worker", "implementer", "REPO-43"],
  ] as const) {
    test(`never bootstraps, claims a role, or exits for a subagent session, even with ${kind} environment`, async () => {
      const { childFile } = await createSubagentTranscriptPaths();
      const pane = await claimPane({
        role,
        issue,
        sessionId: `ses_sub_${role}`,
        sessionFile: childFile,
      });

      await pane.start();

      expect(daemonRequests(pane.requests)).toEqual([]);
      expect(pane.requests.some((request) => request.path === "/v1/roles/set")).toBe(false);
      expect(pane.exits).toEqual([]);
      expect(pane.tools.find((tool) => tool.name === "legion")).toBeUndefined();
      expect(pane.title.set).toEqual([]);
    });
  }
  test("recognises a subagent by the session this process already bootstrapped when no transcript is on disk", async () => {
    // With the transcript in a SQL row there is no parent `.jsonl` beside the subagent's path, so
    // the on-disk layout says nothing; the guard must still fall back on what this process booted.
    // Neither transcript exists on disk: the row keys below name files nothing ever wrote.
    const baseDirectory = await mkdtemp(path.join(os.tmpdir(), "legion-sql-subagent-"));
    temporaryPaths.push(baseDirectory);
    const rootFile = path.join(baseDirectory, "sessions", "-repo", "2026_root.jsonl");
    const subagentFile = path.join(
      baseDirectory,
      "sessions",
      "-repo",
      "2026_root",
      "2026_task.jsonl"
    );

    const root = await bootPane({
      role: "architect",
      issue: "REPO-42",
      sessionId: "ses_root_sql",
      sessionFile: rootFile,
    });
    expect(root.tools.find((tool) => tool.name === "legion")).toBeDefined();
    const requestsAfterRoot = root.requests.length;

    // The root runs a `task`: a fresh extension instance binds in the same process and its
    // subagent session starts with a different transcript path and the inherited environment.
    const subagent = await createPi();
    legionExtension(subagent.pi);
    const subagentStart = subagent.handlers.get("session_start");
    if (subagentStart === undefined) throw new Error("subagent handlers were not registered");
    const subagentContext = sessionContext("ses_root_sql_task", subagentFile);
    await subagentStart({}, subagentContext);

    // Only Envoy's own direct-subject registration for the new session may follow: no Legion
    // daemon route and no role claim.
    const afterRoot = root.requests.slice(requestsAfterRoot).map((request) => request.path);
    expect(afterRoot.filter((requestPath) => requestPath !== "/v1/interests/subscribe")).toEqual(
      []
    );
    expect(root.exits).toEqual([]);
    expect(subagent.tools.find((tool) => tool.name === "legion")).toBeUndefined();
  });
  // Oh My Pi's `ensureOnDisk` publishes the transcript and throws its SessionLockError when another
  // writer holds that file's publish lock; the rewrite is discarded and a later publish may succeed.
  const sessionLockError = (sessionFile: string): Error => {
    const error = new Error(
      `Session publish lock unavailable for ${sessionFile}: another writer holds the publish lock. The staged rewrite was discarded without publishing.`
    );
    error.name = "SessionLockError";
    return error;
  };
  /** A hook's outcome: a rejected hook is a failed session start or navigation. */
  type HookOutcome = { readonly value: unknown } | { readonly error: string };
  /** Each hook's outcome, run one after another in order. */
  const hookOutcomes = async (hooks: readonly (() => unknown)[]): Promise<HookOutcome[]> => {
    const outcomes: HookOutcome[] = [];
    for (const hook of hooks) {
      outcomes.push(
        await Promise.resolve()
          .then(hook)
          .then(
            (value) => ({ value }),
            (error: unknown) => ({ error: error instanceof Error ? error.message : String(error) })
          )
      );
    }
    return outcomes;
  };
  test("a subagent whose first transcript publish loses the session lock is still recognised at the next hook", async () => {
    const { childFile } = await createSubagentTranscriptPaths();
    // The host's roster does not list this session, so the transcript decides; its first publish
    // loses the lock to another writer and every later one succeeds.
    const lockError = sessionLockError(childFile);
    let publishes = 0;
    // legion.ts alone, so the publish that loses the lock is this instance's own first check (each
    // extension instance keeps its own answer; envoy.ts asks through the same check).
    const pane = await claimPane({
      role: "implementer",
      sessionId: "ses_sub_lock",
      sessionFile: childFile,
      bindEnvoy: false,
      ensureOnDisk: async () => {
        publishes++;
        if (publishes === 1) throw lockError;
      },
    });
    // A session navigation is the next hook that asks the subagent check (`afterSessionChange`).
    const navigates = () => hook(pane.handlers, "session_tree")({}, pane.context);
    const warnings: string[] = [];
    const stopSink = logger.registerLogSink((entry) => {
      if (entry.level === "warn") warnings.push(JSON.stringify(entry));
    });
    let outcomes: HookOutcome[];
    try {
      outcomes = await hookOutcomes([() => pane.start(), navigates, navigates]);
    } finally {
      stopSink();
    }

    // Every hook answers as a subagent's: no claim, no daemon route, no exit, no tool.
    expect(outcomes).toEqual([{ value: undefined }, { value: undefined }, { value: undefined }]);
    expect(daemonRequests(pane.requests)).toEqual([]);
    expect(pane.exits).toEqual([]);
    expect(pane.tools.find((tool) => tool.name === "legion")).toBeUndefined();
    // The failed publish was asked again once, at the next hook, and the settled answer is kept.
    expect(publishes).toBe(2);
    expect(warnings.filter((warning) => warning.includes(lockError.message))).toHaveLength(1);
  });
  test("a subagent the host's roster names is recognised without publishing its transcript", async () => {
    // No parent transcript sits beside this path (a `--no-session` parent's subagents land in a
    // temporary omp-task-* directory), and every publish loses the lock: only the roster can say.
    const baseDirectory = await mkdtemp(path.join(os.tmpdir(), "legion-roster-subagent-"));
    temporaryPaths.push(baseDirectory);
    const childFile = path.join(baseDirectory, "omp-task-scout", "Scout.jsonl");
    testAgentRoster().push(
      {
        id: "Main",
        kind: "main",
        session: { sessionManager: { getSessionId: () => "ses_roster_parent" } },
        sessionFile: null,
      },
      {
        id: "Scout",
        kind: "sub",
        session: { sessionManager: { getSessionId: () => "ses_roster_sub" } },
        sessionFile: childFile,
      }
    );
    let publishes = 0;
    const pane = await claimPane({
      role: "architect",
      issue: "REPO-42",
      sessionId: "ses_roster_sub",
      sessionFile: childFile,
      ensureOnDisk: async () => {
        publishes++;
        throw sessionLockError(childFile);
      },
    });

    // The start is the one hook asked; a later navigation would be answered the same way.
    const outcomes = await hookOutcomes([() => pane.start()]);

    expect(outcomes).toEqual([{ value: undefined }]);
    expect(daemonRequests(pane.requests)).toEqual([]);
    expect(pane.exits).toEqual([]);
    expect(pane.tools.find((tool) => tool.name === "legion")).toBeUndefined();
    expect(publishes).toBe(0);
  });
  test("a session the host's roster calls main boots as the top-level session even where its transcript sits like a subagent's", async () => {
    // The roster's answer outranks the transcript layout. A check that let the layout win would
    // need the transcript, and so a publish, before it could answer: LEGION-491's lock race again.
    // On disk the layout says subagent: a `.jsonl` sits beside this transcript's directory.
    const { childFile } = await createSubagentTranscriptPaths();
    testAgentRoster().push({
      id: "Main",
      kind: "main",
      session: { sessionManager: { getSessionId: () => "ses_roster_main" } },
      sessionFile: childFile,
    });
    const pane = await bootPane({
      role: "architect",
      issue: "REPO-42",
      sessionId: "ses_roster_main",
      sessionFile: childFile,
    });

    expect(daemonRequests(pane.requests).map((request) => request.path)).toContain(
      "/legion/v1/claims/register"
    );
    expect(pane.tools.find((tool) => tool.name === "legion")).toBeDefined();
    expect(pane.exits).toEqual([]);
  });
  test("throws naming the missing variable when a phase worker boots without LEGION_BOOT_TOKEN", async () => {
    const pane = await claimPane({ role: "tester" });
    delete process.env.LEGION_BOOT_TOKEN_FILE;

    await expect(pane.start()).rejects.toThrow("LEGION_BOOT_TOKEN is required for Legion");
  });
  test("boots a phase worker with the boot token read from LEGION_BOOT_TOKEN_FILE, ignoring LEGION_BOOT_TOKEN", async () => {
    const pane = await claimPane({ role: "tester" });
    process.env.LEGION_BOOT_TOKEN = "decoy";
    await pane.start();

    expect(daemonRequests(pane.requests)[0]).toMatchObject({
      path: "/legion/v1/claims/register",
      body: { bootToken: pane.bootToken },
    });
  });
  // The variable is named and the path is not: a token pasted where the path goes would be the
  // path, and the error is printed (envoy-client's readSecretFile).
  test("exits the phase worker naming LEGION_BOOT_TOKEN_FILE, never its path, when the file is unreadable, never falling back to LEGION_BOOT_TOKEN", async () => {
    const pane = await claimPane({ role: "tester" });
    process.env.LEGION_BOOT_TOKEN = "decoy";
    process.env.LEGION_BOOT_TOKEN_FILE = "/nonexistent/legion-secrets/tester";

    const refusal = await pane.start().then(
      () => undefined,
      (error: unknown) => error
    );
    expect(refusal).toBeInstanceOf(Error);
    expect((refusal as Error).message).toContain(
      "LEGION_BOOT_TOKEN_FILE names a file that could not be read (ENOENT)"
    );
    expect(Bun.inspect(refusal)).not.toContain("/nonexistent/legion-secrets/tester");
    expect(daemonRequests(pane.requests)).toEqual([]);
  });
  test("registers the legion tool, and only it, once a sub-architect's claim boots", async () => {
    const pane = await claimPane({ role: "architect" });
    const toolsBeforeBoot = pane.tools.length;

    await pane.start();

    expect(pane.tools.slice(toolsBeforeBoot).map((tool) => tool.name)).toEqual(["legion"]);
    expect(pane.activeTools).toContain("legion");
  });
  test("leaves the repository-scoped jj config untouched at worker boot: identity is the pane's environment, not config", async () => {
    // Every issue workspace is a workspace of one shared clone, and `--repo` config is one file
    // for all of them: a boot that wrote its identity there would set the author for every other
    // tree (LEGION-44). A sentinel written before boot must survive it — neither overwritten
    // with the daemon-reported identity nor removed (that one-time cleanup is provisioning's,
    // daemon-side).
    const workspace = await createJjWorkspace();
    await setJjRepoConfig(workspace, "user.name", "Sentinel Before Boot");

    await bootPane({ role: "implementer", workspace });

    expect(await jjRepoConfig(workspace, "user.name")).toBe('user.name = "Sentinel Before Boot"');
    expect(await jjRepoConfig(workspace, "user.email")).toBe("");
  });
  test("its tool_call hook refuses nothing and mints nothing for a call, in any role", async () => {
    // No pane rule and no grant mint (LEGION-631): the `legion` tool's own operations mint their
    // grants in-process, and the role prompts alone say who runs what. The hook this entry does
    // register (INFRA-1274) records the call's arguments for the stall watch and answers nothing,
    // so it blocks no call and revises no arguments. The pane runs both extensions, as a Legion
    // pane does, and the fixture's handlers are shared: envoy.ts registers a `tool_call` hook of
    // its own, which writes the session's title for the `dispatch` command and answers nothing
    // either, so what the host is handed for this call is nothing at all.
    const call = {
      toolName: "bash",
      toolCallId: "toolu_pane",
      input: { command: "jj undo", timeout: 120 },
    };
    const worker = await bootPane({ role: "implementer", sessionId: "ses_implementer_hook" });
    expect(await hook(worker.handlers, "tool_call")(call, worker.context)).toBeUndefined();
    const root = await bootPane({
      role: "architect",
      issue: "REPO-42",
      sessionId: "ses_root_hook",
    });
    expect(await hook(root.handlers, "tool_call")(call, root.context)).toBeUndefined();
    expect(daemonRequests(root.requests).map((request) => request.path)).not.toContain(
      "/legion/v1/grants"
    );
  });
  test("materializes the session transcript before the boot handshake", async () => {
    const order: string[] = [];
    const pane = await claimPane({
      role: "architect",
      issue: "REPO-42",
      sessionId: "ses_ensure_on_disk",
      ensureOnDisk: async () => {
        order.push("ensureOnDisk");
      },
      extraRoutes: (url) => {
        order.push(`fetch:${url.pathname}`);
        return undefined;
      },
    });
    await pane.start();

    expect(order.indexOf("ensureOnDisk")).toBeGreaterThanOrEqual(0);
    expect(order.indexOf("ensureOnDisk")).toBeLessThan(
      order.indexOf("fetch:/legion/v1/claims/register")
    );
  });
  test("registers no legion tool until a session's claim boots", async () => {
    const fixture = await createPi();

    legionExtension(fixture.pi);

    expect(fixture.tools.find((tool) => tool.name === "legion")).toBeUndefined();
  });

  describe("a phase worker left idle with its phase open", () => {
    // What OMP hands the hooks: the daemon's assignment arrives as a user message (its RPC
    // `prompt`), an Envoy delivery as an `envoy-message` custom message, and `session_stop` fires
    // when a top-level run is about to settle, carrying the run's last assistant message.
    const assignment = {
      message: {
        role: "user",
        attribution: "user",
        content: [{ type: "text", text: "Implement REPO-43." }],
      },
    };
    const envoyEvent = {
      message: {
        role: "custom",
        customType: "envoy-message",
        display: true,
        content: "envoy:\n  notice: CI finished",
      },
    };
    /** An assistant reply that says `text` and stopped of its own accord. */
    const saying = (text: string) => ({
      role: "assistant",
      content: [{ type: "text", text }],
      stopReason: "stop",
    });
    const settlingOn = (text: string, signal = new AbortController().signal) => ({
      messages: [],
      turn_id: 0,
      last_assistant_message: saying(text),
      session_id: "ses_stall",
      stop_hook_active: false,
      signal,
    });
    /** The run Oh My Pi ends when the provider refuses the turn: the last assistant reply is
     * stopped at `error`, with the provider's words beside it, and nothing was said. */
    const refusedBy = (message: string, signal = new AbortController().signal) => ({
      messages: [],
      turn_id: 0,
      last_assistant_message: {
        role: "assistant",
        content: [],
        stopReason: "error",
        errorMessage: message,
      },
      session_id: "ses_stall",
      stop_hook_active: false,
      signal,
    });
    /** An assistant message that ran a real tool call, as Oh My Pi hands it to `message_end`: its
     * tool-call block is `toolCall` (`packages/pi-shared/src/agent-stream.ts` reads the same
     * shape), not Claude Code's `tool_use`. */
    const ranTool = {
      message: {
        role: "assistant",
        content: [
          { type: "text", text: "Reading the file." },
          { type: "toolCall", id: "toolu_1", name: "read", arguments: { file_path: "main.py" } },
        ],
      },
    };
    /** The session's hooks, driven as OMP drives them. */
    const session = (handlers: Map<string, Handler>, context: SessionContext) => ({
      arrives: (message: unknown) => hook(handlers, "message_start")(message, context),
      settles: (text: string, signal?: AbortSignal) =>
        hook(handlers, "session_stop")(settlingOn(text, signal), context),
      /** A turn the provider refused, as `session_stop` sees it. */
      refuses: (message: string) => hook(handlers, "session_stop")(refusedBy(message), context),
      /** The run's end, which is what reports the turn's outcome to the daemon. */
      ends: (event: unknown) => hook(handlers, "agent_end")(event, context),
      /** The daemon's prompt arriving over RPC, as Oh My Pi hands it to `input`. */
      prompted: (text: string) => hook(handlers, "input")({ text, source: "rpc" }, context),
      /** A run starting, whatever started it. */
      starts: () => hook(handlers, "agent_start")({}, context),
    });
    /** jj's root commit: `@-` of a workspace fresh from `jj git init`, which is what a phase that
     * writes no handoff (retro, here) reports as the commit it stands on. */
    const ROOT_COMMIT = "0000000000000000000000000000000000000000";
    /** What the stand-in daemon calls the work REPO-43's implementer owes, and the reminder that
     * names it: the reminder renders the daemon's answer and nothing of its own. */
    const STALL_WORK = "the retro phase of REPO-43";
    const STALL_REMINDER = owedReminder(STALL_WORK);
    /** The stand-in daemon's two answers to `POST /legion/v1/claims/owed`. */
    const owesWork = () => Response.json({ owes: true, work: STALL_WORK });
    const owesNothing = () => Response.json({ owes: false, work: "" });
    const bootStalling = async (options: {
      readonly role?: LegionRole;
      readonly issue?: IssueKey;
      /** The phase the daemon's record of REPO-43 stands in: retro, unless given. */
      readonly phase?: string;
      readonly branch?: readonly unknown[];
      /** The daemon's answer to `POST /legion/v1/handoff/complete`: success unless given. */
      readonly complete?: () => Response;
      /** The daemon's answer to `POST /legion/v1/claims/owed` until the case changes it
       * (`answersOwed`): that the claim owes `STALL_WORK`, unless given. This answer alone
       * decides whether a reminder goes out. */
      readonly owed?: (init: RequestInit | undefined) => Response | Promise<Response>;
      /** The daemon's answer to `POST /legion/v1/claims/activity`: the empty 204, unless given. */
      readonly activity?: (init: RequestInit | undefined) => Response | Promise<Response>;
      /** What `ctx.getAsyncJobSnapshot()` answers this pane. */
      readonly asyncJobs?: () => AsyncJobSnapshot | null;
      /** Which extension handles a session event first: the manifest's `envoy.ts` unless given. */
      readonly order?: "envoy.ts" | "legion.ts";
      /** The session manager's `ensureOnDisk`: a publish that succeeds at once, unless given. */
      readonly ensureOnDisk?: () => Promise<void>;
    }) => {
      let owed = options.owed ?? owesWork;
      // Nothing in these panes reaches the architect: the notice a run of reminders earns is the
      // real binary's case (extensions/legion-phase-stall-omp.test.ts), so the threshold is put
      // out of every mocked pane's reach and the reminding itself is what is measured here.
      process.env.LEGION_STALL_ARCHITECT_AFTER = "99";
      // The pane's workspace is a jj repository, as an issue workspace is: `handoff_complete`
      // finds the commit it reports there with PATH's jj. REPO-43 stands at retro, a phase that
      // writes no handoff, so the commit is the one the workspace stands on.
      const workspace = await createJjWorkspace();
      const state = {
        daemon: {
          project: "OMP",
          schemaVersion: 1,
          boots: 1,
          firstBootAt: "2026-09-18T14:03:27Z",
          startedAt: "2026-09-22T09:15:02Z",
        },
        admission: { cap: 1, active: ["REPO-42"], waiting: [], trees: ["REPO-42"], blocked: [] },
        issues: {
          "REPO-43": {
            key: "REPO-43",
            generation: 2,
            phase: options.phase ?? "retro",
            status: "in_progress",
            repo: "acme/widgets",
            defaultBranch: "main",
            workers: {},
          },
        },
        pendingStatusWrites: [],
        heldOutboxRows: [],
        strandedClaims: [],
        wakesWaiting: [],
        capabilities: [],
        repositories: {
          live: [{ repo: "acme/widgets", apps: { implement: true, review: true } }],
          withoutWebhookApp: [],
          caches: [],
        },
        settings: { review_round_cap: 3, worker_boot_timeout_seconds: 120 },
        consumers: [],
      };
      const booted = await bootPane({
        role: options.role ?? "implementer",
        issue: options.issue,
        sessionId: "ses_stall",
        workspace,
        branch: options.branch,
        asyncJobs: options.asyncJobs,
        order: options.order,
        ensureOnDisk: options.ensureOnDisk,
        extraRoutes: (url, _body, init) => {
          if (url.pathname === "/legion/v1/issues/REPO-43/record") {
            return Response.json(state.issues["REPO-43"]);
          }
          if (url.pathname === "/legion/v1/claims/owed") return owed(init);
          if (url.pathname === "/legion/v1/grants") {
            return Response.json({ grantId: "grant-stall", expiresAt: "2099-01-01T00:00:00Z" });
          }
          if (url.pathname === "/legion/v1/handoff/complete") {
            return options.complete?.() ?? Response.json({});
          }
          if (url.pathname === "/legion/v1/phase/backward") return Response.json({});
          if (url.pathname === "/legion/v1/claims/activity") {
            return options.activity?.(init) ?? new Response(null, { status: 204 });
          }
          if (url.pathname === "/legion/v1/claims/ready-for-update") {
            return new Response(null, { status: 204 });
          }
          return undefined;
        },
      });
      const legionTool = booted.tools.find((tool) => tool.name === "legion");
      if (legionTool === undefined) throw new Error("the worker has no legion tool");
      return {
        ...booted,
        ...session(booted.handlers, booted.context),
        legionTool,
        /** What the daemon answers `claims/owed` from now on: its record has moved. */
        answersOwed: (answer: () => Response) => {
          owed = answer;
        },
        /** Calls the tool's `handoff_complete`: its result, and the daemon requests it made. */
        completes: async () => {
          const before = booted.requests.length;
          const result = await legionTool.execute(
            "call-complete",
            { op: "handoff_complete", summary: "Done." },
            undefined,
            undefined,
            booted.context
          );
          return { result, calls: daemonRequests(booted.requests.slice(before)) };
        },
      };
    };
    const followUp = (text: string) => ({
      continue: true,
      additionalContext: expect.stringContaining(text),
    });
    /** Every reminder the pane steered into the session, with the options it was sent under: one
     * per reminder a timer delivered. The first reminder of a run is `session_stop`'s own answer
     * and steers nothing. */
    const steered = (pane: {
      readonly sentMessages: SentMessage[];
      readonly sentMessageOptions: unknown[];
    }) =>
      pane.sentMessages.flatMap((message, i) =>
        "customType" in message && message.customType === "legion-phase-reminder"
          ? [{ message, options: pane.sentMessageOptions[i] }]
          : []
      );
    /** One steered reminder, as `pi.sendMessage` took it: a turn starts on it. */
    const steeredReminder = (reminder: string) => ({
      message: { customType: "legion-phase-reminder", content: reminder, display: true },
      options: { deliverAs: "steer", triggerTurn: true },
    });
    /** Fires the timer the pane armed last, as the host does once its delay is up. */
    const fires = async (pane: ClaimPane) => {
      const timer = pane.timers.at(-1);
      if (timer === undefined) throw new Error("the pane armed no reminder timer");
      await timer.callback();
    };
    /** The phase-stall records the pane appended to its transcript, in order: what a relaunch
     * restores from. */
    const recorded = (pane: ClaimPane) =>
      pane.entries
        .filter((entry) => entry.customType === PHASE_STALL_ENTRY)
        .map((entry) => entry.data);
    /** A branch holding one phase-stall record, as a resumed worker's own transcript does. */
    const branchAt = (data: unknown) => [{ type: "custom", customType: PHASE_STALL_ENTRY, data }];
    /** The body of each `POST /legion/v1/claims/activity` the pane made, in order. */
    const activityReports = (pane: ClaimPane) =>
      pane.requests
        .filter((request) => request.path === "/legion/v1/claims/activity")
        .map((request) => request.body);
    const turnOutcomes = (pane: ClaimPane) =>
      daemonRequests(pane.requests)
        .filter((request) => request.path === "/legion/v1/claims/turn-outcome")
        .map((request) => request.body);
    /** Runs every interval callback the pane armed, as the host does when the period is up. */
    const ticks = async (pane: ClaimPane) => {
      for (const tick of pane.intervals) await tick();
    };

    // INFRA-945: the daemon releases no claim whose last report is older than its last turn, so
    // every settle reports, and between turns only a change of what the report says does.
    test("every settle reports what this session is doing, and a tick reports only a change", async () => {
      let jobs: AsyncJobSnapshot | null = {
        running: [
          { id: "bg_1", type: "bash", status: "running", label: "sleep 8", startTime: 1 },
          { id: "t_1", type: "task", status: "running", label: "deep-worker", startTime: 2 },
        ],
        recent: [],
        delivery: { queued: 0, delivering: false, pendingJobIds: [] },
      };
      const worker = await bootStalling({ asyncJobs: () => jobs });
      await worker.arrives(assignment);

      await worker.settles("Pushed.");

      expect(activityReports(worker)).toEqual([
        {
          claimToken: worker.claimToken,
          sessionId: "ses_stall",
          secret: worker.registration.secret,
          activity: {
            at: expect.any(String),
            backgroundWork: { running: true, kinds: ["async-job", "subagent"] },
            // The continuation is the first reminder of the run, so no timer is armed for it.
            phase: { nextReminderAt: null },
          },
        },
      ]);

      // Nothing has changed, so the ticks between turns send nothing.
      await ticks(worker);
      expect(activityReports(worker)).toHaveLength(1);

      // The jobs ended: the next tick says so, and the one after it sends nothing again.
      jobs = {
        running: [],
        recent: [],
        delivery: { queued: 0, delivering: false, pendingJobIds: [] },
      };
      await ticks(worker);
      await ticks(worker);
      expect(activityReports(worker)).toHaveLength(2);
      expect(activityReports(worker).at(-1)).toMatchObject({
        activity: { backgroundWork: { running: false, kinds: [] } },
      });

      // The second settle arms the ordinary reminder, and reports the wake it armed: the moment
      // the settle read from the clock, which the row holds still, plus the reminder's delay.
      const settledAt = Date.UTC(2026, 10, 14, 9, 30);
      setSystemTime(new Date(settledAt));
      try {
        await worker.settles("Still pushing.");
      } finally {
        setSystemTime();
      }
      expect(activityReports(worker)).toHaveLength(3);
      const wake = activityReports(worker).at(-1) as {
        activity: { phase: { nextReminderAt: string | null } };
      };
      expect(wake.activity.phase.nextReminderAt).toBe(
        new Date(settledAt + DEFAULT_STALL_LIMITS.reminderMs).toISOString()
      );
    });

    // A session that holds no claim is no claim's pod: it has nothing to report and no secret to
    // report with.
    test("a session with no claim sends no activity report", async () => {
      const pane = await claimPane({ role: "implementer" });
      const context = pane.context;
      const stop = pane.handlers.get("session_stop");
      if (stop === undefined) throw new Error("the pane registered no session_stop");

      await stop(settlingOn("Pushed."), context);

      expect(pane.requests).toEqual([]);
      expect(pane.intervals).toEqual([]);
    });

    /** A run's end as `agent_end` carries it, its last reply saying `text`, with the flags the
     * host sets on an end it goes on from. */
    const endedOn = (
      text: string,
      goesOn: { readonly willContinue?: true; readonly awaitingAsyncWork?: true } = {}
    ) => ({
      ...goesOn,
      messages: [saying(text)],
    });
    /** One activity report as the daemon takes it, from a session running no background work. */
    const reportOf = (pane: ClaimPane, nextReminderAt: string | null) => ({
      claimToken: pane.claimToken,
      sessionId: "ses_stall",
      secret: pane.registration.secret,
      activity: {
        at: expect.any(String),
        backgroundWork: { running: false, kinds: [] },
        phase: { nextReminderAt },
      },
    });

    // Oh My Pi closes some turns without calling any `session_stop` handler (an abort in progress,
    // a disposed session or a prompt generation that moved returns before the handlers run). Such
    // a turn's one activity report is the one its `agent_end` sends: without it, the daemon never
    // sees the turn end and keeps its pod. Red without that report.
    test("a turn the host closes with no session_stop pass is reported once, at its agent_end", async () => {
      const architect = await bootStalling({ role: "architect", issue: "REPO-43" });
      await architect.starts();
      await architect.arrives(assignment);

      await architect.ends(endedOn("Spec posted."));

      expect(activityReports(architect)).toEqual([reportOf(architect, null)]);
    });

    // The two paths never both report one turn: the host awaits the `session_stop` pass before it
    // emits that turn's `agent_end`, which then sends nothing of its own; and the pass's mark is
    // its own turn's, so the next turn, closed with no pass, is still reported at its end. Red
    // when `agent_end` ignores the pass, and when the mark outlives both its turn's end and the
    // next run's start.
    test("a turn its session_stop pass reported is not reported again at its agent_end, and the next turn is judged on its own", async () => {
      const architect = await bootStalling({ role: "architect", issue: "REPO-43" });
      await architect.starts();
      await architect.arrives(assignment);

      await architect.settles("Spec posted.");
      await architect.ends(endedOn("Spec posted."));
      expect(activityReports(architect)).toEqual([reportOf(architect, null)]);

      await architect.starts();
      await architect.ends(endedOn("Waves released."));
      expect(activityReports(architect)).toEqual([
        reportOf(architect, null),
        reportOf(architect, null),
      ]);
    });

    // After the deferred `session_stop` pass of a run that waited on a background job, a wake that
    // came during the pass makes the pinned host publish no end for that run, and the wake starts
    // the next run (`AgentSession.#maybeFinishDeferredAgentEnd`). The mark that pass left is its
    // own run's, so the next run's end does not take
    // it for a pass's report, and the next turn the host closes with no pass is reported at its
    // end, once. Red when a mark is the session's rather than its run's: that turn then sends no
    // report.
    test("the mark of a pass whose run gets no agent_end is that run's, so a turn closed with no pass after it is reported", async () => {
      const architect = await bootStalling({ role: "architect", issue: "REPO-43" });
      await architect.starts();
      await architect.arrives(assignment);

      // The run waits on a background job: the host publishes its end before its pass, which it
      // defers until the wait ends, and the pass reports the turn.
      await architect.ends(
        endedOn("Waiting on the job.", { willContinue: true, awaitingAsyncWork: true })
      );
      expect(activityReports(architect)).toEqual([]);
      await architect.settles("Waiting on the job.");
      expect(activityReports(architect)).toEqual([reportOf(architect, null)]);

      // A wake came during the pass, so no end follows it: the next run starts, and the host
      // closes that run's turn with no pass.
      await architect.starts();
      await architect.ends(endedOn("Read the job's result."));
      expect(activityReports(architect)).toEqual([
        reportOf(architect, null),
        reportOf(architect, null),
      ]);
    });

    /** An `ensureOnDisk` that loses the transcript's publish lock at every call of the subagent
     * check (Oh My Pi's `SessionLockError`), so the pane's check never settles and publishes again
     * at each hook that asks it (`subagentSessionCheck`), and that waits first on whatever `hold`
     * names: one call's worth, taken by the call that finds it. The boot's own publish before it
     * registers (legion.ts's `persistedTranscript`, the one other caller) goes through. A
     * `session_stop` pass asks that check before anything else, so a held publish is the pass the
     * runner stops waiting for. */
    const losingPublish = () => {
      const publish: { hold: Promise<void> | undefined } = { hold: undefined };
      const ensureOnDisk = async () => {
        if (new Error().stack?.includes("persistedTranscript") === true) return;
        const held = publish.hold;
        publish.hold = undefined;
        await held;
        throw Object.assign(
          new Error(
            "Session publish lock unavailable for /tmp/ses_stall.jsonl: another writer holds the publish lock."
          ),
          { name: "SessionLockError" }
        );
      };
      return { publish, ensureOnDisk };
    };

    // The pinned runner stops waiting for a `session_stop` handler on an abort of the pass and at
    // its timeout (`raceHandlerWithTimeout` in `extensibility/extensions/runner.ts`), and the host
    // then publishes the run's end while the pass still awaits. Here the pass
    // awaits the publish of the transcript its subagent check asks for. The end reports the turn,
    // once; the pass, its await returned after the abort, reports nothing and leaves no mark; and
    // the next turn the host closes with no pass is reported, once. Red when the pass marks and
    // settles after its await whatever happened meanwhile: the turn is reported twice.
    test("a session_stop pass the runner stopped waiting for reports nothing, and the next turn closed with no pass is reported once", async () => {
      const { publish, ensureOnDisk } = losingPublish();
      const architect = await bootStalling({ role: "architect", issue: "REPO-43", ensureOnDisk });
      // No transcript of this process's is on record, so the transcript on disk says top-level.
      envoyPluginInterface().bootstrappedSession.file = undefined;
      await architect.starts();
      await architect.arrives(assignment);

      // The pass waits on its publish.
      const published = Promise.withResolvers<void>();
      publish.hold = published.promise;
      const interrupted = new AbortController();
      const stop = settlingOn("Spec posted.", interrupted.signal);
      const pass = hook(architect.handlers, "session_stop")(stop, architect.context);

      // The runner stopped waiting for it: the host ends the run, and the next run starts.
      await architect.ends({ messages: [stop.last_assistant_message] });
      expect(activityReports(architect)).toEqual([reportOf(architect, null)]);
      await architect.starts();

      // The abort comes, the publish returns, and the pass returns having reported nothing.
      interrupted.abort();
      published.resolve();
      expect(await pass).toBeUndefined();
      expect(activityReports(architect)).toEqual([reportOf(architect, null)]);

      await architect.ends(endedOn("Read the review."));
      expect(activityReports(architect)).toEqual([
        reportOf(architect, null),
        reportOf(architect, null),
      ]);
    });

    // The runner also stops waiting for a `session_stop` handler at its timeout, and that aborts
    // nothing: the pass's signal stays live. The host then ends the run with no `willContinue`,
    // and that end reports the turn, once. Here the pass's await returns after that end and before
    // the next run starts, so the run's end is the one sign that the pass is too late. The pass
    // then reports nothing and leaves no mark, and the next turn the host closes with no pass is
    // reported, once. Red when a pass whose await returns after its run's end marks and settles:
    // the turn is reported twice.
    test("a session_stop pass the runner stopped waiting for at its timeout reports nothing once its await returns, and the next turn closed with no pass is reported once", async () => {
      const { publish, ensureOnDisk } = losingPublish();
      const architect = await bootStalling({ role: "architect", issue: "REPO-43", ensureOnDisk });
      envoyPluginInterface().bootstrappedSession.file = undefined;
      await architect.starts();
      await architect.arrives(assignment);

      // The pass waits on its publish. Its signal never aborts.
      const published = Promise.withResolvers<void>();
      publish.hold = published.promise;
      const stop = settlingOn("Spec posted.");
      const pass = hook(architect.handlers, "session_stop")(stop, architect.context);

      // The runner stopped waiting for it at its timeout: the host ends the run with no
      // `willContinue`.
      await architect.ends({ messages: [stop.last_assistant_message] });
      expect(activityReports(architect)).toEqual([reportOf(architect, null)]);

      // The next run has not started. The publish returns, and the pass returns having reported
      // nothing.
      published.resolve();
      expect(await pass).toBeUndefined();
      expect(activityReports(architect)).toEqual([reportOf(architect, null)]);

      await architect.starts();
      await architect.ends(endedOn("Read the review."));
      expect(activityReports(architect)).toEqual([
        reportOf(architect, null),
        reportOf(architect, null),
      ]);
    });

    // An aborted pass (an interrupt, a shutdown) returns before it reports, so it is no pass that
    // reported its turn: the turn's `agent_end` reports it, once. Red when an aborted pass marks
    // its turn as reported.
    test("a turn whose session_stop pass was aborted is reported at its agent_end", async () => {
      const architect = await bootStalling({ role: "architect", issue: "REPO-43" });
      await architect.starts();
      const interrupted = new AbortController();
      interrupted.abort();

      expect(await architect.settles("Spec posted.", interrupted.signal)).toBeUndefined();
      expect(activityReports(architect)).toEqual([]);
      await architect.ends(endedOn("Spec posted."));

      expect(activityReports(architect)).toEqual([reportOf(architect, null)]);
    });

    // An end the host goes on from is no turn's end: a retry or a continuation it has scheduled
    // (`willContinue`), or a background job's result it waits for (`awaitingAsyncWork`, set with
    // `willContinue`), whose run gets the `session_stop` pass the host deferred. Nor is a `task`
    // subagent's run a turn of this session. No pass ran for any of them, and none is reported
    // here: red when either end, or the subagent's run, sends a report.
    test("an end the host goes on from, and a subagent's run, send no activity report", async () => {
      const architect = await bootStalling({ role: "architect", issue: "REPO-43" });
      await architect.starts();

      await architect.ends(endedOn("Retrying.", { willContinue: true }));
      await architect.ends(
        endedOn("Waiting on the job.", { willContinue: true, awaitingAsyncWork: true })
      );
      await hook(architect.handlers, "agent_end")(endedOn("Found the file."), {
        ...architect.context,
        agent: { kind: "sub" },
      });

      expect(activityReports(architect)).toEqual([]);
    });

    // A steered run's non-terminal end sets neither flag: the host holds the steered message,
    // which `ctx.hasPendingMessages()` answers, and starts a run for it, whose end reports the
    // turn: here its pass, once, whose settle is the run's first and is answered by the run's own
    // continuation. Red when an end at which the host holds a message is taken for a turn closed
    // with no pass: the phase worker then settles at no turn's end, warns that the reminder it
    // earned is not sent, and reports.
    test("an end at which the host holds a message to go on with sends no activity report", async () => {
      const worker = await bootStalling({});
      await worker.starts();
      await worker.arrives(assignment);

      const { warnings } = await loggedWarnings(async () => {
        await hook(worker.handlers, "agent_end")(endedOn("Reading the steer."), {
          ...worker.context,
          hasPendingMessages: () => true,
        });
      });
      expect(warnings).toEqual([]);
      expect(activityReports(worker)).toEqual([]);

      await worker.starts();
      expect(await worker.settles("Answered the steer.")).toEqual(followUp("handoff_complete"));
      // The host takes that continuation, so the run's end goes on (`willContinue`). An end with
      // no `willContinue` here would say the host ran no turn on it, which re-arms the reminder
      // and reports its wake (`continuationDropped`).
      await worker.ends({ ...endedOn("Answered the steer."), willContinue: true });
      expect(activityReports(worker)).toEqual([reportOf(worker, null)]);
    });

    // The host takes the message it holds for its next turn without waiting on this entry's
    // `agent_end` handlers, which the runner awaits one after another, so the message can be gone
    // by the time any handler after the first runs: here the host takes it as soon as the first
    // one yields. The pane binds this entry ahead of envoy.ts, so that its first handler is the
    // pane's first; in the manifest's order envoy.ts's handlers come first, and the runner awaits
    // them before it reaches this entry at all. Red when the report's handler reads
    // `ctx.hasPendingMessages()` itself, after the stall watch's and the model fallback's
    // handlers: it then takes this end for a turn closed with no pass, settles the phase worker at
    // no turn's end, warns that the reminder it earned is not sent, and reports.
    test("an end whose held message the host takes once the entry's first agent_end handler yields sends no activity report", async () => {
      const worker = await bootStalling({ order: "legion.ts" });
      await worker.starts();
      await worker.arrives(assignment);

      const { warnings } = await loggedWarnings(async () => {
        let held = true;
        const ending = hook(worker.handlers, "agent_end")(endedOn("Reading the steer."), {
          ...worker.context,
          hasPendingMessages: () => held,
        });
        held = false;
        await ending;
      });
      expect(warnings).toEqual([]);
      expect(activityReports(worker)).toEqual([]);
    });

    // A phase worker's turn closed with no pass settles its reminder at its `agent_end`, so the
    // report carries the wake that settle armed, as the pass's report would: here the quiet wait
    // a WAITING reply buys. Red when `agent_end` settles nothing, or reports before it settles.
    test("a phase worker's turn the host closes with no session_stop pass settles at its agent_end, and its report carries the wake that settle armed", async () => {
      const worker = await bootStalling({});
      await worker.starts();
      await worker.arrives(assignment);

      const settledAt = Date.UTC(2026, 10, 28, 9, 30);
      setSystemTime(new Date(settledAt));
      try {
        await worker.ends(endedOn("Pushed.\nWAITING: CI on the pull request"));
      } finally {
        setSystemTime();
      }

      // The boot's resume reminder, made stale by the turn, and the wait the WAITING reply bought.
      expect(worker.timers.map((timer) => timer.delayMs)).toEqual([
        DEFAULT_STALL_LIMITS.resumeMs,
        DEFAULT_STALL_LIMITS.waitingMs,
      ]);
      expect(activityReports(worker)).toEqual([
        reportOf(worker, new Date(settledAt + DEFAULT_STALL_LIMITS.waitingMs).toISOString()),
      ]);
    });

    // A run that added no reply of its own ends on the context's last, an earlier run's
    // (`createRunEnds` in src/turn-end.ts): the cost cap stops a run before its model call, and
    // the host closes it with no pass where, as that pass is due, an abort is in progress, the
    // session is disposed or the prompt generation moved. Its settle reads no reply, as its
    // turn-outcome report does, so the earlier run's WAITING line buys this run no quiet wait: the
    // run's first reminder is due, and not sent. Red when the settle reads the end's last
    // assistant message: the record then quotes the earlier reply as this run's, the wait it
    // bought is armed again, and no warning is written.
    test("a phase worker's turn closed with no session_stop pass that added no reply of its own is settled on no reply, not on an earlier run's", async () => {
      const worker = await bootStalling({});
      await worker.starts();
      await worker.arrives(assignment);
      // The earlier run: its pass settles on its WAITING reply, and its end carries that reply.
      const said = "Pushed.\nWAITING: CI on the pull request";
      const reply = saying(said);
      expect(await worker.settles(said)).toBeUndefined();
      await worker.ends({ messages: [reply] });
      expect(recorded(worker).at(-1)).toEqual({
        state: "waiting",
        count: 0,
        reported: false,
        lastMessage: said,
      });

      // The run an Envoy message starts, which adds no reply, ends on the earlier one.
      await worker.starts();
      await worker.arrives(envoyEvent);
      const { warnings } = await loggedWarnings(async () => {
        await worker.ends({ messages: [reply, envoyEvent.message] });
      });

      // The record quotes nothing: this run said nothing, and the earlier run's words are not its.
      expect(recorded(worker).at(-1)).toEqual({ state: "active", count: 0, reported: false });
      // The boot's resume reminder and the wait the earlier reply bought; none for this run.
      expect(worker.timers.map((timer) => timer.delayMs)).toEqual([
        DEFAULT_STALL_LIMITS.resumeMs,
        DEFAULT_STALL_LIMITS.waitingMs,
      ]);
      expect(warnings).toEqual([
        { message: expect.stringContaining("no session_stop pass"), context: { issue: "REPO-43" } },
      ]);
      expect(activityReports(worker).at(-1)).toEqual(reportOf(worker, null));
    });

    // The one step of the pass a phase worker's `agent_end` cannot take: the run's first
    // reminder, which `session_stop` hands the host as the run's continuation. The entry starts no
    // turn of its own in its place, since the host closed this turn rather than go on with the
    // run, so the reminder is not sent and a warning says so; no timer is armed for it, and the
    // report says no reminder is due, which leaves the worker's quiet to the daemon's silence
    // repair. Red when the entry steers the reminder in, or drops it without a word.
    test("the reminder that would continue a phase worker's turn closed with no session_stop pass is not sent, and its report names no wake", async () => {
      const worker = await bootStalling({});
      await worker.starts();
      await worker.arrives(assignment);

      const { warnings } = await loggedWarnings(async () => {
        await worker.ends(endedOn("Pushed."));
      });

      expect(steered(worker)).toEqual([]);
      expect(worker.timers.map((timer) => timer.delayMs)).toEqual([DEFAULT_STALL_LIMITS.resumeMs]);
      expect(warnings).toEqual([
        { message: expect.stringContaining("no session_stop pass"), context: { issue: "REPO-43" } },
      ]);
      expect(activityReports(worker)).toEqual([reportOf(worker, null)]);
    });

    // The reminder that such an end does not send leaves no mark on the next run: the worker
    // never saw it, so it is not counted, and the host was given no continuation, so the next
    // run's first settle is still answered by that run's own continuation. Red when the settle at
    // an end with no pass counts the reminder and marks the run as continued, as the pass's settle
    // does once it hands the reminder to the host: the record then holds a count the worker never
    // saw, and the next run's first settle arms a timer in place of its continuation.
    test("the reminder a phase worker's turn closed with no session_stop pass did not send is not counted, and the next run's first settle is answered by its continuation", async () => {
      const worker = await bootStalling({});
      await worker.starts();
      await worker.arrives(assignment);

      const { warnings } = await loggedWarnings(async () => {
        await worker.ends(endedOn("Pushed."));
      });
      // The reminder was due, and was not sent.
      expect(warnings).toEqual([
        { message: expect.stringContaining("no session_stop pass"), context: { issue: "REPO-43" } },
      ]);
      // The settle records what the worker said, and no record counts the reminder.
      expect(recorded(worker)).toEqual([
        { state: "active", count: 0, reported: false, lastMessage: "Pushed." },
      ]);

      // A new run, started by a message from outside the session.
      await worker.starts();
      await worker.arrives(envoyEvent);
      const said = "Read the CI notice.";
      expect(await worker.settles(said)).toEqual(followUp("handoff_complete"));

      // The continuation is that run's first reminder, so no timer is armed for it: the one timer
      // is still the boot's resume reminder. Its count is the first the record holds.
      expect(worker.timers.map((timer) => timer.delayMs)).toEqual([DEFAULT_STALL_LIMITS.resumeMs]);
      expect(recorded(worker).at(-1)).toEqual({
        state: "active",
        count: 1,
        reported: false,
        lastMessage: said,
      });
    });

    test("the first settle after the assignment is answered by the run's own continuation: name the work the daemon gave, run the legion tool's handoff_complete, or reply WAITING", async () => {
      const worker = await bootStalling({});
      await worker.arrives(assignment);

      const result = await worker.settles("I pushed the change and CI is green.");

      expect(result).toEqual(followUp(`Your turn ended with ${STALL_WORK} still owed`));
      expect(result).toEqual(followUp("handoff_complete"));
      expect(result).toEqual(followUp("WAITING"));
      expect(result).toEqual(followUp("repeats at the end of every turn"));
      expect(result).not.toEqual(followUp("written as text"));
      // The run's first reminder is the continuation itself: nothing is steered into the session
      // and no timer is armed for it. The one timer is the boot's resume reminder, which every
      // boot arms — a process holds nothing that says whether it owes work — and which the
      // assignment's turn made stale.
      expect(steered(worker)).toEqual([]);
      expect(worker.timers.map((timer) => timer.delayMs)).toEqual([DEFAULT_STALL_LIMITS.resumeMs]);
      // The settle records what the worker said, so a relaunch's architect notice can still
      // quote it, and the continuation then records its count.
      const said = "I pushed the change and CI is green.";
      expect(recorded(worker)).toEqual([
        { state: "active", count: 0, reported: false, lastMessage: said },
        { state: "active", count: 1, reported: false, lastMessage: said },
      ]);
    });

    test("a dropped phase reminder continuation reports one wake and one turn outcome", async () => {
      const worker = await bootStalling({});
      await worker.arrives(assignment);
      await worker.starts();
      const text = "I pushed the change.";
      const messages = [settlingOn(text).last_assistant_message];
      const settledAt = Date.UTC(2026, 10, 30, 12);
      setSystemTime(new Date(settledAt));
      try {
        expect(await worker.settles(text)).toEqual(followUp(STALL_REMINDER));
        expect(activityReports(worker)).toHaveLength(1);
        expect(activityReports(worker).at(-1)).toMatchObject({
          activity: { phase: { nextReminderAt: null } },
        });

        await worker.ends({ messages, willContinue: true });
        expect(activityReports(worker)).toHaveLength(1);

        await worker.ends({ messages });
      } finally {
        setSystemTime();
      }

      expect(activityReports(worker)).toHaveLength(2);
      expect(activityReports(worker).at(-1)).toMatchObject({
        activity: {
          phase: {
            nextReminderAt: new Date(settledAt + DEFAULT_STALL_LIMITS.reminderMs).toISOString(),
          },
        },
      });
      expect(turnOutcomes(worker)).toHaveLength(1);
      // The reminder reached no turn, so it is not counted: the pass's mark stands through the
      // end the host went on from, so the terminal end is no turn closed with no pass, whose settle
      // would keep the count (`settleClosed`).
      expect(recorded(worker).at(-1)).toMatchObject({ state: "active", count: 0 });
    });

    // On a route that refuses continuations (`successful-yield` here; `STOP_CONTINUATION` at
    // `agent-session.ts`), the host runs the stop pass and takes no continuation
    // (`#emitSessionStopEvent`). It publishes the run's end once, with no `willContinue`.
    test("a phase reminder continuation the host refuses arms one timer and reports its wake", async () => {
      const worker = await bootStalling({});
      await worker.arrives(assignment);
      await worker.starts();
      const text = "I called yield.";
      const messages = [settlingOn(text).last_assistant_message];
      const settledAt = Date.UTC(2026, 11, 1, 2);
      setSystemTime(new Date(settledAt));
      try {
        expect(await worker.settles(text)).toEqual(followUp(STALL_REMINDER));
        expect(activityReports(worker)).toHaveLength(1);
        expect(activityReports(worker).at(-1)).toMatchObject({
          activity: { phase: { nextReminderAt: null } },
        });

        await worker.ends({ messages });
      } finally {
        setSystemTime();
      }

      expect(activityReports(worker)).toHaveLength(2);
      expect(activityReports(worker).at(-1)).toMatchObject({
        activity: {
          phase: {
            nextReminderAt: new Date(settledAt + DEFAULT_STALL_LIMITS.reminderMs).toISOString(),
          },
        },
      });
      expect(turnOutcomes(worker)).toHaveLength(1);
      expect(recorded(worker).at(-1)).toMatchObject({ state: "active", count: 0 });
      expect(worker.timers.map((timer) => timer.delayMs)).toEqual([
        DEFAULT_STALL_LIMITS.resumeMs,
        DEFAULT_STALL_LIMITS.reminderMs,
      ]);
    });

    // The host starts a run before that run's messages (`agent_start`,
    // `packages/agent/src/agent-loop.ts:720-722, 787-798`). The start clears the end it saved for
    // the run it continues (`AgentSession`, `agent-session.ts:6992-6998`), so the hidden
    // run's end is its own and its pass reports it. Red when the hidden run's terminal end is taken
    // for a dropped continuation, or for a turn closed with no pass: that end then sends a third
    // report.
    test("a phase reminder continuation that starts its turn reports no extra wake", async () => {
      const worker = await bootStalling({});
      await worker.arrives(assignment);
      await worker.starts();
      const text = "I pushed the change.";
      const messages = [settlingOn(text).last_assistant_message];
      expect(await worker.settles(text)).toEqual(followUp(STALL_REMINDER));

      await worker.ends({ messages, willContinue: true });
      await worker.starts();
      await worker.arrives({
        message: {
          role: "custom",
          customType: "session-stop-continuation",
          content: STALL_REMINDER,
          display: false,
          attribution: "agent",
        },
      });
      const hiddenReply = "WAITING: CI on the pull request";
      const settledAt = Date.UTC(2026, 11, 1, 6);
      setSystemTime(new Date(settledAt));
      try {
        expect(await worker.settles(hiddenReply)).toBeUndefined();
        await worker.ends({ messages: [settlingOn(hiddenReply).last_assistant_message] });
      } finally {
        setSystemTime();
      }

      expect(activityReports(worker)).toHaveLength(2);
      expect(activityReports(worker).at(-1)).toMatchObject({
        activity: {
          phase: {
            nextReminderAt: new Date(settledAt + DEFAULT_STALL_LIMITS.waitingMs).toISOString(),
          },
        },
      });
      expect(worker.timers.map((timer) => timer.delayMs)).toEqual([
        DEFAULT_STALL_LIMITS.resumeMs,
        DEFAULT_STALL_LIMITS.waitingMs,
      ]);
    });

    // dispatch://INFRA-264: every turn of that implementer was refused by its provider, and every
    // reminder it earned bought another refused turn. The worker read nothing and said nothing, so
    // the turn earns no continuation and the record stands as the last real turn left it. One
    // timer is armed all the same: the task the refused turn carried ended with it, and nothing
    // else would wake this worker, so without it a single transient refusal would leave the issue
    // idle. What ends the reminders is the daemon failing the claim, after which it answers the
    // timer's owed check that nothing is owed, so the reminder is dropped: it fails the claim at
    // once for a refusal whose status cannot clear, of the task's prompt or of a reminder's own
    // turn, which no prompt ran and which the daemon judges from its turn-outcome report
    // (dispatch://INFRA-4508). A refusal that can clear fails nothing, so the reminders keep their
    // pace. At six such turns in a row the daemon sends the `provider-errors` notice once
    // (`providerErrorRunReached` in the daemon's `workflow.go` says to whom).
    test("a turn the provider refused earns no continuation and no record, and is woken by one timer", async () => {
      const worker = await bootStalling({});
      await worker.arrives(assignment);
      expect(await worker.settles("Pushed.")).toEqual(followUp("handoff_complete"));
      const before = recorded(worker);

      expect(await worker.refuses("Overloaded: the model is busy")).toBeUndefined();

      // Nothing is steered as the refused turn ends: the host would turn a continuation into
      // another turn at once and the provider would refuse that one the same way.
      expect(steered(worker)).toEqual([]);
      expect(recorded(worker)).toEqual(before);
      // The first timer is the boot's resume reminder, which every boot arms and the assignment's
      // turn made stale; the refused turn's own is the one after it.
      expect(worker.timers.map((timer) => timer.delayMs)).toEqual([
        DEFAULT_STALL_LIMITS.resumeMs,
        DEFAULT_STALL_LIMITS.reminderMs,
      ]);

      await fires(worker);
      expect(steered(worker)).toEqual([steeredReminder(STALL_REMINDER)]);
    });

    // The daemon's own counter: every turn's end is reported, under a sequence this plugin counts
    // itself within the claim's launch generation, from which the daemon derives the claim's run of
    // refused turns. A turn the daemon's prompt ran is judged by that prompt's result; a turn no
    // prompt ran, a reminder's, is marked unprompted and carries the status the provider refused it
    // with, which is what the daemon judges it by.
    test("every turn's end reports its outcome to the daemon, in sequence", async () => {
      const worker = await bootStalling({});
      await worker.prompted("Continue the task.");
      await worker.starts();
      await worker.ends({ messages: [{ role: "assistant", stopReason: "stop" }] });
      await worker.starts();
      await worker.ends({
        messages: [
          {
            role: "assistant",
            stopReason: "error",
            errorMessage: "Overloaded: the model is busy",
            errorStatus: 529,
          },
        ],
      });

      expect(turnOutcomes(worker)).toEqual([
        {
          claimToken: worker.claimToken,
          sessionId: "ses_stall",
          secret: worker.registration.secret,
          generation: 2,
          sequence: 1,
          outcome: "clean",
        },
        {
          claimToken: worker.claimToken,
          sessionId: "ses_stall",
          secret: worker.registration.secret,
          generation: 2,
          sequence: 2,
          outcome: "refused",
          message: "Overloaded: the model is busy",
          httpStatus: 529,
          unprompted: true,
        },
      ]);
    });

    // The first run of a restored session stops before calling the model, as Oh My Pi's router
    // stops a run that no route may serve. The plugin has not seen the restored refusal before, so
    // only the stop pass says the run has no reply. The run sent no provider request, so it
    // reports refused in the plugin's own words, with none of the restored refusal's code or
    // status (`src/turn-outcome.ts`). The next run's request (`before_provider_request`) makes its
    // end, with no reply either, clean.
    test("a stop pass with no reply reports refused with no request, and clean after one, despite a restored refusal", async () => {
      const worker = await bootStalling({});
      const reply = { ...refusedBy(CYBER_POLICY_REFUSAL).last_assistant_message, errorStatus: 503 };
      const noReply = { ...settlingOn(""), last_assistant_message: undefined };
      await worker.starts();
      await hook(worker.handlers, "session_stop")(noReply, worker.context);
      await worker.ends({ messages: [reply] });
      expect(turnOutcomes(worker)).toHaveLength(1);
      expect(turnOutcomes(worker)[0]).toMatchObject({
        sequence: 1,
        outcome: "refused",
        message: "Oh My Pi ended this run with no reply and sent no provider request for it",
        unprompted: true,
      });
      expect(turnOutcomes(worker)[0]).not.toHaveProperty("httpStatus");
      expect(turnOutcomes(worker)[0]).not.toHaveProperty("code");

      await worker.starts();
      await hook(worker.handlers, "before_provider_request")({ payload: {} }, worker.context);
      await hook(worker.handlers, "session_stop")(noReply, worker.context);
      await worker.ends({ messages: [reply] });
      const outcomes = turnOutcomes(worker);
      expect(outcomes).toHaveLength(2);
      expect(outcomes[1]).toMatchObject({ sequence: 2, outcome: "clean", unprompted: true });
      expect(outcomes[1]).not.toHaveProperty("message");
    });

    // A prompt's run that settles with a message waiting — an Envoy steer the host runs next —
    // is still the run the prompt's result reports: the pinned host gives a prompt the outcome of
    // its first settled end whatever is queued (`rpc-prompt-results.ts:234-239`). So the run the
    // waiting message starts is no prompt's, and its report says so, for the daemon to judge: a
    // 400 there fails the claim. The entry reads nothing of `ctx.hasPendingMessages()` for this.
    test("a run a waiting message starts after a prompt's settled end is reported unprompted", async () => {
      const worker = await bootStalling({});
      await worker.prompted("Continue the task.");
      await worker.starts();
      await hook(worker.handlers, "agent_end")(
        { messages: [{ role: "assistant", stopReason: "stop" }] },
        { ...worker.context, hasPendingMessages: () => true }
      );
      await worker.starts();
      await worker.ends({
        messages: [
          {
            role: "assistant",
            stopReason: "error",
            errorMessage: "400 invalid_request_error",
            errorStatus: 400,
          },
        ],
      });

      const outcomes = turnOutcomes(worker);
      expect(outcomes[0]).toMatchObject({ sequence: 1, outcome: "clean" });
      expect(outcomes[0]).not.toHaveProperty("unprompted");
      expect(outcomes[1]).toMatchObject({
        sequence: 2,
        outcome: "refused",
        httpStatus: 400,
        unprompted: true,
      });
    });

    test("a turn that ends on a tool call written as text is told the call did not run", async () => {
      const worker = await bootStalling({});
      await worker.arrives(assignment);

      // The Stage 3 transcript's last message (1ee62d31, the round-2 implementer): the model's
      // final completion came back as text, not a tool call.
      const result = await worker.settles(
        'court\n<invoke name="legion">\n<parameter name="op">handoff_complete</parameter>\n<parameter name="summary">Round 2 done.</parameter>\n</invoke>'
      );

      expect(result).toEqual(followUp("written as text"));
      expect(result).toEqual(followUp("handoff_complete"));
    });

    // The worker has already had the continuation and done nothing about it, so this run must
    // settle — the daemon sees the turn end, delivers a queued task, lands a held suspension —
    // and the reminder comes from the host's own timer instead.
    test("the settle after the continuation arms a timer, and firing it steers one reminder that starts a turn", async () => {
      const worker = await bootStalling({});
      await worker.arrives(assignment);
      expect(await worker.settles("Pushed.")).toEqual(followUp("handoff_complete"));

      expect(await worker.settles("Still pushing.")).toBeUndefined();

      expect(worker.timers.map((timer) => timer.delayMs)).toEqual([
        DEFAULT_STALL_LIMITS.resumeMs,
        DEFAULT_STALL_LIMITS.reminderMs,
      ]);
      expect(steered(worker)).toEqual([]);
      await fires(worker);
      expect(steered(worker)).toEqual([steeredReminder(STALL_REMINDER)]);
      expect(recorded(worker).at(-1)).toEqual({
        state: "active",
        count: 2,
        reported: false,
        lastMessage: "Still pushing.",
      });
    });

    // The continuation's own turn is one the worker was told to call a tool in, so it very often
    // does: the count is back at zero and only the run's own flag says the continuation has
    // already gone out. Without it the run would never settle — reminder, model turn, reminder,
    // with no delay and no turn end for the daemon to see.
    test("a tool call in the continuation's own turn earns no second continuation: one per run", async () => {
      const worker = await bootStalling({});
      await worker.arrives(assignment);
      expect(await worker.settles("Pushed.")).toEqual(followUp("handoff_complete"));

      await hook(worker.handlers, "message_end")(ranTool, worker.context);
      expect(recorded(worker).at(-1)).toEqual({
        state: "active",
        count: 0,
        reported: false,
        lastMessage: "Pushed.",
      });

      expect(await worker.settles("Read the file.")).toBeUndefined();
      expect(worker.timers.map((timer) => timer.delayMs)).toEqual([
        DEFAULT_STALL_LIMITS.resumeMs,
        DEFAULT_STALL_LIMITS.reminderMs,
      ]);
      expect(steered(worker)).toEqual([]);
    });

    test("the reminding never stops: with nothing arriving from outside, every settle earns the next reminder", async () => {
      const worker = await bootStalling({});
      await worker.arrives(assignment);

      expect(await worker.settles("Thinking about it.")).toEqual(followUp("handoff_complete"));
      for (const text of ["Still thinking about it.", "Nearly there."]) {
        expect(await worker.settles(text)).toBeUndefined();
        await fires(worker);
      }

      expect(steered(worker)).toEqual([
        steeredReminder(STALL_REMINDER),
        steeredReminder(STALL_REMINDER),
      ]);
      expect(recorded(worker)).toEqual([
        { state: "active", count: 0, reported: false, lastMessage: "Thinking about it." },
        { state: "active", count: 1, reported: false, lastMessage: "Thinking about it." },
        { state: "active", count: 1, reported: false, lastMessage: "Still thinking about it." },
        { state: "active", count: 2, reported: false, lastMessage: "Still thinking about it." },
        { state: "active", count: 2, reported: false, lastMessage: "Nearly there." },
        { state: "active", count: 3, reported: false, lastMessage: "Nearly there." },
      ]);
    });

    // The sentence a reminder leads with is the settling message's own: the call that message
    // wrote as text is the step the worker failed to take, whether the reminder comes back as
    // the continuation or from a timer. The next message, in plain words, earns the plain text.
    test("a reminder for a message holding a tool call written as text leads with that sentence", async () => {
      const worker = await bootStalling({});
      await worker.arrives(assignment);
      const textCall =
        'court\n<invoke name="legion">\n<parameter name="op">handoff_complete</parameter>\n<parameter name="summary">Round 1 reviewed.</parameter>\n</invoke>';

      expect(await worker.settles(textCall)).toEqual(followUp("written as text"));
      expect(await worker.settles(textCall)).toBeUndefined();
      await fires(worker);
      expect(await worker.settles("I think I already completed.")).toBeUndefined();
      await fires(worker);

      expect(steered(worker)).toEqual([
        steeredReminder(reminderText(textCall, STALL_WORK)),
        steeredReminder(STALL_REMINDER),
      ]);
      expect(reminderText(textCall, STALL_WORK)).toContain("written as text");
    });

    // Everything that is the worker, or the daemon, doing something puts the count back to zero:
    // the next settle is answered by the run's own continuation again, not by a timer.
    for (const [doing, event, message] of [
      // `message_end` may reach the handler before that message's own `message_start`, so the
      // tool call is driven on its own: the reset does not depend on the order of the two.
      ["a settling assistant message that ran a real tool call", "message_end", ranTool],
      ["the daemon's assignment", "message_start", assignment],
      ["an Envoy delivery", "message_start", envoyEvent],
    ] as const) {
      test(`the count starts again at zero after ${doing}`, async () => {
        const worker = await bootStalling({});
        await worker.arrives(assignment);
        expect(await worker.settles("Pushed.")).toEqual(followUp("handoff_complete"));
        expect(await worker.settles("Still pushing.")).toBeUndefined();

        await hook(worker.handlers, event)(message, worker.context);

        expect(recorded(worker).at(-1)).toEqual({
          state: "active",
          count: 0,
          reported: false,
          lastMessage: "Still pushing.",
        });
        expect(await worker.settles("Back at it.")).toEqual(followUp("handoff_complete"));
      });
    }

    test("a WAITING reply buys the quiet wait, and the reminder comes again when it is over", async () => {
      const worker = await bootStalling({});
      await worker.arrives(assignment);

      expect(await worker.settles("Pushed.\nWAITING: CI on the pull request")).toBeUndefined();

      // The wait armed is the WAITING one, not the reminder's, and nothing is steered until it
      // is over.
      expect(worker.timers.map((timer) => timer.delayMs)).toEqual([
        DEFAULT_STALL_LIMITS.resumeMs,
        DEFAULT_STALL_LIMITS.waitingMs,
      ]);
      expect(steered(worker)).toEqual([]);
      const waiting = "Pushed.\nWAITING: CI on the pull request";
      expect(recorded(worker).at(-1)).toEqual({
        state: "waiting",
        count: 0,
        reported: false,
        lastMessage: waiting,
      });

      await fires(worker);

      expect(steered(worker)).toEqual([steeredReminder(STALL_REMINDER)]);
      // What the worker is told once its wait is over: the reminding repeats, rather than this
      // being the last it hears until something arrives.
      expect(STALL_REMINDER).toContain("This reminder repeats at the end of every turn");
      expect(STALL_REMINDER).not.toContain("until a new event arrives");
      // The wait is over, so the rhythm is active again and the reminder is counted.
      expect(recorded(worker).at(-1)).toEqual({
        state: "active",
        count: 1,
        reported: false,
        lastMessage: waiting,
      });
    });

    test("a resumed worker the daemon says owes work is reminded by a timer, carrying the count it restored", async () => {
      // The daemon relaunched the worker with --resume: a fresh process whose only memory is the
      // branch, which holds two reminders nothing was done about, in an earlier release's `open`.
      const resumed = await bootStalling({
        branch: branchAt({ state: "open", count: 2, reported: false }),
      });

      expect(resumed.timers.map((timer) => timer.delayMs)).toEqual([DEFAULT_STALL_LIMITS.resumeMs]);
      await fires(resumed);

      expect(steered(resumed)).toEqual([steeredReminder(STALL_REMINDER)]);
      expect(recorded(resumed)).toEqual([{ state: "active", count: 3, reported: false }]);
    });

    // What the worker said before the relaunch rides the record with the count, so the architect
    // notice a resume reminder earns can still quote it: the process that heard it is gone.
    test("a resumed worker's record carries what it last said before the relaunch", async () => {
      const resumed = await bootStalling({
        branch: branchAt({
          state: "active",
          count: 2,
          reported: false,
          lastMessage: "Still pushing the change.",
        }),
      });

      await fires(resumed);

      expect(recorded(resumed)).toEqual([
        { state: "active", count: 3, reported: false, lastMessage: "Still pushing the change." },
      ]);
    });

    test("a resume whose turn started before its timer fired is reminded by nothing", async () => {
      const resumed = await bootStalling({
        branch: branchAt({ state: "active", count: 2, reported: false }),
      });

      // Whatever started the turn — the daemon re-sending the task it interrupted, the worker's
      // own first reply — every timer armed before it is stale.
      await resumed.arrives({
        message: { role: "assistant", content: [{ type: "text", text: "Picking it up." }] },
      });
      await fires(resumed);

      expect(steered(resumed)).toEqual([]);
      expect(recorded(resumed)).toEqual([]);
    });

    // `quiet` and `text-call` are what an earlier build recorded for a phase nothing had been
    // reminded about, so a session resumed on either stands at the rhythm's start.
    for (const deployed of ["quiet", "text-call"]) {
      test(`a resume on the ${deployed} state an earlier build wrote stands active with nothing counted`, async () => {
        const branch = branchAt({ state: deployed });
        expect(restorePhaseStallEntry(branch)).toEqual({
          state: "active",
          count: 0,
          reported: false,
        });

        const resumed = await bootStalling({ branch });

        expect(resumed.timers.map((timer) => timer.delayMs)).toEqual([
          DEFAULT_STALL_LIMITS.resumeMs,
        ]);
        // The count came back at zero, so the next settle is answered by the run's continuation.
        expect(await resumed.settles("Picking it up again.")).toEqual(followUp("handoff_complete"));
      });
    }

    test("a daemon that answers the claim owes nothing silences the reminder", async () => {
      // The shape of a worker that completed its phase from the shell instead of the tool: the
      // daemon has moved REPO-43 on, and its record says this implementer owes nothing.
      const worker = await bootStalling({ owed: owesNothing });
      await worker.arrives(assignment);

      expect(await worker.settles("I think I already completed.")).toBeUndefined();
      expect(steered(worker)).toEqual([]);
      expect(worker.timers.map((timer) => timer.delayMs)).toEqual([DEFAULT_STALL_LIMITS.resumeMs]);
      // Nothing was put in front of the worker, so nothing is counted.
      expect(recorded(worker).at(-1)).toEqual({
        state: "active",
        count: 0,
        reported: false,
        lastMessage: "I think I already completed.",
      });
      // The claim asked about itself, authenticated by its own secret.
      expect(
        daemonRequests(worker.requests).filter((r) => r.path === "/legion/v1/claims/owed")
      ).toEqual([
        {
          path: "/legion/v1/claims/owed",
          body: {
            claimToken: worker.claimToken,
            sessionId: "ses_stall",
            secret: worker.registration.secret,
          },
        },
      ]);
    });

    test("a daemon that does not answer what the claim owes sends no reminder, and the timer whose read fails reports no wake", async () => {
      // A read that fails reminds no one (`UNREAD_CHECK`, @legion/pi-shared/phase-reminder): a
      // stalled worker is sent its task again by the daemon's own silence sweep.
      const worker = await bootStalling({
        owed: () => Response.json({ error: "the daemon is restarting" }, { status: 503 }),
      });
      await worker.arrives(assignment);

      expect(await worker.settles("Pushed.")).toBeUndefined();
      expect(recorded(worker).at(-1)).toEqual({
        state: "active",
        count: 0,
        reported: false,
        lastMessage: "Pushed.",
      });

      // A WAITING reply arms a timer, and the settle's report carries its wake.
      expect(await worker.settles("WAITING: CI on the pull request")).toBeUndefined();
      expect(activityReports(worker).at(-1)).toMatchObject({
        activity: { phase: { nextReminderAt: expect.any(String) } },
      });
      const reportsBefore = activityReports(worker).length;

      // The timer's read fails too: nothing is steered, nothing more is armed, and the pane reports
      // at once that no reminder is due.
      const armed = worker.timers.length;
      await fires(worker);
      const reported = Promise.withResolvers<void>();
      setImmediate(reported.resolve);
      await reported.promise;
      expect(steered(worker)).toEqual([]);
      expect(worker.timers).toHaveLength(armed);
      expect(activityReports(worker)).toHaveLength(reportsBefore + 1);
      expect(activityReports(worker).at(-1)).toMatchObject({
        activity: { phase: { nextReminderAt: null } },
      });
    });

    // The owner of an acceptance is the architect of the issue whose acceptance it is. Its session
    // arms the phase reminder after a WAITING answer, as a phase worker's does, so its report holds
    // the time of its next reminder, which the daemon reads before it tells the owner its
    // acceptance again. An architect at another place reports no such time. The control is a build
    // that reports no time for any architect: the row at accepting fails.
    for (const [phase, wake] of [
      ["accepting", expect.any(String)],
      ["retro", null],
    ] as const) {
      test(`an architect whose own issue stands in ${phase} reports ${wake === null ? "no time" : "the time of its next reminder"} after a WAITING answer`, async () => {
        const architect = await bootStalling({ role: "architect", phase });

        expect(await architect.settles("WAITING: the children of REPO-43 merge")).toBeUndefined();
        expect(steered(architect)).toEqual([]);
        expect(activityReports(architect).at(-1)).toMatchObject({
          activity: { phase: { nextReminderAt: wake } },
        });
      });
    }

    // INFRA-2746 R7: `session_stop` awaits the owed read and then the activity report, and Oh My
    // Pi ends a handler at 30 s. Each wait has its bound, so a daemon that answers neither route
    // costs the turn end the two bounds, about 6 s, and is left no open request.
    test(
      "a phase worker's session_stop finishes inside its bound when the daemon answers no route",
      async () => {
        const owed = answersNever();
        const activity = answersNever();
        const worker = await bootStalling({ owed: owed.route, activity: activity.route });
        await worker.arrives(assignment);

        const started = performance.now();
        const { value: result, warnings } = await loggedWarnings(async () =>
          worker.settles("Pushed.")
        );
        const elapsed = performance.now() - started;

        // R7's literal bound, well inside Oh My Pi's 30 s handler limit, so a raised bound fails.
        expect(elapsed).toBeLessThan(7_000);
        // The read failed, so the turn ends with no reminder.
        expect(result).toBeUndefined();
        // Each bound aborted the request it cut off, rather than only ending the wait for it.
        expect(owed.signals).toHaveLength(1);
        expect(owed.signals[0]?.aborted).toBe(true);
        expect(activity.signals).toHaveLength(1);
        expect(activity.signals[0]?.aborted).toBe(true);
        // Each failure is logged with its bound as its cause.
        expect(
          warnings
            .filter(
              (warning) =>
                warning.message ===
                "legion: the daemon did not say what this claim owes; no reminder is sent"
            )
            .map((warning) => warning.context?.cause)
        ).toEqual([`no answer within ${OWED_READ_BOUND_MS}ms`]);
        expect(
          warnings
            .filter(
              (warning) =>
                warning.message ===
                "legion: this session's activity report did not reach the daemon"
            )
            .map((warning) => warning.context?.error)
        ).toEqual([`no answer within ${ACTIVITY_REPORT_BOUND_MS}ms`]);
      },
      OWED_READ_BOUND_MS + ACTIVITY_REPORT_BOUND_MS + 10_000
    );

    // No handler waits for a report sent between turns, so the turn-end bound does not cut it
    // off: a daemon slower than 3 s still takes it. One is open at a time, so a slow daemon gets
    // one request rather than one at every 5 s reading, and the first reading after its answer
    // sends what has changed since.
    test(
      "a phase worker's report between turns is not cut off at the turn-end bound, and no second one is sent while it is open",
      async () => {
        const jobsRunning = (...types: string[]): AsyncJobSnapshot => ({
          running: types.map((type, i) => ({
            id: `job_${i}`,
            type,
            status: "running",
            label: type,
            startTime: i,
          })),
          recent: [],
          delivery: { queued: 0, delivering: false, pendingJobIds: [] },
        });
        let jobs = jobsRunning();
        // The daemon answers at once until `holding`; from then on it holds each report until the
        // case releases it, and fails it as `fetch` does if its caller aborts it.
        const signals: (AbortSignal | undefined)[] = [];
        let holding = false;
        let release: ((answer: Response) => void) | undefined;
        const activity = (init: RequestInit | undefined): Response | Promise<Response> => {
          const signal = init?.signal ?? undefined;
          signals.push(signal);
          if (!holding) return new Response(null, { status: 204 });
          const answer = Promise.withResolvers<Response>();
          signal?.addEventListener("abort", () => answer.reject(signal.reason), { once: true });
          release = answer.resolve;
          return answer.promise;
        };
        const worker = await bootStalling({ activity, asyncJobs: () => jobs });
        await worker.arrives(assignment);
        const answered = async (): Promise<void> => {
          const drained = Promise.withResolvers<void>();
          setImmediate(drained.resolve);
          await drained.promise;
        };

        const { warnings } = await loggedWarnings(async () => {
          await worker.settles("Pushed.");
          expect(activityReports(worker)).toHaveLength(1);

          holding = true;
          jobs = jobsRunning("bash");
          await ticks(worker);
          expect(activityReports(worker)).toHaveLength(2);

          // Past the turn-end bound, the report is still open, and a reading that sees a newer
          // change sends nothing beside it. The wait is real on purpose, as the bound case above
          // is: each bound is a real `setTimeout` inside `withBound`, and a bound that does not
          // fire gives nothing to await.
          await Bun.sleep(ACTIVITY_REPORT_BOUND_MS + 300);
          expect(signals).toHaveLength(2);
          expect(signals[1]?.aborted).toBe(false);
          jobs = jobsRunning("bash", "task");
          await ticks(worker);
          expect(activityReports(worker)).toHaveLength(2);

          holding = false;
          release?.(new Response(null, { status: 204 }));
          await answered();
          await ticks(worker);
          expect(activityReports(worker)).toHaveLength(3);
          expect(activityReports(worker).at(-1)).toMatchObject({
            activity: { backgroundWork: { running: true, kinds: ["async-job", "subagent"] } },
          });
        });

        expect(
          warnings.filter(
            (warning) =>
              warning.message === "legion: this session's activity report did not reach the daemon"
          )
        ).toEqual([]);
      },
      ACTIVITY_REPORT_BOUND_MS + 10_000
    );

    // A failed activity report is sent again at the next reading, so a daemon that refuses every
    // report fails one every 5 s. The pane writes the warn line of a failed report once per claim
    // per hour, counted from the line it wrote, through the gate the owed check's failed reads use
    // too; the clock is moved rather than waited on, and handed back after.
    test("a phase worker's failed activity reports write one warn line per claim per hour", async () => {
      const worker = await bootStalling({ activity: () => new Response("down", { status: 503 }) });
      await worker.arrives(assignment);
      const failedReports = async (): Promise<number> => {
        const { warnings } = await loggedWarnings(async () => worker.settles("Pushed."));
        return warnings.filter(
          (warning) =>
            warning.message === "legion: this session's activity report did not reach the daemon"
        ).length;
      };
      try {
        expect(await failedReports()).toBe(1);
        expect(await failedReports()).toBe(0);
        setSystemTime(new Date(Date.now() + 59 * 60_000));
        expect(await failedReports()).toBe(0);
        setSystemTime(new Date(Date.now() + 2 * 60_000));
        expect(await failedReports()).toBe(1);
      } finally {
        setSystemTime();
      }
    });

    // R5: the check asks the daemon what this claim owes, and never reads the whole project
    // body — the read a field changed on another issue's view used to refuse
    // (dispatch://INFRA-2694). This is the reader the plugin itself supplies.
    test("the reminder's owed check asks the owed route and never for the project", async () => {
      const worker = await bootStalling({});
      const before = worker.requests.length;
      await worker.arrives(assignment);

      expect(await worker.settles("Pushed.")).toEqual(followUp("handoff_complete"));

      const paths = worker.requests.slice(before).map((request) => request.path);
      expect(paths).toContain("/legion/v1/claims/owed");
      expect(paths).not.toContain("/legion/v1/state");
    });

    test("a request_backward_move closes nothing of its own: the daemon's answer after it decides the next settle", async () => {
      const worker = await bootStalling({});
      await worker.arrives(assignment);

      const result = await worker.legionTool.execute(
        "call-backward",
        {
          op: "request_backward_move",
          to: "implementing",
          reason: "the plan named the wrong file",
        },
        undefined,
        undefined,
        worker.context
      );

      expect(result).toEqual({ content: [{ type: "text", text: "{}" }], details: {} });
      // The daemon moved the issue, and its record says this role owes nothing now.
      worker.answersOwed(owesNothing);
      expect(await worker.settles("Asked for the move.")).toBeUndefined();
      expect(steered(worker)).toEqual([]);
      expect(worker.timers.map((timer) => timer.delayMs)).toEqual([DEFAULT_STALL_LIMITS.resumeMs]);
    });

    // INFRA-484: the update message reaches the worker as an inbound message, and
    // `ready_for_update` finishes nothing the daemon records. The turn the worker answers in must
    // still end: a continuation would do work the pod's replacement throws away, and before the
    // round's bound the daemon waits for every turn to end before it replaces the pod.
    test("a ready_for_update answer earns no continuation: the answering turn ends, and no timer is armed in the wait", async () => {
      const worker = await bootStalling({});
      await worker.arrives(assignment);

      const before = worker.requests.length;
      const result = await worker.legionTool.execute(
        "call-update",
        { op: "ready_for_update", round: "pod:9d3f0c7a-2b41-4a39-9f6b-6c1d0a7e5b22" },
        undefined,
        undefined,
        worker.context
      );

      expect(result).toEqual({ content: [{ type: "text", text: "{}" }], details: {} });
      expect(daemonRequests(worker.requests.slice(before)).map((call) => call.path)).toEqual([
        "/legion/v1/claims/ready-for-update",
      ]);
      expect(recorded(worker).at(-1)).toEqual({ state: "waiting", count: 0, reported: false });

      // The host's own `message_end` for the message that held the answer: the worker ran a real
      // tool call, which does not take the wait back.
      await hook(worker.handlers, "message_end")(ranTool, worker.context);
      const answered = "Pushed everything and answered; waiting for the new pod.";

      expect(await worker.settles(answered)).toBeUndefined();
      expect(steered(worker)).toEqual([]);
      // The wait the answer created arms no timer: the daemon's update round is its watchdog, and
      // a reminder fired here would steer a real `agent_start`, a turn of work the replacement
      // throws away, and before the round's bound a running turn holds that replacement back
      // (INFRA-484, the `awaiting-update` state of `@legion/pi-shared/phase-stall`, which a record
      // holds as the plain `waiting`). The WAITING reply's own wait keeps its timer, which the
      // case above holds.
      expect(worker.timers.map((timer) => timer.delayMs)).toEqual([DEFAULT_STALL_LIMITS.resumeMs]);
      expect(recorded(worker).at(-1)).toEqual({
        state: "waiting",
        count: 0,
        reported: false,
        lastMessage: answered,
      });

      // A second turn in the same wait — a question answered while the pod waits to be replaced —
      // arms none either, and steers nothing.
      expect(await worker.settles("Still waiting for the pod.")).toBeUndefined();
      expect(worker.timers.map((timer) => timer.delayMs)).toEqual([DEFAULT_STALL_LIMITS.resumeMs]);
      expect(steered(worker)).toEqual([]);
    });

    test("a successful handoff_complete posts the completion with a fresh grant and the commit found in the pane; once the daemon answers nothing is owed, no inbound message reminds, the daemon's update message included", async () => {
      const worker = await bootStalling({});
      await worker.arrives(assignment);

      const { result, calls } = await worker.completes();
      expect(result).toEqual({ content: [{ type: "text", text: "{}" }], details: {} });
      // The issue's phase is read from the daemon's record of this issue, the commit is found in
      // the pane's workspace with its jj, and the grant is minted in-process and travels only in
      // the request; nothing is written to the pane, and nothing of the completion is kept by the
      // reminder.
      expect(calls).toEqual([
        { path: "/legion/v1/issues/REPO-43/record", body: undefined },
        {
          path: "/legion/v1/grants",
          body: {
            sessionId: "ses_stall",
            secret: worker.registration.secret,
            tree: "REPO-42",
            issue: "REPO-43",
          },
        },
        {
          path: "/legion/v1/handoff/complete",
          body: {
            grantId: "grant-stall",
            summary: "Done.",
            verdict: "",
            commit: ROOT_COMMIT,
          },
        },
      ]);
      // The daemon took the completion, and its record says this role owes nothing now.
      worker.answersOwed(owesNothing);
      expect(await worker.settles("Reported.")).toBeUndefined();
      expect(steered(worker)).toEqual([]);
      expect(worker.timers.map((timer) => timer.delayMs)).toEqual([DEFAULT_STALL_LIMITS.resumeMs]);

      // After its phase a worker stays to answer other roles' questions over Envoy.
      await worker.arrives(envoyEvent);
      expect(await worker.settles("Answered the reviewer.")).toBeUndefined();

      // The daemon's own update message reaches the role whose phase has closed as an inbound
      // message, here a user message, which an Envoy delivery is the same input as. It moves the
      // rhythm's count and nothing else, so it reminds of nothing.
      await worker.arrives({
        message: {
          role: "user",
          content: [{ type: "text", text: "Your pod is being updated: push what you keep." }],
        },
      });
      expect(await worker.settles("Nothing of mine to push.")).toBeUndefined();
      expect(await worker.settles("Still nothing.")).toBeUndefined();
      for (const timer of worker.timers) await timer.callback();
      expect(steered(worker)).toEqual([]);

      // The next round is the daemon's: its record owes the work again, and the reminder says so.
      worker.answersOwed(owesWork);
      await worker.arrives(assignment);
      expect(await worker.settles("Round 2 pushed.")).toEqual(followUp(STALL_WORK));
    });

    // A person's Send or Aside from Dispatch's Agents page reaches the session as its own user
    // turn (extensions/envoy.ts), a user message exactly like the daemon's assignment. It is an
    // inbound message, as its Envoy card was before: it starts the count of a run of reminders,
    // or of a WAITING reply's wait, again, and says nothing of what the claim owes.
    const personsMessage = {
      message: {
        role: "user",
        attribution: "user",
        content: [{ type: "text", text: "Where is the dashboard?" }],
        timestamp: 1,
      },
    };

    test("a person's direct message to a role that owes nothing reminds of nothing; the daemon's answer, not the message, decides", async () => {
      const worker = await bootStalling({ owed: owesNothing });
      noteInjectedUserTurn("ses_stall", "Where is the dashboard?", "m-1");
      await worker.arrives(personsMessage);
      expect(await worker.settles("It is at /dash.")).toBeUndefined();

      worker.answersOwed(owesWork);
      await worker.arrives(assignment);
      expect(await worker.settles("Pushed.")).toEqual(followUp("handoff_complete"));
    });

    test("a person's direct message ends the wait a WAITING reply bought, as its card did", async () => {
      const worker = await bootStalling({});
      await worker.arrives(assignment);
      expect(await worker.settles("WAITING: CI on the pull request")).toBeUndefined();

      noteInjectedUserTurn("ses_stall", "Where is the dashboard?", "m-1");
      await worker.arrives(personsMessage);
      expect(await worker.settles("It is at /dash.")).toEqual(followUp("handoff_complete"));
      // The wait's own timer was armed before that turn, so it is stale and reminds nobody.
      await fires(worker);
      expect(steered(worker)).toEqual([]);
    });

    // A person's `/skill:<name>` sent from Dispatch runs as typed input, and the host submits it as
    // its `skill-prompt` custom message, tagged with the Dispatch message, where a plain Send is a
    // user message. It is the person's message all the same: it ends the wait a WAITING reply
    // bought, as their Send does.
    test("a person's /skill: ends the wait a WAITING reply bought, as their Send does", async () => {
      const worker = await bootStalling({});
      await worker.arrives(assignment);
      expect(await worker.settles("WAITING: CI on the pull request")).toBeUndefined();

      noteTypedUserTurn("ses_stall", "m-1");
      await worker.arrives({
        message: {
          attribution: "user",
          content: "Run the review skill on src.",
          customType: "skill-prompt",
          display: true,
          role: "custom",
          tag: "m-1",
          timestamp: 3,
        },
      });
      expect(await worker.settles("Reviewed.")).toEqual(followUp("handoff_complete"));
    });

    test("a handoff_complete the daemon refuses is an error result naming its code, and the daemon still answers the work is owed", async () => {
      const worker = await bootStalling({
        complete: () =>
          Response.json(
            {
              error: `the implementer named handoff record 11111111-1111-4111-8111-111111111111 for its previous phase of REPO-43; write this phase's handoff with \`dispatch handoff-write --issue REPO-43 --phase implement --body-file <file>\` before completing`,
              code: "HANDOFF_NOT_NEW",
            },
            { status: 409 }
          ),
      });
      await worker.arrives(assignment);

      const { result, calls } = await worker.completes();
      expect(result).toMatchObject({
        content: [
          {
            type: "text",
            text: expect.stringContaining(
              "POST /legion/v1/handoff/complete failed with 409 HANDOFF_NOT_NEW: the implementer named handoff record 11111111-1111-4111-8111-111111111111"
            ),
          },
        ],
        isError: true,
      });
      expect(calls.map((call) => call.path)).toEqual([
        "/legion/v1/issues/REPO-43/record",
        "/legion/v1/grants",
        "/legion/v1/handoff/complete",
      ]);
      expect(await worker.settles("Reported.")).toEqual(followUp("handoff_complete"));
    });

    test("the Envoy extension's own notice (its session-id-changed notice) counts for nothing", async () => {
      const worker = await bootStalling({});
      await worker.arrives(assignment);
      expect(await worker.settles("Done, I think.")).toEqual(followUp("handoff_complete"));

      // A branch re-mints the worker's session id, and the Envoy extension steers its notice into
      // the session: the session's own doing, not an event from outside, so the count stands and
      // the next settle is answered by a timer rather than a second continuation.
      await worker.arrives({
        message: {
          ...envoyEvent.message,
          content: "envoy:\n  notice: session id changed",
          details: LOCAL_ENVOY_NOTICE,
        },
      });
      expect(await worker.settles("Noted the new session id.")).toBeUndefined();
      expect(recorded(worker).at(-1)).toEqual({
        state: "active",
        count: 1,
        reported: false,
        lastMessage: "Noted the new session id.",
      });

      await worker.arrives(envoyEvent);
      expect(await worker.settles("Read the answer.")).toEqual(followUp("handoff_complete"));
    });

    test("the legion tool has no handoff_message: a call reaches no daemon route, and a message for another role goes through envoy_publish", async () => {
      // Nothing reads a handoff message: no operation or prompt reads `.legion/messages/`, while a
      // role's live questions go through envoy_publish and a later phase reads the handoff records.
      const worker = await bootStalling({});
      const requestsBefore = worker.requests.length;
      const result = await worker.legionTool.execute(
        "call-message",
        { op: "handoff_message", sender: "implement", recipient: "test", body: "look at the diff" },
        undefined,
        undefined,
        worker.context
      );
      expect(result.isError).toBe(true);
      expect(daemonRequests(worker.requests.slice(requestsBefore))).toEqual([]);
      expect(worker.legionTool.description).toContain("envoy_publish");
      expect(worker.legionTool.description).not.toContain("handoff_message");
    });

    test("a phase worker is refused the architect operations", async () => {
      const worker = await bootStalling({});
      await expect(
        worker.legionTool.execute(
          "call-release",
          { op: "release_children", issues: ["REPO-44"] },
          undefined,
          undefined,
          worker.context
        )
      ).resolves.toMatchObject({
        isError: true,
        content: [
          { type: "text", text: "release_children is not available to a phase-worker session" },
        ],
      });
    });

    // A process the daemon has just started holds nothing that says whether its role owes work,
    // so its first settle — before any task, after an Envoy delivery, or from its resume timer —
    // is reminded exactly as the daemon answers, and of nothing while the daemon answers that the
    // claim owes nothing (dispatch://INFRA-2746).
    test("a process made afresh reports nothing while the daemon answers that the claim owes nothing", async () => {
      const worker = await bootStalling({ owed: owesNothing });

      await fires(worker);
      expect(await worker.settles("Booted.")).toBeUndefined();
      await worker.arrives(envoyEvent);
      expect(await worker.settles("Read the notice.")).toBeUndefined();
      expect(steered(worker)).toEqual([]);
      expect(worker.timers.map((timer) => timer.delayMs)).toEqual([DEFAULT_STALL_LIMITS.resumeMs]);

      // The same fresh process, with the daemon answering that the work is owed, is reminded at
      // once: what decides is the daemon's answer, which a restart does not change.
      const owing = await bootStalling({});
      await fires(owing);
      expect(steered(owing)).toEqual([steeredReminder(STALL_REMINDER)]);
    });

    test("a settle the host aborted sends nothing and leaves the stall unanswered", async () => {
      const worker = await bootStalling({});
      await worker.arrives(assignment);
      const aborted = new AbortController();
      aborted.abort();

      expect(await worker.settles("Interrupted.", aborted.signal)).toBeUndefined();
      expect(worker.timers.map((timer) => timer.delayMs)).toEqual([DEFAULT_STALL_LIMITS.resumeMs]);
      expect(await worker.settles("Done.")).toEqual(followUp("handoff_complete"));
    });

    test("a resumed worker restores its reminder's rhythm from the transcript entries it wrote, and the daemon says what it owes", async () => {
      const waiting = await bootStalling({});
      await waiting.arrives(assignment);
      await waiting.settles("WAITING: CI");
      // The daemon relaunches the worker with --resume: a fresh process whose only memory is the
      // session's branch. The next turn starts from an Envoy notice, not a new assignment.
      const resumedOpen = await bootStalling({ branch: waiting.entries });
      await resumedOpen.arrives(envoyEvent);
      expect(await resumedOpen.settles("CI passed.")).toEqual(followUp("handoff_complete"));

      // A worker that completed, relaunched: its record holds the rhythm alone, and the daemon's
      // answer that nothing is owed is what keeps it quiet.
      const completed = await bootStalling({});
      await completed.arrives(assignment);
      await completed.completes();
      const resumedClosed = await bootStalling({ branch: completed.entries, owed: owesNothing });
      await resumedClosed.arrives(envoyEvent);
      expect(await resumedClosed.settles("Answered the question.")).toBeUndefined();

      // A worker relaunched after a reminder carries its count: the next settle arms a timer
      // rather than asking for a second continuation.
      const afterReminder = await bootStalling({});
      await afterReminder.arrives(assignment);
      await afterReminder.settles("Pushed.");
      const resumedCounting = await bootStalling({ branch: afterReminder.entries });
      expect(await resumedCounting.settles("Still pushing.")).toBeUndefined();
      expect(resumedCounting.timers.map((timer) => timer.delayMs)).toEqual([
        DEFAULT_STALL_LIMITS.resumeMs,
        DEFAULT_STALL_LIMITS.reminderMs,
      ]);

      await fires(resumedCounting);
      expect(steered(resumedCounting)).toEqual([steeredReminder(STALL_REMINDER)]);
    });

    test("a sub-architect is never reminded", async () => {
      const subArchitect = await bootStalling({ role: "architect", issue: "REPO-43" });
      await subArchitect.arrives(assignment);

      expect(await subArchitect.settles("Waves released.")).toBeUndefined();
      expect(steered(subArchitect)).toEqual([]);
      expect(subArchitect.timers).toEqual([]);
    });

    test("a root architect is never reminded", async () => {
      const pane = await bootPane({ role: "architect", issue: "REPO-42", sessionId: "ses_stall" });
      const root = session(pane.handlers, pane.context);
      await root.arrives(assignment);

      expect(await root.settles("Spec posted.")).toBeUndefined();
      expect(steered(pane)).toEqual([]);
      expect(pane.timers).toEqual([]);
      const legionTool = pane.tools.find((tool) => tool.name === "legion");
      await expect(
        legionTool?.execute(
          "call-root-complete",
          { op: "handoff_complete", summary: "Done." },
          undefined,
          undefined,
          pane.context
        )
      ).resolves.toMatchObject({
        isError: true,
        content: [
          {
            type: "text",
            text: "handoff_complete is not available to a root architect session, which runs no phase",
          },
        ],
      });
    });

    test("the controller is never reminded", async () => {
      const controller = await launchedController({ sessionId: "ses_controller_nudge" });
      const context = controller.context("ses_controller_nudge");
      await hook(controller.handlers, "session_start")({}, context);
      const pane = session(controller.handlers, context);
      await pane.arrives(assignment);

      expect(await pane.settles("Admitted REPO-43.")).toBeUndefined();
      expect(steered(controller)).toEqual([]);
    });

    /** Answers every request as the Envoy listener does, so a session with no daemon never
     * reaches a real listener; the requests show nothing Legion-specific was called. */
    const listenerOnly = (sessionId: string): { readonly path: string }[] => {
      const requests: { readonly path: string }[] = [];
      process.env.ENVOY_URL = "http://envoy.test";
      globalThis.fetch = (async (input, init) => {
        const url = new URL(input.toString());
        requests.push({ path: url.pathname });
        const body = init?.body == null ? undefined : JSON.parse(init.body.toString());
        return Response.json({
          session_id: sessionId,
          machine_id: "machine",
          dir: "/tmp/legion-workspace",
          topics: [],
          ...deliveryFor(url.pathname, body, sessionId),
        });
      }) as typeof fetch;
      return requests;
    };

    test("a session with no Legion environment is never reminded", async () => {
      const requests = listenerOnly("ses_plain");
      const fixture = await createPi();
      legionExtension(fixture.pi);
      const context = sessionContext("ses_plain");
      await hook(fixture.handlers, "session_start")({}, context);
      const plain = session(fixture.handlers, context);
      await plain.arrives(assignment);

      expect(await plain.settles("Here is the answer.")).toBeUndefined();
      expect(steered(fixture)).toEqual([]);
      expect(fixture.entries.filter((entry) => entry.customType.startsWith("legion"))).toEqual([]);
      expect(requests.filter((request) => request.path.startsWith("/legion/"))).toEqual([]);
    });

    test("a task subagent of a phase worker is never reminded", async () => {
      const { childFile } = await createSubagentTranscriptPaths();
      const pane = await claimPane({
        role: "implementer",
        sessionId: "ses_subagent",
        sessionFile: childFile,
      });
      await pane.start();
      const subagent = session(pane.handlers, pane.context);
      await subagent.arrives(assignment);

      expect(await subagent.settles("Found the file.")).toBeUndefined();
      expect(steered(pane)).toEqual([]);
      expect(pane.timers).toEqual([]);
      expect(daemonRequests(pane.requests)).toEqual([]);
    });
  });

  test("register_gate names the lookup and the reference when Dispatch cannot be reached", async () => {
    const pane = await bootPane({ role: "architect", issue: "REPO-42", sessionId: "ses_gate" });
    // The lookup reads the pane's Dispatch configuration when it runs, and fails to connect.
    process.env.DISPATCH_URL = "http://dispatch.unreachable.test";
    process.env.DISPATCH_TOKEN = fixtureSecret("dsp");
    const paneFetch = globalThis.fetch;
    globalThis.fetch = (async (input, init) => {
      if (new URL(input.toString()).host === "dispatch.unreachable.test") {
        throw new TypeError("Unable to connect. Is the computer able to access the url?");
      }
      return paneFetch(input, init);
    }) as typeof fetch;
    const legion = pane.tools.find((tool) => tool.name === "legion");
    if (legion === undefined) throw new Error("the legion tool was not registered");

    await expect(
      legion.execute(
        "register-gate",
        { op: "register_gate", issue: "REPO-42", artifactId: "spec", version: 2 },
        undefined,
        undefined,
        pane.context
      )
    ).resolves.toMatchObject({
      isError: true,
      content: [
        {
          type: "text",
          // The Dispatch client names a request that reached no server by the failure's class.
          text: 'register_gate could not look up document "spec" on REPO-42 in Dispatch: Dispatch at http://dispatch.unreachable.test is unreachable: TypeError (message withheld). If the Dispatch URL changed, restart this agent process so it picks up the new configuration.',
        },
      ],
    });
    expect(pane.requests.some((request) => request.path === "/legion/v1/gates/register")).toBe(
      false
    );
  });

  test("register_gate's document lookup names pi-legion and its release to Dispatch", async () => {
    const pane = await bootPane({ role: "architect", issue: "REPO-42", sessionId: "ses_gate_ua" });
    process.env.DISPATCH_URL = "http://dispatch.named.test";
    process.env.DISPATCH_TOKEN = fixtureSecret("dsp");
    const sent: { readonly path: string; readonly userAgent: string | null }[] = [];
    const paneFetch = globalThis.fetch;
    globalThis.fetch = (async (input, init) => {
      const url = new URL(input.toString());
      if (url.host === "dispatch.named.test") {
        sent.push({ path: url.pathname, userAgent: new Headers(init?.headers).get("user-agent") });
        throw new TypeError("Unable to connect. Is the computer able to access the url?");
      }
      return paneFetch(input, init);
    }) as typeof fetch;
    const legion = pane.tools.find((tool) => tool.name === "legion");
    if (legion === undefined) throw new Error("the legion tool was not registered");

    await legion.execute(
      "register-gate",
      { op: "register_gate", issue: "REPO-42", artifactId: "spec", version: 2 },
      undefined,
      undefined,
      pane.context
    );

    expect(sent.length).toBeGreaterThan(0);
    for (const request of sent) {
      expect(request.path).toStartWith("/api/v1/");
      expect(request.userAgent).toBe(`pi-legion/${pkg.version}`);
    }
  });

  // The two entries share one process and read one envoy.json: Oh My Pi's rule picks a named
  // profile's file over the one an outer session handed down, the Envoy entry hands its choice on
  // as ENVOY_CONFIG_FILE, and this entry's lookup reads that same file.
  test("register_gate looks the document up in the Dispatch of the envoy.json the Envoy entry chose", async () => {
    const profile = await mkdtemp(path.join(os.tmpdir(), "legion-profile-"));
    temporaryPaths.push(profile);
    const fileToken = fixtureSecret("file");
    const dispatchFile = (serverUrl: string) =>
      JSON.stringify({ dispatch: { enabled: true, serverUrl, token: fileToken } });
    await writeFile(
      path.join(profile, "envoy.json"),
      dispatchFile("https://profile.dispatch.example")
    );
    const handed = path.join(profile, "handed.json");
    await writeFile(handed, dispatchFile("https://handed.dispatch.example"));
    process.env.OMP_PROFILE = "work";
    process.env.PI_CODING_AGENT_DIR = profile;
    process.env.ENVOY_CONFIG_FILE = handed;
    // A fresh load of the Envoy entry, which picks its file as its module loads: the query makes
    // the same entry a module of its own, which the type checker cannot resolve by name.
    const freshEntry = "../../pi-envoy/extensions/envoy.ts?profile";
    const { default: profileEnvoy }: { default: typeof envoyExtension } = await import(freshEntry);
    expect(process.env.ENVOY_CONFIG_FILE).toBe(path.join(profile, "envoy.json"));
    const pane = await bootPane({
      role: "architect",
      issue: "REPO-42",
      sessionId: "ses_gate_profile",
      envoyEntry: profileEnvoy,
    });
    const dispatchHosts: string[] = [];
    const paneFetch = globalThis.fetch;
    globalThis.fetch = (async (input, init) => {
      const host = new URL(input.toString()).host;
      if (host.endsWith("dispatch.example")) {
        dispatchHosts.push(host);
        throw new TypeError("Unable to connect. Is the computer able to access the url?");
      }
      return paneFetch(input, init);
    }) as typeof fetch;
    const legion = pane.tools.find((tool) => tool.name === "legion");
    if (legion === undefined) throw new Error("the legion tool was not registered");

    await legion.execute(
      "register-gate",
      { op: "register_gate", issue: "REPO-42", artifactId: "spec", version: 2 },
      undefined,
      undefined,
      pane.context
    );

    expect(dispatchHosts).toEqual(["profile.dispatch.example"]);
  });

  // The reader behind the production check of a deployment's idle release: the pane's own claim
  // and its secret, which the registration gave this process and no file holds, reach the
  // daemon's route, and the agent gets the window counted.
  test("read_release_records posts the pane's claim credential to the daemon and answers the window's numbers", async () => {
    const records = {
      releases: [
        {
          id: 1,
          issue: "REPO-43",
          generation: 2,
          roles: ["implementer"],
          at: "2026-11-01T12:00:00Z",
          bundleBytes: 4096,
        },
        {
          id: 2,
          issue: "REPO-44",
          generation: 1,
          roles: ["tester"],
          at: "2026-11-01T13:00:00Z",
          bundleBytes: 0,
        },
      ],
      resumes: [
        {
          id: 1,
          release: 1,
          issue: "REPO-43",
          role: "implementer",
          kind: "task",
          at: "2026-11-01T14:00:00Z",
          podReadyAt: "2026-11-01T14:01:00Z",
          firstTurnAt: "2026-11-01T14:02:00Z",
          stuck: false,
        },
        {
          id: 2,
          release: 2,
          issue: "REPO-44",
          role: "tester",
          kind: "message",
          at: "2026-11-01T13:05:00Z",
          podReadyAt: "2026-11-01T13:06:00Z",
          stuck: true,
        },
      ],
      holds: [
        {
          id: 1,
          issue: "REPO-45",
          reason: "background_work",
          detail: "async-job",
          firstAt: "2026-11-01T12:50:00Z",
          at: "2026-11-01T13:00:00Z",
          passes: 11,
        },
      ],
    };
    const pane = await bootPane({
      role: "implementer",
      sessionId: "ses_release_records",
      extraRoutes: (url) =>
        url.pathname === "/legion/v1/claims/release-records" ? Response.json(records) : undefined,
    });
    const legion = pane.tools.find((tool) => tool.name === "legion");
    if (legion === undefined) throw new Error("the legion tool was not registered");
    const before = pane.requests.length;

    const answer = await legion.execute(
      "release-records",
      { op: "read_release_records", since: "2026-11-01T00:00:00Z" },
      undefined,
      undefined,
      pane.context
    );

    expect(answer).toMatchObject({
      details: {
        since: "2026-11-01T00:00:00Z",
        counts: {
          releases: 2,
          resumes: 2,
          resumesByKind: { task: 1, message: 1 },
          holds: 1,
          holdsByReason: { background_work: 1 },
        },
        wokenWithinTenMinutes: { releases: 1, share: 0.5 },
        wakeToFirstTurnSeconds: { measured: 1, withoutFirstTurn: 1, median: 120, max: 120 },
      },
    });
    expect(daemonRequests(pane.requests.slice(before))).toEqual([
      {
        path: "/legion/v1/claims/release-records",
        body: {
          claimToken: pane.claimToken,
          secret: pane.registration.secret,
          since: "2026-11-01T00:00:00Z",
        },
      },
    ]);
  });

  test("subscribes no claim to an issue's notice topic", async () => {
    await bootPane({ role: "architect", sessionId: "ses_notice_architect" });
    await bootPane({ role: "implementer", sessionId: "ses_notice_worker" });

    // The daemon sends every notice to the owning architect's role topic, which the architect
    // claims as its Envoy role; a phase worker subscribed to its issue's topic would be woken by
    // notices meant for the architect.
    const subjects = natsConnections.flatMap((connection) => connection.subjects);
    expect(
      subjects.filter((subject) => subject.startsWith("notifications.legion.omp.REPO-"))
    ).toEqual([]);
  });

  for (const [status, sentence] of [
    [400, 'invalid request body: json: unknown field "pluginVersion"'],
    [403, "Invalid boot token"],
    [404, "no route"],
    [409, "Worker respawn must resume the same agent session"],
  ] as const) {
    test(`a ${status} at claims/register exits the process with one line naming the route, status, and sentence`, async () => {
      const pane = await claimPane({
        role: "implementer",
        sessionId: `ses_refused_${status}`,
        register: () => Response.json({ error: sentence }, { status }),
      });

      await expect(pane.start()).rejects.toThrow("process would exit");
      expect(pane.exits).toEqual([1]);
      expect(pane.errors).toEqual([
        `[legion] claims/register registration failed (${status}): ${sentence}`,
      ]);
      expect(daemonRequests(pane.requests).map((request) => request.path)).toEqual([
        "/legion/v1/claims/register",
      ]);
      expect(pane.requests.map((request) => request.path)).not.toContain("/v1/roles/set");
    });
  }

  for (const status of [500, 503]) {
    test(`a ${status} at claims/register propagates and the process stays for the registration deadline`, async () => {
      const pane = await claimPane({
        role: "implementer",
        sessionId: `ses_daemon_${status}`,
        register: () => Response.json({ error: "register failed" }, { status }),
      });

      await expect(pane.start()).rejects.toThrow(
        `POST /legion/v1/claims/register failed with ${status}: register failed`
      );
      expect(pane.exits).toEqual([]);
      expect(pane.errors).toEqual([
        `[legion] claims/register registration failed (${status}): register failed`,
      ]);
    });
  }

  test("a registration that never reached the daemon propagates and the process stays", async () => {
    const pane = await claimPane({
      role: "implementer",
      sessionId: "ses_unreachable",
      register: () => {
        throw new TypeError("fetch failed");
      },
    });

    await expect(pane.start()).rejects.toThrow("fetch failed");
    expect(pane.exits).toEqual([]);
  });

  test("claims/ready is retried on a 5xx and on a transport failure, three attempts a second apart", async () => {
    const posted = [1, 2, 3].map(() => Promise.withResolvers<void>());
    const recovered = await claimPane({
      role: "implementer",
      sessionId: "ses_ready_recovers",
      ready: (attempt) => {
        posted[attempt - 1]?.resolve();
        if (attempt === 1) return Response.json({ error: "daemon unavailable" }, { status: 503 });
        if (attempt === 2) throw new TypeError("fetch failed");
        return new Response(null, { status: 204 });
      },
    });
    const readyPosts = () =>
      daemonRequests(recovered.requests).filter((r) => r.path === "/legion/v1/claims/ready").length;
    // The pause between attempts is a `setTimeout` of this process, so the row holds the clock it
    // runs on (Bun's fake timers) and moves it: each next attempt comes once a whole second has
    // passed since the failure before it, and not a millisecond sooner.
    jest.useFakeTimers();
    try {
      const booting = recovered.start();
      for (const failed of [1, 2]) {
        await posted[failed - 1]?.promise;
        // The stand-in answers in memory, so the failure is read and its pause armed in microtasks.
        await turn();
        jest.advanceTimersByTime(999);
        await turn();
        expect(readyPosts()).toBe(failed);
        jest.advanceTimersByTime(1);
        // The next attempt is armed for this millisecond: a pause any longer leaves it unposted.
        await turn();
        expect(readyPosts()).toBe(failed + 1);
      }
      await booting;
    } finally {
      jest.useRealTimers();
    }
    expect(readyPosts()).toBe(3);
    expect(recovered.exits).toEqual([]);
  });

  test("claims/ready failing transiently three times ends the boot and exits once", async () => {
    const exhausted = await claimPane({
      role: "implementer",
      sessionId: "ses_ready_exhausted",
      ready: () => Response.json({ error: "daemon unavailable" }, { status: 503 }),
    });
    await expect(exhausted.start()).rejects.toThrow("process would exit");
    expect(
      daemonRequests(exhausted.requests).filter((r) => r.path === "/legion/v1/claims/ready")
    ).toHaveLength(3);
    expect(exhausted.exits).toEqual([1]);
  });

  test("a 4xx at claims/ready is not retried: the boot ends and the process exits once", async () => {
    const pane = await claimPane({
      role: "implementer",
      sessionId: "ses_ready_refused",
      ready: () => Response.json({ error: "Invalid session secret" }, { status: 403 }),
    });

    await expect(pane.start()).rejects.toThrow("process would exit");
    expect(
      daemonRequests(pane.requests).filter((r) => r.path === "/legion/v1/claims/ready")
    ).toHaveLength(1);
    expect(pane.exits).toEqual([1]);
  });

  test("a claim that regains its Envoy role reports ready again", async () => {
    let holder: string | undefined = "ses_regain";
    const secondReady = Promise.withResolvers<void>();
    let readies = 0;
    const pane = await claimPane({
      role: "implementer",
      sessionId: "ses_regain",
      roleHolder: () => holder,
      readyPosted: () => {
        readies += 1;
        if (readies === 2) secondReady.resolve();
      },
    });
    await pane.start();
    // There is a role to regain only once the session holds it, and it takes its name at its
    // first turn. The heartbeat is the pane's first managed interval all the same: the Envoy
    // registration that carries the session's title arms it, ahead of the boot.
    await firstTurn(pane);

    holder = "";
    pane.intervals[0]?.();
    await secondReady.promise;

    // The one ready the boot built, sent again: the regain measures nothing anew, and neither
    // ready carries a capability report.
    const readyBodies = daemonRequests(pane.requests).filter(
      (request) => request.path === "/legion/v1/claims/ready"
    );
    expect(readyBodies).toHaveLength(2);
    expect(readyBodies[0]).toEqual({
      path: "/legion/v1/claims/ready",
      body: {
        claimToken: pane.claimToken,
        sessionId: "ses_regain",
        secret: pane.registration.secret,
        generation: pane.registration.generation,
      },
    });
    expect(readyBodies[1]).toEqual(readyBodies[0]);
    expect(readyBodies[0]?.body).not.toHaveProperty("capabilities");
    expect(readyBodies[1]?.body).not.toHaveProperty("capabilities");
  });

  /**
   * INFRA-927: the session measures its six rows on its own 5 s interval, while it is idle, up to
   * three times, until every row is present — the boot measured once, so a check that lost that
   * race stayed reported open for the session's whole life. The machine is
   * `src/capability-schedule.ts`; these tests drive it through the interval the pane armed, as
   * the host does when the period is up, and read the tick count from the reports themselves.
   */
  describe("the capability report a session measures on its interval", () => {
    /** The active tools every row needs beside the pane's own `read`, `task` and `wait`. */
    const MEASURED_TOOLS = ["web_search", ...ENVOY_TOOL_NAMES];
    /** The tick an implementer first measures at: `CAPABILITY_FIRST_DUE_TICK` and its index in
     * `LEGION_ROLES`. */
    const IMPLEMENTER_DUE_TICK = CAPABILITY_FIRST_DUE_TICK + LEGION_ROLES.indexOf("implementer");
    /** One web search that answers, as the pane's host answers it. */
    const searchAnswer: SearchQueryResult = {
      content: [{ type: "text", text: "[1] Jujutsu" }],
      details: { response: { provider: "stub" } },
    };

    /** The report a `claims/ready` body carries, read through the wire schema the daemon reads it
     * with; the boot's own ready carries none. */
    const capabilityReport = (body: unknown): LegionCapabilityReportBody | undefined =>
      typeof body === "object" && body !== null && "capabilities" in body
        ? LegionCapabilityReport.parse(body.capabilities)
        : undefined;

    /** How many measurements a recording host's `calls` hold: every measurement reads the MCP
     * configuration exactly once, whatever each row answers. */
    const measurements = (calls: readonly string[]): number =>
      calls.filter((name) => name === "loadMCPConfigs").length;

    /** `count` readings of the pane's managed interval: every callback it armed, as the host runs
     * them when the period is up — the Envoy heartbeat's and this plugin's. */
    const ticks = async (pane: ClaimPane, count: number): Promise<void> => {
      for (let reading = 0; reading < count; reading += 1) {
        for (const tick of pane.intervals) await tick();
      }
    };

    /** Lets what a tick started run to its end: the interval callback awaits neither the activity
     * report nor the schedule's tick, so a few turns of the event loop stand in for the awaits
     * the production caller does not make. It waits on no duration — three `setTimeout(0)` turns
     * cover the measurement's own file reads and the send's fetch — and a test asserting that
     * something happened waits on that event instead; this is for asserting that nothing did.
     */
    const drain = async (): Promise<void> => {
      for (let turn = 0; turn < 3; turn += 1) {
        const passed = Promise.withResolvers<void>();
        setTimeout(passed.resolve, 0);
        await passed.promise;
      }
    };

    interface CapabilitySession {
      readonly pane: ClaimPane;
      /** Every capability host member called, in order, over every measurement. */
      readonly calls: string[];
      /** Every report the session sent, in order, however the daemon answered it. */
      readonly reports: LegionCapabilityReportBody[];
      /** The `AbortSignal` each report-carrying `claims/ready` was made with, in the order of
       * `reports`: `undefined` where the request carried none. */
      readonly readySignals: (AbortSignal | undefined)[];
      /** Resolves once the session has sent its `nth` report (1 is the first). */
      readonly reported: (nth: number) => Promise<void>;
    }

    /** What a test waits on for one report: `Promise.withResolvers`, as far as the gate map
     * holds it. */
    interface ReportGate {
      readonly promise: Promise<void>;
      readonly resolve: () => void;
    }

    /**
     * A booted claim pane whose six rows all read `ok`: `web_search` and every Envoy tool among
     * its active tools before `session_start` snapshots them, `pi.agents` exposed, and a
     * recording capability host. Its `claims/activity` answers 204 — the pane's stub 404s that
     * route, and the warning its report then logs is not this machine's. Nothing has ticked yet.
     *
     * `agentsExposed` and `promptAgents` are the pane's, so a test can measure a session whose
     * host exposes no `pi.agents`, or whose registration names agents the task tool does not
     * resolve. `capabilityHost` replaces the recording host the pane measures through, called
     * once per measurement and handed the session's own `calls`: a host that throws on its first
     * call is how a measurement that fails outright is made. `workspace` is the session's working
     * directory, the repository its disk row reads.
     */
    const capabilitySession = async (
      options: {
        readonly role?: LegionRole;
        readonly sessionId?: string;
        readonly idle?: () => boolean;
        readonly host?: Partial<CapabilityHost>;
        readonly ready?: (attempt: number) => Response | Promise<Response>;
        readonly promptAgents?: readonly string[];
        readonly agentsExposed?: boolean;
        readonly capabilityHost?: (calls: string[]) => CapabilityHost;
        readonly workspace?: string;
      } = {}
    ): Promise<CapabilitySession> => {
      const calls: string[] = [];
      const reports: LegionCapabilityReportBody[] = [];
      const readySignals: (AbortSignal | undefined)[] = [];
      const gates = new Map<number, ReportGate>();
      const pane = await claimPane({
        role: options.role ?? "implementer",
        sessionId: options.sessionId ?? `ses_capability_${options.role ?? "implementer"}`,
        agentsExposed: options.agentsExposed ?? true,
        promptAgents: options.promptAgents,
        capabilityHost: () =>
          options.capabilityHost?.(calls) ?? recordingCapabilityHost(calls, options.host),
        idle: options.idle,
        ready: options.ready,
        workspace: options.workspace,
        extraRoutes: (url, body, init) => {
          if (url.pathname === "/legion/v1/claims/activity") {
            return new Response(null, { status: 204 });
          }
          if (url.pathname === "/legion/v1/claims/ready") {
            const report = capabilityReport(body);
            if (report !== undefined) {
              reports.push(report);
              readySignals.push(init?.signal ?? undefined);
              gates.get(reports.length)?.resolve();
            }
          }
          return undefined;
        },
      });
      pane.activeTools.push(...MEASURED_TOOLS);
      await pane.start();
      return {
        pane,
        calls,
        reports,
        readySignals,
        reported: (nth) => {
          const gate = gates.get(nth) ?? Promise.withResolvers<void>();
          gates.set(nth, gate);
          if (reports.length >= nth) gate.resolve();
          return gate.promise;
        },
      };
    };

    test("a session whose context answers nothing about its idleness measures at its due tick, and at no tick before it", async () => {
      const session = await capabilitySession({ sessionId: "ses_capability_due" });
      // The absent-answer case: this host tells nothing about its idleness, which counts as idle.
      expect(session.pane.context.isIdle).toBeUndefined();

      await ticks(session.pane, IMPLEMENTER_DUE_TICK - 1);
      await drain();
      expect(measurements(session.calls)).toBe(0);
      expect(session.reports).toEqual([]);

      await ticks(session.pane, 1);
      await session.reported(1);
      await drain();

      expect(measurements(session.calls)).toBe(1);
      const report = session.reports[0];
      expect(report?.rows.map((row) => row.name)).toEqual([...LIVE_CAPABILITIES]);
      expect(report?.rows.every((row) => row.ok)).toBe(true);
      // The report rides the claim's own ready, beside the credentials the daemon issued it: the
      // boot's ready carries none, and this one carries the measurement.
      expect(
        daemonRequests(session.pane.requests).filter(
          (request) => request.path === "/legion/v1/claims/ready"
        )
      ).toEqual([
        {
          path: "/legion/v1/claims/ready",
          body: {
            claimToken: session.pane.claimToken,
            sessionId: "ses_capability_due",
            secret: session.pane.registration.secret,
            generation: session.pane.registration.generation,
          },
        },
        {
          path: "/legion/v1/claims/ready",
          body: {
            claimToken: session.pane.claimToken,
            sessionId: "ses_capability_due",
            secret: session.pane.registration.secret,
            generation: session.pane.registration.generation,
            capabilities: report,
          },
        },
      ]);
    });

    test("a tick whose idle answer reads false starts no measurement, and the next idle tick measures", async () => {
      let idle = false;
      const session = await capabilitySession({
        sessionId: "ses_capability_busy",
        idle: () => idle,
      });

      // Two ticks past the due one, every one of them under a running turn.
      await ticks(session.pane, IMPLEMENTER_DUE_TICK + 2);
      await drain();
      expect(measurements(session.calls)).toBe(0);
      expect(session.reports).toEqual([]);

      idle = true;
      await ticks(session.pane, 1);
      await session.reported(1);

      expect(measurements(session.calls)).toBe(1);
      expect(session.reports[0]?.rows.every((row) => row.ok)).toBe(true);
    });

    test("a tick that finds this session's measurement still running starts no second one", async () => {
      const searching = Promise.withResolvers<void>();
      const answer = Promise.withResolvers<SearchQueryResult>();
      const session = await capabilitySession({
        sessionId: "ses_capability_running",
        host: {
          runSearchQuery: () => {
            searching.resolve();
            return answer.promise;
          },
        },
      });

      await ticks(session.pane, IMPLEMENTER_DUE_TICK);
      // The measurement is in flight: its search is held open.
      await searching.promise;
      expect(measurements(session.calls)).toBe(1);

      await ticks(session.pane, 1);
      await drain();
      expect(measurements(session.calls)).toBe(1);
      expect(session.reports).toEqual([]);

      answer.resolve(searchAnswer);
      await session.reported(1);

      expect(measurements(session.calls)).toBe(1);
      expect(session.reports).toHaveLength(1);
      expect(session.reports[0]?.rows.every((row) => row.ok)).toBe(true);
    });

    test("the six roles of a pod come due one tick apart: the architect at the sixth tick, the merger at the eleventh", async () => {
      expect(CAPABILITY_FIRST_DUE_TICK).toBe(6);
      expect(CAPABILITY_FIRST_DUE_TICK + LEGION_ROLES.length - 1).toBe(11);
      for (const [index, role] of LEGION_ROLES.entries()) {
        const session = await capabilitySession({ role, sessionId: `ses_capability_${role}` });
        const due = CAPABILITY_FIRST_DUE_TICK + index;

        await ticks(session.pane, due - 1);
        await drain();
        expect(measurements(session.calls), `the ${role} measures before tick ${due}`).toBe(0);

        await ticks(session.pane, 1);
        await session.reported(1);
        expect(measurements(session.calls), `the ${role} measures at tick ${due}`).toBe(1);
      }
    });

    // Both budgets are timers of this process (`withinBudget` in `src/capability-report.ts`), so
    // the row holds the clock they run on (Bun's fake timers), and which row fails its budget is
    // the row's own choice, not the machine's speed: the first measurement's clock moves past the
    // check budget once every row but the search has answered, and the second's never moves.
    // Every row but the disk row answers from memory. The session's repository carries one
    // skill, so the disk row reads the disk and then asks the host for the skills it loaded:
    // that call is the moment its reading is done. The waits for what happens on the real
    // clock begin before the fake one starts, on the real clock, whose deadlines they keep.
    test("a row that failed on its budget is measured again, and the second report is a measurement of its own", async () => {
      const budgets = { checkMs: 250, reportMs: 2000 };
      setLegionCapabilityBudgetsForTests(budgets);
      const measuredFrom = Date.UTC(2026, 10, 14, 9, 30);
      const workspace = paneWorkspaceDirectory();
      const skill = path.join(workspace, ".omp", "skills", "probe", "SKILL.md");
      await mkdir(path.dirname(skill), { recursive: true });
      await writeFile(skill, "---\nname: probe\ndescription: a skill the disk row finds\n---\n");
      const skillsAsked = Promise.withResolvers<void>();
      let searches = 0;
      const session = await capabilitySession({
        sessionId: "ses_capability_afresh",
        workspace,
        host: {
          // The first measurement's search never answers, so that row fails on its budget; the
          // second's answers.
          runSearchQuery: () => {
            searches += 1;
            return searches === 1
              ? Promise.withResolvers<SearchQueryResult>().promise
              : Promise.resolve(searchAnswer);
          },
          loadSkills: async () => {
            skillsAsked.resolve();
            return { skills: [{ filePath: skill }] };
          },
        },
      });

      await ticks(session.pane, IMPLEMENTER_DUE_TICK - 1);
      const diskRead = settled(
        "the first measurement's disk row to ask for the skills",
        skillsAsked.promise
      );
      jest.useFakeTimers({ now: measuredFrom });
      try {
        await ticks(session.pane, 1);
        await diskRead;
        // The host answers from memory, so every row but the search has answered once the
        // microtasks queued so far have run; then the check budget runs out, and the measurement
        // ends and its report is sent on the clock it started on.
        await turn();
        jest.advanceTimersByTime(budgets.checkMs);
        await turn();
      } finally {
        jest.useRealTimers();
      }
      await settled("the first report", session.reported(1));
      await drain();
      const first = session.reports[0];
      expect(first?.rows.find((row) => row.name === "web-search")).toEqual({
        name: "web-search",
        ok: false,
        detail: "did not finish within 250 ms",
      });
      expect(first?.rows.filter((row) => row.ok)).toHaveLength(5);
      expect(first?.measuredAt).toBe(new Date(measuredFrom).toISOString());
      expect(first?.elapsedMs).toBe(budgets.checkMs);

      // The next attempt is due `CAPABILITY_RETRY_TICKS` after the last one ended.
      await ticks(session.pane, CAPABILITY_RETRY_TICKS - 1);
      await drain();
      expect(measurements(session.calls)).toBe(1);

      // No budget of the second measurement can run out: its clock never moves.
      const secondReported = settled("the second report", session.reported(2));
      jest.useFakeTimers({ now: measuredFrom + budgets.checkMs });
      try {
        await ticks(session.pane, 1);
        await secondReported;
      } finally {
        jest.useRealTimers();
      }
      await drain();

      const second = session.reports[1];
      expect(second?.rows.map((row) => row.name)).toEqual([...LIVE_CAPABILITIES]);
      expect(second?.rows.every((row) => row.ok)).toBe(true);
      // A measurement of its own, not the first with one row patched: its own `measuredAt`, the
      // moment the first one's search budget ran out, and every row measured afresh — each check
      // asked the host a second time.
      expect(second?.measuredAt).toBe(new Date(measuredFrom + budgets.checkMs).toISOString());
      expect(measurements(session.calls)).toBe(2);
      expect(session.calls.filter((name) => name === "discoverAgents")).toHaveLength(2);
      expect(session.calls.filter((name) => name === "disabledAgents")).toHaveLength(2);
      expect(session.calls.filter((name) => name === "runSearchQuery")).toHaveLength(2);
      expect(session.calls.filter((name) => name === "loadSkills")).toHaveLength(2);
      // `dispatch` and `gh`, once each per measurement.
      expect(session.calls.filter((name) => name === "run")).toHaveLength(4);
    });

    test("a measurement that keeps failing a row is spent three times in all, and no later tick measures again", async () => {
      setLegionCapabilityBudgetsForTests({ checkMs: 20, reportMs: 500 });
      const session = await capabilitySession({
        sessionId: "ses_capability_attempts",
        host: { runSearchQuery: () => Promise.withResolvers<SearchQueryResult>().promise },
      });

      await ticks(session.pane, IMPLEMENTER_DUE_TICK);
      await session.reported(1);
      await drain();
      for (const attempt of [2, 3]) {
        await ticks(session.pane, CAPABILITY_RETRY_TICKS);
        await session.reported(attempt);
        await drain();
      }
      expect(CAPABILITY_ATTEMPTS).toBe(3);
      expect(measurements(session.calls)).toBe(CAPABILITY_ATTEMPTS);
      expect(session.reports).toHaveLength(CAPABILITY_ATTEMPTS);

      // The attempts are spent: however many ticks follow, nothing is measured or sent again.
      await ticks(session.pane, CAPABILITY_RETRY_TICKS * 4);
      await drain();

      expect(measurements(session.calls)).toBe(3);
      expect(session.reports).toHaveLength(3);
      expect(
        session.reports.every((report) =>
          report.rows.some((row) => row.name === "web-search" && !row.ok)
        )
      ).toBe(true);
    });

    test("a first report the daemon takes with every row present is the only one the session sends", async () => {
      const session = await capabilitySession({ sessionId: "ses_capability_settled" });

      await ticks(session.pane, IMPLEMENTER_DUE_TICK);
      await session.reported(1);
      await drain();
      expect(session.reports[0]?.rows.every((row) => row.ok)).toBe(true);

      await ticks(session.pane, CAPABILITY_RETRY_TICKS * 4);
      await drain();

      expect(measurements(session.calls)).toBe(1);
      expect(session.reports).toHaveLength(1);
    });

    test("a turn that starts while the measurement runs holds its report until an idle tick", async () => {
      let idle = true;
      const searching = Promise.withResolvers<void>();
      const answer = Promise.withResolvers<SearchQueryResult>();
      const session = await capabilitySession({
        sessionId: "ses_capability_held",
        idle: () => idle,
        host: {
          runSearchQuery: () => {
            searching.resolve();
            return answer.promise;
          },
        },
      });

      await ticks(session.pane, IMPLEMENTER_DUE_TICK);
      await searching.promise;
      // The turn starts while the measurement runs, and the measurement then answers: the report
      // is held rather than sent from under a working session.
      idle = false;
      answer.resolve(searchAnswer);
      await drain();
      expect(measurements(session.calls)).toBe(1);
      expect(session.reports).toEqual([]);

      // Still busy: the held report waits, and no second measurement is started for it.
      await ticks(session.pane, 1);
      await drain();
      expect(session.reports).toEqual([]);
      expect(measurements(session.calls)).toBe(1);

      idle = true;
      await ticks(session.pane, 1);
      await session.reported(1);

      expect(session.reports).toHaveLength(1);
      expect(session.reports[0]?.rows.every((row) => row.ok)).toBe(true);
      // The report the held measurement made, not a second one.
      expect(measurements(session.calls)).toBe(1);
    });

    test("a report the daemon refuses and one lost in transport each cost one log line, and the session measures again at its next due tick", async () => {
      const session = await capabilitySession({
        sessionId: "ses_capability_refused",
        // The boot's own ready is the first; the schedule's reports are the ones after it.
        ready: (attempt) => {
          if (attempt === 2) return Response.json({ error: "claim is suspended" }, { status: 409 });
          if (attempt === 3) throw new Error("connection refused");
          return new Response(null, { status: 204 });
        },
      });

      const { warnings } = await loggedWarnings(async () => {
        await ticks(session.pane, IMPLEMENTER_DUE_TICK);
        await session.reported(1);
        await drain();
        await ticks(session.pane, CAPABILITY_RETRY_TICKS);
        await session.reported(2);
        await drain();
        await ticks(session.pane, CAPABILITY_RETRY_TICKS);
        await session.reported(3);
        await drain();
      });

      // Neither failure ends the session: it measured again at each due tick, and nothing exited.
      expect(session.pane.exits).toEqual([]);
      expect(measurements(session.calls)).toBe(3);
      expect(session.reports).toHaveLength(3);
      const failures = warnings.filter(
        (warning) =>
          warning.message === "legion: this session's capability report did not reach the daemon"
      );
      expect(failures).toHaveLength(2);
      expect(failures.map((warning) => warning.context?.issue)).toEqual(["REPO-43", "REPO-43"]);
      expect(String(failures[0]?.context?.error)).toContain("409: claim is suspended");
      expect(String(failures[1]?.context?.error)).toContain("connection refused");
      // The activity route answered 204, so no warning of the activity report's is among these.
      expect(warnings.filter((warning) => warning.message.includes("activity report"))).toEqual([]);
    });

    test("the measurement reads the registration's promptAgents against the task tool's agents", async () => {
      // The claim's prompts dispatch two agents: the task tool resolves neither `plan-reviewer`,
      // nor `oracle` while `task.disabledAgents` turns it off.
      const session = await capabilitySession({
        sessionId: "ses_capability_prompt_agents",
        promptAgents: ["oracle", "plan-reviewer"],
        host: { disabledAgents: async () => ["oracle"] },
      });

      await ticks(session.pane, IMPLEMENTER_DUE_TICK);
      await session.reported(1);
      await drain();

      expect(session.reports[0]?.rows[0]).toEqual({
        name: "subagents",
        ok: false,
        detail:
          "agents the prompts dispatch that the task tool does not resolve: plan-reviewer; disabled by task.disabledAgents: oracle",
      });
      expect(session.pane.exits).toEqual([]);
    });

    test("a session whose host exposes no pi.agents measures a subagents row that says so", async () => {
      const session = await capabilitySession({
        sessionId: "ses_capability_no_agents",
        agentsExposed: false,
      });

      await ticks(session.pane, IMPLEMENTER_DUE_TICK);
      await session.reported(1);
      await drain();

      expect(session.reports[0]?.rows[0]).toEqual({
        name: "subagents",
        ok: false,
        detail: "pi.agents is not exposed",
      });
      expect(session.pane.exits).toEqual([]);
    });

    test("a measurement that fails outright costs the report alone: one log line, no report, and the next due tick measures again", async () => {
      let hosts = 0;
      const session = await capabilitySession({
        sessionId: "ses_capability_no_host",
        // The host is built once per measurement, and this factory throws at the first: a
        // measurement that rejects outright, which no production host makes — `ompCapabilityHost`
        // imports each Oh My Pi module lazily inside its own check and `measureCapabilities`
        // catches every check, so a module that is missing is a failing row rather than a host
        // that throws. The second measurement measures as every other.
        capabilityHost: (calls) => {
          hosts += 1;
          if (hosts === 1) throw new Error("no capability host in this pane");
          return recordingCapabilityHost(calls);
        },
      });

      const { warnings } = await loggedWarnings(async () => {
        await ticks(session.pane, IMPLEMENTER_DUE_TICK);
        await drain();
        // The measurement rejected: nothing was measured and no report reached the daemon.
        expect(measurements(session.calls)).toBe(0);
        expect(session.reports).toEqual([]);

        // The attempt was spent, so the next attempt is due `CAPABILITY_RETRY_TICKS` later.
        await ticks(session.pane, CAPABILITY_RETRY_TICKS - 1);
        await drain();
        expect(measurements(session.calls)).toBe(0);

        await ticks(session.pane, 1);
        await session.reported(1);
        await drain();
      });

      const failures = warnings.filter(
        (warning) => warning.message === "legion: this session's capability measurement failed"
      );
      expect(failures).toHaveLength(1);
      expect(failures[0]?.context?.claim).toBe(session.pane.claimToken);
      expect(failures[0]?.context?.issue).toBe("REPO-43");
      expect(String(failures[0]?.context?.error)).toContain("no capability host in this pane");
      // The failure cost the one attempt and nothing else: the session kept running, and the
      // next due tick measured afresh and sent its report.
      expect(hosts).toBe(2);
      expect(measurements(session.calls)).toBe(1);
      expect(session.reports).toHaveLength(1);
      expect(session.reports[0]?.rows.every((row) => row.ok)).toBe(true);
      expect(session.pane.exits).toEqual([]);
    });

    test("a measurement that fails outright at every attempt is spent three times in all, and no later tick measures again", async () => {
      let hosts = 0;
      const session = await capabilitySession({
        sessionId: "ses_capability_no_host_ever",
        // Every measurement's host throws, so every attempt rejects outright: the three attempts
        // are what ends the measuring, since no report is ever made to settle it.
        capabilityHost: () => {
          hosts += 1;
          throw new Error("no capability host in this pane");
        },
      });

      const { warnings } = await loggedWarnings(async () => {
        // Past the last attempt's due tick: the first comes due at `IMPLEMENTER_DUE_TICK`, and
        // each failure leaves the next due `CAPABILITY_RETRY_TICKS` later.
        await ticks(
          session.pane,
          IMPLEMENTER_DUE_TICK + CAPABILITY_ATTEMPTS * CAPABILITY_RETRY_TICKS
        );
        await drain();
      });

      // The attempts are spent, and a host that keeps throwing is not measured a fourth time.
      expect(hosts).toBe(CAPABILITY_ATTEMPTS);
      expect(
        warnings.filter(
          (warning) => warning.message === "legion: this session's capability measurement failed"
        )
      ).toHaveLength(CAPABILITY_ATTEMPTS);
      // Nothing reached the daemon, and the failures cost the session nothing else.
      expect(session.reports).toEqual([]);
      expect(session.pane.exits).toEqual([]);
    });

    test("a send the daemon takes and never answers is bounded: the request is aborted, the tick ends, the failure costs one log line, and the session measures again at its next due tick", async () => {
      // The real bound is 10 s; the machine is the same at 50 ms, which keeps the row short.
      setLegionCapabilitySendTimeoutForTests(50);
      const session = await capabilitySession({
        sessionId: "ses_capability_hung",
        // The boot's own ready is the first; the schedule's first report is the second, which
        // this daemon takes and never answers.
        ready: (attempt) =>
          attempt === 2
            ? Promise.withResolvers<Response>().promise
            : new Response(null, { status: 204 }),
      });
      /** Resolves at the line the bound writes, which is what a test waits for here: the bound
       * is a real timer inside the schedule, and no duration is guessed at. */
      const bounded = Promise.withResolvers<void>();

      // The second send's bound is a `setTimeout` of this process: every timer armed from here on
      // is recorded, and so is every one cleared, while each still runs as it would. Each record
      // is read before the spies are restored, which empties them.
      const armedTimers = spyOn(globalThis, "setTimeout");
      const clearedTimers = spyOn(globalThis, "clearTimeout");
      /** The timers armed for the second send's 50 ms bound, and every timer cleared since. */
      let secondBounds: NodeJS.Timeout[] = [];
      let cleared: unknown[] = [];
      const { warnings } = await loggedWarnings(async () => {
        const stopSink = logger.registerLogSink((entry) => {
          if (entry.message.includes("capability report did not reach the daemon")) {
            bounded.resolve();
          }
        });
        try {
          await ticks(session.pane, IMPLEMENTER_DUE_TICK);
          await session.reported(1);
          // The bound passes: the send is aborted and the tick that made it ends, rather than
          // leaving the schedule's in-flight guard set for the session's life.
          await bounded.promise;
          await drain();
          armedTimers.mockClear();
          clearedTimers.mockClear();
          await ticks(session.pane, CAPABILITY_RETRY_TICKS);
          await session.reported(2);
          await drain();
          secondBounds = armedTimers.mock.calls.flatMap((call, index) =>
            call[1] === 50 ? [armedTimers.mock.results[index]?.value as NodeJS.Timeout] : []
          );
          cleared = clearedTimers.mock.calls.map(([handle]) => handle);
        } finally {
          stopSink();
          armedTimers.mockRestore();
          clearedTimers.mockRestore();
        }
      });

      // The attempt was spent as a refused one is, and the next due tick measured afresh.
      expect(measurements(session.calls)).toBe(2);
      expect(session.reports).toHaveLength(2);
      expect(session.reports[1]?.rows.every((row) => row.ok)).toBe(true);
      expect(session.pane.exits).toEqual([]);
      const failures = warnings.filter(
        (warning) =>
          warning.message === "legion: this session's capability report did not reach the daemon"
      );
      expect(failures).toHaveLength(1);
      expect(failures[0]?.context?.issue).toBe("REPO-43");
      expect(String(failures[0]?.context?.error)).toContain("claims/ready did not answer within");
      // The bound aborted the request the daemon took, rather than only ending the race the
      // schedule runs it under: a daemon that never answers is left no open connection.
      const hung = session.readySignals[0];
      expect(hung?.aborted).toBe(true);
      expect(String((hung?.reason as Error | undefined)?.message)).toContain(
        "claims/ready did not answer within 50 ms"
      );
      // The send the daemon took ends its own bound: its request is not aborted when it ends, and
      // the bound's timer is cleared, so it never fires to abort it later — read from the timer
      // itself, since a timer that was cleared fires nothing there is to await.
      expect(session.readySignals[1]?.aborted).toBe(false);
      expect(secondBounds).toHaveLength(1);
      expect(cleared).toContain(secondBounds[0]);
    });
  });
});

/** What `launchedController` hands a test: the controller's fixture and its daemon and Envoy. */
interface LaunchedController {
  readonly token: string;
  readonly registration: Record<string, unknown>;
  /** The 0700 secrets directory the controller's capability file sits in. */
  readonly secretsDir: string;
  readonly requests: DaemonRequest[];
  readonly sentUserMessages: string[];
  /** Every `pi.sendMessage` the controller's process made, with each call's options beside it. */
  readonly sentMessages: SentMessage[];
  readonly sentMessageOptions: unknown[];
  /** Every `sendUserMessage` call's options, in the order of sentUserMessages. */
  readonly sentUserMessageOptions: unknown[];
  /** Every `pi.appendEntry` the controller's process made, in order. */
  readonly entries: AppendedEntry[];
  readonly exits: number[];
  readonly tools: RegisteredTool[];
  readonly commands: RegisteredCommand[];
  readonly title: HostTitle;
  /** The session's model as the host holds it, for the model fallback. */
  readonly models: HostModels;
  readonly handlers: Map<string, Handler>;
  readonly context: (sessionId: string, sessionFile?: string) => SessionContext;
  /** The listener lost the role's claim: its role read names no holder until the next claim. */
  readonly listener: { lost: boolean };
  readonly holder: () => string;
  /** Settles at the next soft claim the listener grants after the call. */
  readonly nextSoftClaim: () => Promise<void>;
}

/** One entry of a controller registration's `watchedWorkflows` (contract entry 20261127193422). */
type WatchedWorkflow = NonNullable<LegionControllerRegistration["watchedWorkflows"]>[number];

/** What `launchedController`'s daemon and Envoy answer, and the controller's environment. */
interface LaunchedControllerOptions {
  readonly sessionId: string;
  readonly register?: (
    body: Record<string, unknown>
  ) => Response | undefined | Promise<Response | undefined>;
  /** The project token the controller carries as LEGION_PROJECT; `legion controller start`
   * derives it from the configured project spelling. */
  readonly project?: string;
  /** The project the daemon's `GET /legion/v1/state` names, as its operator wrote it: `OMP`,
   * whose token is `omp`, unless a test says otherwise. */
  readonly daemonProject?: string;
  /** Which extension handles a session event first: the manifest's `envoy.ts` unless a test
   * binds `legion.ts` first. */
  readonly order?: "envoy.ts" | "legion.ts";
  /** The daemon's answer to every `/legion/v1/grants`, in place of a minted grant. */
  readonly grant?: () => Response;
  /** LEGION_CONTROLLER_START_MESSAGE, the text `legion controller start` carries for the
   * extension to send as the session's first turn; a fixed literal unless a test says otherwise. */
  readonly startMessage?: string;
  /** The Go-written state document the daemon's `GET /legion/v1/state` answers with, its project
   * replaced by `daemonProject`: `state.json` unless a test names another. */
  readonly stateFixture?: string;
  /** Called with each request's path as the stub takes it, before it answers. */
  readonly onRequest?: (path: string) => void;
  /** Tried for each request, with its body, after it is recorded and before the stub's own
   * routes: a `Response` it returns is the answer, so a test can refuse one listener call. A test
   * cannot wrap the stub's `fetch` itself — the Envoy client captures it when the pane binds. */
  readonly answer?: (
    path: string,
    body: Record<string, unknown> | undefined
  ) => Response | undefined;
  /** The listener's answer to a `/v1/roles/set` for the controller role, in place of its own
   * registry's when it gives one. */
  readonly roleClaim?: () => Response | undefined | Promise<Response | undefined>;
  /** The host's answer to each `sendUserMessage` (`createPi`'s): taken unless a test says. */
  readonly sendUserMessage?: () => Promise<void>;
  /** The project's watched workflows the controller's registration names; none unless given. */
  readonly watchedWorkflows?: readonly WatchedWorkflow[];
}

/** The session `legion controller start` launches against the daemon: the `LEGION_CONTROLLER`
 * marker, and the controller capability as a 0600 file behind `LEGION_CONTROLLER_SECRET_FILE`
 * (`packages/daemon/cmd/legion/controller.go`). The stub answers the claim registration with
 * the controller's registration (or `register`'s answer, when it gives one), mints grants (or
 * answers `grant`'s refusal), takes an issue-status write, and 404s every other daemon path as
 * the daemon's catch-all does; its Envoy side keeps a role holder and an interest registry, as
 * the listener does, and names no holder while `listener.lost` is set. */
async function launchedController(options: LaunchedControllerOptions): Promise<LaunchedController> {
  const project = options.project ?? "omp";
  const token = `legion-${project}-controller`; // fixture-secret: the controller's claim token, the role the daemon and the listener name it by; no client holds it
  const registration = {
    claimToken: token,
    role: "controller",
    generation: 2,
    secret: fixtureSecret("reg"),
    ...(options.watchedWorkflows === undefined
      ? {}
      : { watchedWorkflows: options.watchedWorkflows }),
  };
  const stateDir = controllerStateDirectory();
  const secretsDir = path.join(stateDir, "secrets");
  await mkdir(secretsDir, { mode: 0o700 });
  const capabilityFile = path.join(secretsDir, token);
  await writeFile(capabilityFile, `${CONTROLLER_SECRET}\n`, { mode: 0o600 });
  process.env.LEGION_CONTROLLER = "1";
  process.env.LEGION_ROLE = "controller";
  process.env.LEGION_CONTROLLER_SECRET_FILE = capabilityFile;
  process.env.LEGION_DAEMON_URL = "http://daemon.test";
  process.env.ENVOY_URL = "http://envoy.test";
  process.env.LEGION_PROJECT = project;
  process.env.LEGION_STATE_DIR = stateDir;
  process.env.LEGION_CONTROLLER_START_MESSAGE =
    options.startMessage ?? "Legion controller start: follow skill://legion-controller";

  const requests: DaemonRequest[] = [];
  const goldenState = JSON.parse(
    await readFile(
      path.join(
        import.meta.dir,
        "../../contracts/fixtures/daemon-api",
        options.stateFixture ?? "state.json"
      ),
      "utf8"
    )
  );
  const daemonState = {
    ...goldenState,
    daemon: { ...goldenState.daemon, project: options.daemonProject ?? project.toUpperCase() },
  };
  let grants = 0;
  let holder = options.sessionId;
  const listener = { lost: false };
  let softClaim = Promise.withResolvers<void>();
  const interests = new Map<string, Set<string>>();
  globalThis.fetch = (async (input, init) => {
    const url = new URL(input.toString());
    const body = init?.body == null ? undefined : JSON.parse(init.body.toString());
    requests.push({ path: url.pathname, body });
    options.onRequest?.(url.pathname);
    const answered = options.answer?.(url.pathname, body);
    if (answered !== undefined) return answered;
    if (url.pathname === "/legion/v1/claims/register") {
      return (await options.register?.(body)) ?? Response.json(registration);
    }
    if (url.pathname === "/legion/v1/grants") {
      if (options.grant !== undefined) return options.grant();
      grants += 1;
      return Response.json({
        grantId: `controller-grant-${grants}`,
        expiresAt: "2099-01-01T00:00:00Z",
      });
    }
    if (url.pathname === "/legion/v1/state") return Response.json(daemonState);
    // The controller's boot check reads the project here (dispatch://INFRA-2694), where it read
    // the whole project body before.
    if (url.pathname === "/healthz") {
      return Response.json({ status: "ok", project: daemonState.daemon.project });
    }
    if (url.pathname === "/legion/v1/issues/status") return Response.json({});
    if (url.pathname === "/legion/v1/claims/ready") return new Response(null, { status: 204 });
    if (url.pathname.startsWith("/legion/")) {
      return Response.json({ error: "no route" }, { status: 404 });
    }
    // The listener's role registry: a hard claim is last-claim-wins, and a soft claim from any
    // session but the live holder or the holder's declared successor is refused with that holder,
    // unless the listener lost the claim.
    if (url.pathname === "/v1/roles/set") {
      const refused = body?.role === token ? await options.roleClaim?.() : undefined;
      if (refused !== undefined) return refused;
      if (
        body?.soft === true &&
        body.session_id !== holder &&
        body.previous_session_id !== holder &&
        !listener.lost
      ) {
        return Response.json(
          { error: `role ${token} is held by ${holder}`, role: token, holder },
          { status: 409 }
        );
      }
      holder = body?.session_id ?? holder;
      listener.lost = false;
      if (body?.soft === true) {
        softClaim.resolve();
        softClaim = Promise.withResolvers<void>();
      }
    }
    if (url.pathname === `/v1/roles/${token}`) {
      if (listener.lost) {
        return Response.json({ error: `no holder for role ${token}` }, { status: 404 });
      }
      return Response.json({ role: token, holder, last_seen: 1 });
    }
    // The listener's interest registry: a registration adds its topics, an unsubscribe removes
    // them, and a read returns what the session holds.
    if (url.pathname === "/v1/interests/subscribe") {
      const topics = interests.get(body.session_id) ?? new Set<string>();
      for (const topic of body.topics ?? []) topics.add(topic);
      interests.set(body.session_id, topics);
    }
    if (url.pathname === "/v1/interests/unsubscribe") {
      for (const topic of body.topics ?? []) interests.get(body.session_id)?.delete(topic);
    }
    const read = /^\/v1\/interests\/(?!subscribe$|unsubscribe$)([^/]+)$/.exec(url.pathname);
    const session = read?.[1] ?? body?.session_id ?? options.sessionId;
    return Response.json({
      session_id: session,
      machine_id: "machine",
      dir: "/tmp/legion-workspace",
      topics: read === null ? [token] : [...(interests.get(session) ?? [])],
      ...deliveryFor(url.pathname, body, session),
    });
  }) as typeof fetch;

  const exits: number[] = [];
  setLegionBootstrapExitForTests((code) => {
    exits.push(code);
    throw new Error("process would exit");
  });
  const fixture = await createPi({
    bindEnvoy: options.order !== "legion.ts",
    sendUserMessage: options.sendUserMessage,
  });
  legionExtension(fixture.pi);
  if (options.order === "legion.ts") await envoyExtension(fixture.pi as never);
  return {
    token,
    registration,
    secretsDir,
    requests,
    sentUserMessages: fixture.sentUserMessages,
    sentMessages: fixture.sentMessages,
    sentMessageOptions: fixture.sentMessageOptions,
    sentUserMessageOptions: fixture.sentUserMessageOptions,
    entries: fixture.entries,
    exits,
    tools: fixture.tools,
    commands: fixture.commands,
    title: fixture.title,
    models: fixture.models,
    handlers: fixture.handlers,
    context: (sessionId, sessionFile = `/tmp/${sessionId}.jsonl`) =>
      sessionContext(sessionId, sessionFile, undefined, fixture.title),
    listener,
    holder: () => holder,
    nextSoftClaim: () => softClaim.promise,
  };
}

/** The controller the daemon launched: its boot token in place of the operator's capability, no
 * start message, `channels` as the daemon names them, and `options` as `launchedController` takes
 * them. The environment is set before the extensions load, as a pod's is. */
async function daemonController(
  sessionId: string,
  channels: string | undefined,
  options: Omit<LaunchedControllerOptions, "sessionId" | "stateFixture"> = {}
): Promise<LaunchedController> {
  const secrets = await mkdtemp(path.join(os.tmpdir(), "legion-controller-boot-"));
  temporaryPaths.push(secrets);
  const bootFile = path.join(secrets, "LEGION_BOOT_TOKEN");
  await writeFile(bootFile, `${LAUNCH_BOOT_TOKEN}\n`, { mode: 0o600 });
  process.env.LEGION_BOOT_TOKEN_FILE = bootFile;
  if (channels === undefined) delete process.env.LEGION_SLACK_CHANNELS;
  else process.env.LEGION_SLACK_CHANNELS = channels;
  const controller = await launchedController({
    ...options,
    sessionId,
    stateFixture: "state-controller-claim.json",
  });
  delete process.env.LEGION_CONTROLLER_SECRET_FILE;
  delete process.env.LEGION_CONTROLLER_START_MESSAGE;
  return controller;
}

/** What a command's `context.ui.notify` told the operator. */
interface CommandNotice {
  readonly message: string;
  readonly level: "info" | "warning";
}

/** `context` as the host hands it to a command: `isIdle()` answers `idle` (idle unless given),
 * and each notice goes to `notices` when given. */
function commandContext(
  context: SessionContext,
  options: { readonly idle?: boolean; readonly notices?: CommandNotice[] } = {}
): CommandContext {
  const { idle = true, notices } = options;
  return {
    ...context,
    isIdle: () => idle,
    ...(notices === undefined
      ? {}
      : { ui: { notify: (message, level) => notices.push({ message, level }) } }),
  };
}

/** Runs `/legion-controller-start` as Oh My Pi runs a command-line word: with `context` as the
 * session's command context, whose `isIdle()` answers `idle` (idle unless given), and resolves to
 * what it notified. */
async function runStartCommand(
  fixture: { readonly commands: readonly RegisteredCommand[] },
  context: SessionContext,
  options: { readonly idle?: boolean } = {}
): Promise<CommandNotice[]> {
  const command = fixture.commands.find((entry) => entry.name === "legion-controller-start");
  if (command === undefined) throw new Error("controller start command was not registered");
  const notices: CommandNotice[] = [];
  await command.handler("", commandContext(context, { ...options, notices }));
  return notices;
}

/** Starts the operator's controller as `legion controller start` runs it: Oh My Pi's startup
 * (`session_start`, with `context`), then `/legion-controller-start` from its command line, which
 * claims the controller. Resolves to what the command notified. */
async function startOperatorController(
  fixture: {
    readonly handlers: Map<string, Handler>;
    readonly commands: readonly RegisteredCommand[];
  },
  context: SessionContext,
  options: { readonly idle?: boolean } = {}
): Promise<CommandNotice[]> {
  await fixture.handlers.get("session_start")?.({}, context);
  return runStartCommand(fixture, context, options);
}

/** The info `/legion-controller-start` gives when it has nothing to do. */
const NOTHING_TO_DO = {
  message: expect.stringContaining("legion: nothing to do"),
  level: "info",
} as const;

/** The one warning `/legion-controller-start` gives when its claim fails with `error` before the
 * start message is sent. */
const claimRefused = (error: string): CommandNotice => ({
  message: `legion: the controller claim failed: ${error}. Run /legion-claim-controller to claim again; it sends the start message once the claim succeeds.`,
  level: "warning",
});

/** The one warning `/legion-controller-start` gives when its claim fails with `error` after the
 * start message is sent (the role claim, or the controller-topic subscription). */
const claimRefusedAfterSend = (error: string): CommandNotice => ({
  message: `legion: the controller claim failed after the start message was sent: ${error}. The start turn has the controller's registration; run /legion-claim-controller to claim the controller role and its wakes again.`,
  level: "warning",
});

/** The warning a session change's re-claim gives when the daemon refuses its registration with
 * `403 capability revoked`: the session has no controller grant. */
const REGISTRATION_REVOKED_WARNING =
  "legion: re-claiming the controller for this session failed (POST /legion/v1/claims/register failed with 403: capability revoked). Until a re-claim succeeds, controller wakes and merges will not reach this session, and the `legion` tool's set_status and its other operations that call the daemon have no controller grant to mint and fail.";

/** `logger.error` lines while `run` runs, kept off the test's output. */
async function loggedErrors<T>(
  run: () => Promise<T>
): Promise<{ readonly value: T; readonly errors: string[] }> {
  const errors: string[] = [];
  const stopSink = logger.registerLogSink((entry) => {
    if (entry.level === "error") errors.push(entry.message);
  });
  try {
    return { value: await run(), errors };
  } finally {
    stopSink();
  }
}

/** One `logger.warn` line: its message, and the fields it carried. */
interface LoggedWarning {
  readonly message: string;
  readonly context: Record<string, unknown> | undefined;
}

/** `logger.warn` lines while `run` runs, kept off the test's output. */
async function loggedWarnings<T>(
  run: () => Promise<T>
): Promise<{ readonly value: T; readonly warnings: LoggedWarning[] }> {
  const warnings: LoggedWarning[] = [];
  const stopSink = logger.registerLogSink((entry) => {
    if (entry.level === "warn") warnings.push({ message: entry.message, context: entry.context });
  });
  try {
    return { value: await run(), warnings };
  } finally {
    stopSink();
  }
}

/** `startOperatorController` for a claim that is refused: resolves to what the command notified
 * and what was logged. */
async function startRefusedController(
  fixture: Parameters<typeof startOperatorController>[0],
  context: SessionContext
): Promise<{ readonly notices: CommandNotice[]; readonly errors: string[] }> {
  const { value, errors } = await loggedErrors(() => startOperatorController(fixture, context));
  return { notices: value, errors };
}

/**
 * Every topic the session follows now, as `envoy_whoami` reports them (`followed` in
 * `extensions/envoy.ts`). A session holds no NATS subscription per topic any more (INFRA-771):
 * its one consumer relays them all, built from the topics it registered, so what it follows and
 * what its registration carries are the two places a notice lane shows.
 */
async function followedTopics(
  fixture: { readonly tools: readonly RegisteredTool[] },
  context: SessionContext
): Promise<readonly string[]> {
  const whoami = fixture.tools.find((tool) => tool.name === "envoy_whoami");
  if (whoami === undefined) throw new Error("envoy_whoami was not registered");
  const { details } = await whoami.execute("follows", {}, undefined, undefined, context);
  const { topics } = details;
  if (!Array.isArray(topics)) throw new Error("envoy_whoami reported no topics");
  return topics.filter((topic): topic is string => typeof topic === "string");
}

/** The topic list of every call on `path` in `requests`, in order, for `sessionId` when given.
 * One fetch stub serves every session a test launches, so the session is what tells two
 * controllers' registrations apart. */
function interestTopics(
  requests: readonly DaemonRequest[],
  path: "/v1/interests/subscribe" | "/v1/interests/unsubscribe",
  sessionId?: string
): string[][] {
  const lists: string[][] = [];
  for (const request of requests) {
    if (request.path !== path) continue;
    const body = request.body as { readonly session_id?: unknown; readonly topics?: unknown };
    if (sessionId !== undefined && body?.session_id !== sessionId) continue;
    if (!Array.isArray(body?.topics)) continue;
    lists.push(body.topics.filter((topic): topic is string => typeof topic === "string"));
  }
  return lists;
}

/** What the session's newest registration told the listener it follows: the filter its consumer
 * is built from, and so everything that can be delivered to it. `[]` when it registered nothing. */
function registeredTopics(
  requests: readonly DaemonRequest[],
  sessionId?: string
): readonly string[] {
  return interestTopics(requests, "/v1/interests/subscribe", sessionId).at(-1) ?? [];
}

/** The topics of every unregistration the session sent, in order: what it asked the listener to
 * take out of its interest, and so out of its consumer's filter. */
function unregisteredTopics(
  requests: readonly DaemonRequest[],
  sessionId?: string
): readonly string[][] {
  return interestTopics(requests, "/v1/interests/unsubscribe", sessionId);
}

describe.skipIf(skip)("the operator-launched controller (LEGION_CONTROLLER=1)", () => {
  // Oh My Pi holds every send a session_start handler makes and drains them at the end of its
  // startup, and an Envoy card starts its own turn, so a role claim made there would let a card
  // take the first turn: the operator's controller claims nothing until its start command runs.
  test("its startup makes no daemon call and claims no role; /legion-controller-start reads the daemon's project, registers on the claim route with its capability, then claims the controller role, and asks nothing else", async () => {
    const controller = await launchedController({ sessionId: "ses_controller" });
    await controller.handlers.get("session_start")?.({}, controller.context("ses_controller"));

    expect(daemonRequests(controller.requests)).toEqual([]);
    expect(controller.requests.map((request) => request.path)).not.toContain("/v1/roles/set");
    expect(controller.sentUserMessages).toEqual([]);
    // The controller's `legion` tool (the operations of `OPERATIONS.controller` in
    // `src/tools.ts`), registered at startup and answering only once the claim has registered
    // the session.
    expect(controller.tools.map((tool) => tool.name)).toContain("legion");

    expect(await runStartCommand(controller, controller.context("ses_controller"))).toEqual([]);

    // The boot check reads the daemon's project from the health answer and asks for no state
    // (dispatch://INFRA-2694): the whole project body reached the controller's `read_state`
    // alone from here on.
    expect(controller.requests.map((request) => request.path)).toContain("/healthz");
    expect(controller.requests.map((request) => request.path)).not.toContain("/legion/v1/state");
    expect(daemonRequests(controller.requests)).toEqual([
      {
        path: "/legion/v1/claims/register",
        body: {
          bootToken: CONTROLLER_SECRET,
          sessionId: "ses_controller",
          ompSessionFile: "/tmp/ses_controller.jsonl",
          agentId: "ses_controller",
          pluginContract: PLUGIN_CONTRACT,
        },
      },
    ]);
    const paths = controller.requests.map((request) => request.path);
    // The claim names the process making it: the client instance this controller registered
    // under, never a literal id, so a claim another process made under this session id would not
    // match.
    const roleClaimBody = {
      session_id: "ses_controller",
      role: controller.token,
      client_instance_id: registeredClientInstance(controller.requests, "ses_controller"),
    };
    const roleClaim = controller.requests.findIndex(
      (request) =>
        request.path === "/v1/roles/set" &&
        JSON.stringify(request.body) === JSON.stringify(roleClaimBody)
    );
    expect(roleClaim).toBeGreaterThan(paths.indexOf("/legion/v1/claims/register"));
    expect(controller.exits).toEqual([]);
  });

  // Contract entry 20261125170509: a controller registration that names the session this one replaces (the
  // controller session the daemon forgot) has the role claim name it as `previous_session_id`,
  // so the listener hands that session's unread messages to this one.
  test("/legion-controller-start whose registration replaces a session names it as the role claim's previous_session_id", async () => {
    let answer: Record<string, unknown> | undefined;
    const controller = await launchedController({
      sessionId: "ses_controller_after",
      register: () => (answer === undefined ? undefined : Response.json(answer)),
    });
    answer = { ...controller.registration, replaces: "ses_controller_before" };
    const context = controller.context("ses_controller_after");
    await controller.handlers.get("session_start")?.({}, context);
    expect(await runStartCommand(controller, context)).toEqual([]);

    const roleClaims = controller.requests.filter(
      (request) =>
        request.path === "/v1/roles/set" &&
        typeof request.body === "object" &&
        request.body !== null &&
        "role" in request.body &&
        request.body.role === controller.token
    );
    expect(roleClaims.map((request) => request.body)).toEqual([
      {
        session_id: "ses_controller_after",
        role: controller.token,
        previous_session_id: "ses_controller_before",
        client_instance_id: registeredClientInstance(controller.requests, "ses_controller_after"),
      },
    ]);
    expect(controller.exits).toEqual([]);
  });

  // LEGION-392's race: Oh My Pi's own positional-argument first message can lose the session's one
  // first-turn slot to an Envoy notice. The start command's claim sends the start message once the
  // registration is in, right before the role claim, so neither the role's lane nor the controller
  // topic can deliver anything ahead of it: a card the listener forwards as soon as it records the
  // role can reach the session before the role claim's answer does, and a notice on the controller
  // topic reaches the session once the registration naming that topic builds its consumer. The
  // startup-turn mark is set sent right before the send.
  test("/legion-controller-start sends LEGION_CONTROLLER_START_MESSAGE once, after the registration and before the role claim and the controller topic's registration, marking the start turn sent before it", async () => {
    const topic = "notifications.legion.omp.controller";
    const message = "Legion controller start: follow skill://legion-controller's start procedure";
    const sentAtRegister: string[][] = [];
    const sentAtRoleClaim: string[][] = [];
    /** What had been sent, and the startup-turn mark, at each registration carrying the topic. */
    const atTopicRegistration: { sent: string[]; mark: unknown }[] = [];
    const controller = await launchedController({
      sessionId: "ses_controller_start",
      startMessage: message,
      onRequest: (path) => {
        if (path === "/legion/v1/claims/register") {
          sentAtRegister.push([...controller.sentUserMessages]);
        }
        if (path === "/v1/roles/set") sentAtRoleClaim.push([...controller.sentUserMessages]);
        // The request is recorded before this runs, so the newest registration is this one.
        if (
          path === "/v1/interests/subscribe" &&
          registeredTopics(controller.requests).includes(topic)
        ) {
          atTopicRegistration.push({
            sent: [...controller.sentUserMessages],
            mark: envoyPluginInterface().startupTurn,
          });
        }
      },
    });
    const context = controller.context("ses_controller_start");
    await controller.handlers.get("session_start")?.({}, context);
    expect(controller.sentUserMessages).toEqual([]);
    expect(atTopicRegistration).toEqual([]);

    // The mark reads this process's clock, which the row holds still for the command's run.
    const sentAt = Date.UTC(2026, 10, 14, 9, 30);
    setSystemTime(new Date(sentAt));
    try {
      expect(await runStartCommand(controller, context)).toEqual([]);
    } finally {
      setSystemTime();
    }

    expect(sentAtRegister).toEqual([[]]);
    expect(sentAtRoleClaim).toEqual([[message]]);
    expect(atTopicRegistration).toEqual([
      { sent: [message], mark: { session: "ses_controller_start", sentAt: expect.any(Number) } },
    ]);
    // The topic is the session's to be delivered on from that registration: it follows it, and
    // the listener's record of it — the consumer's filter — names it.
    expect(await followedTopics(controller, context)).toContain(topic);
    expect(registeredTopics(controller.requests, "ses_controller_start")).toContain(topic);
    expect(controller.sentUserMessages).toEqual([message]);
    expect(controller.sentUserMessageOptions).toEqual([undefined]);
    expect(envoyPluginInterface().startupTurn).toEqual({
      session: "ses_controller_start",
      sentAt,
    });

    // A second run finds the claim done: it says so, and neither claims nor sends again.
    const registrations = controller.requests.filter(
      (request) => request.path === "/legion/v1/claims/register"
    ).length;
    expect(await runStartCommand(controller, context)).toEqual([NOTHING_TO_DO]);
    expect(controller.sentUserMessages).toEqual([message]);
    expect(
      controller.requests.filter((request) => request.path === "/legion/v1/claims/register")
    ).toHaveLength(registrations);
  });

  // Oh My Pi reads the terminal while the start command's claim runs, so the operator can run the
  // command again (it is in the command list) while its registration is still in flight. Each
  // registration replaces the secret the daemon holds for the controller (api/controller.go
  // registerController), so a second claim racing the first leaves the session holding whichever
  // secret its last-finishing claim got: when that is the first registration's, every controller
  // grant (set_status) is refused 403 until a re-claim. The command awaits a claim already in
  // flight and then decides again, so the second run registers nothing and has nothing to do.
  test("/legion-controller-start run again while the start command's claim is in flight registers once and says nothing to do", async () => {
    const held = Promise.withResolvers<void>();
    const firstRegistration = Promise.withResolvers<void>();
    let registrations = 0;
    const controller = await launchedController({
      sessionId: "ses_controller_start_twice",
      register: async () => {
        registrations += 1;
        firstRegistration.resolve();
        await held.promise;
        return undefined;
      },
    });
    const context = controller.context("ses_controller_start_twice");
    await controller.handlers.get("session_start")?.({}, context);

    const first = runStartCommand(controller, context);
    await firstRegistration.promise;
    const second = runStartCommand(controller, context);
    held.resolve();

    expect(await first).toEqual([]);
    expect(await second).toEqual([
      {
        message: "legion: waiting for the controller claim already running to finish.",
        level: "info",
      },
      NOTHING_TO_DO,
    ]);
    expect(registrations).toBe(1);
    expect(controller.sentUserMessages).toEqual([
      "Legion controller start: follow skill://legion-controller",
    ]);
  });

  // The same race through the manual claim: /legion-claim-controller typed while the start
  // command's registration is in flight waits for that claim, then registers again, so the two
  // registrations never overlap and the session ends holding the one the daemon issued last. The
  // daemon client sets no request timeout, so the wait is told to the operator, once.
  test("/legion-claim-controller typed during the start command's claim says it waits, and registers only after that claim ends", async () => {
    const held = Promise.withResolvers<void>();
    const firstRegistration = Promise.withResolvers<void>();
    let registrations = 0;
    let inFlight = 0;
    let mostInFlight = 0;
    const controller = await launchedController({
      sessionId: "ses_controller_claim_during_start",
      register: async () => {
        registrations += 1;
        inFlight += 1;
        mostInFlight = Math.max(mostInFlight, inFlight);
        firstRegistration.resolve();
        if (registrations === 1) await held.promise;
        inFlight -= 1;
        return undefined;
      },
    });
    const context = controller.context("ses_controller_claim_during_start");
    await controller.handlers.get("session_start")?.({}, context);
    const claimCommand = controller.commands.find(
      (command) => command.name === "legion-claim-controller"
    );
    if (claimCommand === undefined) throw new Error("controller claim command was not registered");

    const start = runStartCommand(controller, context);
    await firstRegistration.promise;
    const manualNotices: CommandNotice[] = [];
    const manual = claimCommand.handler("", commandContext(context, { notices: manualNotices }));
    const waiting: CommandNotice = {
      message: "legion: waiting for the controller claim already running to finish.",
      level: "info",
    };
    expect(manualNotices).toEqual([waiting]);
    // The proposition is an absence: the manual claim does not reach its own registration while
    // the first is held. An unserialised claim reaches it within a few event-loop turns (its
    // transcript write, the state read), so the held registration is released only after those
    // turns have run; no real clock is involved.
    for (let turn = 0; turn < 50; turn += 1) {
      const nextTurn = Promise.withResolvers<void>();
      setImmediate(nextTurn.resolve);
      await nextTurn.promise;
    }
    held.resolve();
    expect(await start).toEqual([]);
    await manual;
    expect(manualNotices).toEqual([waiting]);

    expect(registrations).toBe(2);
    expect(mostInFlight).toBe(1);
    expect(controller.sentUserMessages).toEqual([
      "Legion controller start: follow skill://legion-controller",
    ]);
  });

  // The start message is read and validated before anything that mutates daemon-side state
  // (registerController, which replaces the running controller's session; claimEnvoyRole, which
  // takes its role): a missing value refuses here, leaving the previous controller, if any, still
  // running and still registered.
  test("a launched claim with LEGION_CONTROLLER_START_MESSAGE unset warns and makes no /legion/v1/claims/register request", async () => {
    const controller = await launchedController({ sessionId: "ses_controller_no_start_message" });
    delete process.env.LEGION_CONTROLLER_START_MESSAGE;

    const { notices } = await startRefusedController(
      controller,
      controller.context("ses_controller_no_start_message")
    );

    expect(notices).toEqual([
      claimRefused("LEGION_CONTROLLER_START_MESSAGE is required for Legion"),
    ]);
    expect(
      controller.requests.filter((request) => request.path === "/legion/v1/claims/register")
    ).toEqual([]);
    expect(controller.sentUserMessages).toEqual([]);
  });

  // The daemon's refusal reaches the operator as one warning naming it and the command that claims
  // again; that command sends the start message once its claim succeeds.
  test("a refused registration warns naming the daemon's refusal and /legion-claim-controller, sends nothing, and /legion-claim-controller then claims and sends the start message once", async () => {
    let refuse = true;
    const controller = await launchedController({
      sessionId: "ses_controller_refused",
      register: () =>
        refuse ? Response.json({ error: "capability revoked" }, { status: 403 }) : undefined,
    });
    const { notices, errors } = await startRefusedController(
      controller,
      controller.context("ses_controller_refused")
    );

    expect(notices).toEqual([
      claimRefused("POST /legion/v1/claims/register failed with 403: capability revoked"),
    ]);
    expect(errors).toContain(
      "[legion] the controller claim failed: POST /legion/v1/claims/register failed with 403: capability revoked"
    );
    expect(controller.sentUserMessages).toEqual([]);
    expect(controller.requests.map((request) => request.path)).not.toContain("/v1/roles/set");
    expect(envoyPluginInterface().startupTurn).toBeUndefined();

    refuse = false;
    const claimCommand = controller.commands.find(
      (command) => command.name === "legion-claim-controller"
    );
    if (claimCommand === undefined) throw new Error("controller claim command was not registered");
    await claimCommand.handler("", commandContext(controller.context("ses_controller_refused")));
    await claimCommand.handler("", commandContext(controller.context("ses_controller_refused")));

    expect(controller.sentUserMessages).toEqual([
      "Legion controller start: follow skill://legion-controller",
    ]);
    expect(envoyPluginInterface().startupTurn).toEqual({
      session: "ses_controller_refused",
      sentAt: expect.any(Number),
    });
  });

  // The start message goes out once per process: a claim that throws after the start is sent
  // (here, the controller topic's registration) says so, and a retried claim sends nothing more.
  // The registration is the subscription: a session takes every topic it follows from the one
  // consumer the listener builds for it out of the topics it registered (INFRA-771), so a
  // listener that refuses the registration carrying the topic is what makes the subscribe throw.
  // A failed dial is not: envoy.ts retries it quietly in the background, and nothing of it
  // reaches subscribeNotice.
  test("a start command whose controller-topic subscribe throws after the send warns that the start message was sent, and a retried claim registers the topic and sends one start message in total", async () => {
    const topic = "notifications.legion.omp.controller";
    // The listener refuses the first registration that carries the topic, and takes the next. A
    // 409 is the client's one-shot refusal; it retries a 5xx once, which would hide the failure.
    let refused = false;
    const controller = await launchedController({
      sessionId: "ses_controller_subscribe_retry",
      answer: (path) => {
        // The request is recorded before this runs, so the newest registration is this one.
        if (refused || path !== "/v1/interests/subscribe") return;
        if (!registeredTopics(controller.requests).includes(topic)) return;
        refused = true;
        return Response.json({ error: "this registration was not requested" }, { status: 409 });
      },
    });

    const context = controller.context("ses_controller_subscribe_retry");
    const { notices } = await startRefusedController(controller, context);
    expect(notices).toEqual([claimRefusedAfterSend("this registration was not requested")]);
    // The start was sent before the role claim, which went through; then the subscribe threw.
    expect(controller.sentUserMessages).toEqual([
      "Legion controller start: follow skill://legion-controller",
    ]);
    expect(envoyPluginInterface().startupTurn).toEqual({
      session: "ses_controller_subscribe_retry",
      sentAt: expect.any(Number),
    });
    // Nothing of the refused subscription is left behind: the session does not follow a topic
    // the listener never took, so no consumer of its would carry it.
    expect(await followedTopics(controller, context)).not.toContain(topic);

    // Retried in the same session and process: /legion-claim-controller re-enters claim()
    // directly, as a lost-claim recovery would.
    const claimCommand = controller.commands.find(
      (command) => command.name === "legion-claim-controller"
    );
    if (claimCommand === undefined) throw new Error("controller claim command was not registered");
    const requestsBeforeRetry = controller.requests.length;
    await claimCommand.handler("", commandContext(context));

    // This time the registration lands, so the topic is in the filter the listener builds the
    // session's consumer from, and the session follows it.
    expect(await followedTopics(controller, context)).toContain(topic);
    expect(
      registeredTopics(
        controller.requests.slice(requestsBeforeRetry),
        "ses_controller_subscribe_retry"
      )
    ).toContain(topic);
    expect(controller.sentUserMessages).toEqual([
      "Legion controller start: follow skill://legion-controller",
    ]);
  });

  // The start turn calls the `legion` tool (read_state, set_status) as soon as it runs, which is
  // before the role claim answers: the session is the controller to the tool from its
  // registration on. A role claim refused after the send leaves the start turn that registration,
  // and the operator is told the start message went out; /legion-claim-controller then claims the
  // role again and sends nothing more, and the start command, run again before that, claims nothing.
  test("a role claim refused after the send leaves the start turn's legion tool minting with the registration's secret, warns that the start message was sent, and /legion-claim-controller claims again and sends nothing more", async () => {
    const roleClaimReached = Promise.withResolvers<void>();
    const roleClaimHeld = Promise.withResolvers<void>();
    let refuseRole = true;
    const controller = await launchedController({
      sessionId: "ses_controller_role_refused",
      roleClaim: async () => {
        if (!refuseRole) return undefined;
        roleClaimReached.resolve();
        await roleClaimHeld.promise;
        return Response.json({ error: "role claims are closed" }, { status: 403 });
      },
    });
    const context = controller.context("ses_controller_role_refused");
    const started = startRefusedController(controller, context);
    await roleClaimReached.promise;
    expect(controller.sentUserMessages).toEqual([
      "Legion controller start: follow skill://legion-controller",
    ]);

    // The start turn's calls, made while the role claim is still unanswered.
    const legion = controller.tools.find((tool) => tool.name === "legion");
    if (legion === undefined) throw new Error("the controller's legion tool was not registered");
    const requestsBeforeTool = controller.requests.length;
    await expect(
      legion.execute("start-turn-state", { op: "read_state" }, undefined, undefined, context)
    ).resolves.toMatchObject({
      content: [{ type: "text", text: expect.stringContaining("project OMP") }],
    });
    await expect(
      legion.execute(
        "start-turn-status",
        { op: "set_status", issue: "REPO-42", status: "todo", sequence: 17 },
        undefined,
        undefined,
        context
      )
    ).resolves.toEqual({ content: [{ type: "text", text: "{}" }], details: {} });
    expect(daemonRequests(controller.requests.slice(requestsBeforeTool))).toEqual([
      { path: "/legion/v1/state", body: undefined },
      {
        path: "/legion/v1/grants",
        body: { sessionId: "ses_controller_role_refused", secret: controller.registration.secret },
      },
      {
        path: "/legion/v1/issues/status",
        body: {
          grantId: "controller-grant-1",
          issue: "REPO-42",
          status: "todo",
          expectedSequence: 17,
        },
      },
    ]);

    roleClaimHeld.resolve();
    const { notices } = await started;
    expect(notices).toEqual([claimRefusedAfterSend("role claims are closed")]);
    // Still registered once the claim has failed.
    await expect(
      legion.execute("after-refusal-state", { op: "read_state" }, undefined, undefined, context)
    ).resolves.toMatchObject({
      content: [{ type: "text", text: expect.stringContaining("project OMP") }],
    });

    const registrations = () =>
      controller.requests.filter((request) => request.path === "/legion/v1/claims/register");
    expect(registrations()).toHaveLength(1);
    // The start command run again claims nothing: the start message is out, and the claim that
    // finishes it is /legion-claim-controller.
    expect(await runStartCommand(controller, context)).toEqual([
      {
        message:
          "legion: this process already sent the start message, but its controller claim did not finish; run /legion-claim-controller to claim the controller role and its wakes again.",
        level: "warning",
      },
    ]);
    expect(registrations()).toHaveLength(1);

    refuseRole = false;
    const claimCommand = controller.commands.find(
      (command) => command.name === "legion-claim-controller"
    );
    if (claimCommand === undefined) throw new Error("controller claim command was not registered");
    await claimCommand.handler("", commandContext(context));

    expect(registrations()).toHaveLength(2);
    expect(controller.holder()).toBe("ses_controller_role_refused");
    expect(await followedTopics(controller, context)).toContain(
      "notifications.legion.omp.controller"
    );
    expect(registeredTopics(controller.requests, "ses_controller_role_refused")).toContain(
      "notifications.legion.omp.controller"
    );
    expect(controller.sentUserMessages).toEqual([
      "Legion controller start: follow skill://legion-controller",
    ]);
    expect(await runStartCommand(controller, context)).toEqual([NOTHING_TO_DO]);
  });

  // Reading LEGION_CONTROLLER_START_MESSAGE is gated on the operator-launched controller (a
  // `legion controller start` launch, never a hand-started takeover), checked on a process that has
  // made no prior claim at all: `startMessageSent` alone would not catch a dropped gate here, since
  // it starts `false` the same way a genuine first launch does.
  test("a hand-started takeover with no prior claim in this process sends no start message of its own", async () => {
    const controller = await launchedController({ sessionId: "ses_controller_takeover_only" });
    // No session_start: this process's controllerSession has made no claim yet. A hand-started
    // takeover carries no controller marker.
    delete process.env.LEGION_CONTROLLER;
    delete process.env.LEGION_ROLE;
    delete process.env.LEGION_CONTROLLER_START_MESSAGE;
    const claimCommand = controller.commands.find(
      (command) => command.name === "legion-claim-controller"
    );
    if (claimCommand === undefined) throw new Error("controller claim command was not registered");
    await claimCommand.handler(
      "",
      commandContext(controller.context("ses_controller_takeover_only"))
    );

    expect(controller.sentUserMessages).toEqual([]);
    // Nor does the start command run there: this process claims no controller from it.
    expect(
      await runStartCommand(controller, controller.context("ses_controller_takeover_only"))
    ).toEqual([NOTHING_TO_DO]);
    expect(controller.sentUserMessages).toEqual([]);
  });

  test("a hand-started takeover sends no start message of its own: the operator's own session speaks for itself", async () => {
    const controller = await launchedController({ sessionId: "ses_controller_takeover_pane" });
    await startOperatorController(controller, controller.context("ses_controller_takeover_pane"));
    delete process.env.LEGION_CONTROLLER;
    delete process.env.LEGION_ROLE;
    const claimCommand = controller.commands.find(
      (command) => command.name === "legion-claim-controller"
    );
    if (claimCommand === undefined) throw new Error("controller claim command was not registered");
    await claimCommand.handler(
      "",
      commandContext(controller.context("ses_controller_takeover_hand"))
    );
    expect(
      await runStartCommand(controller, controller.context("ses_controller_takeover_hand"))
    ).toEqual([NOTHING_TO_DO]);

    // One send, from the fresh launch's start command; the hand-started takeover added none.
    expect(controller.sentUserMessages).toEqual([
      "Legion controller start: follow skill://legion-controller",
    ]);
  });

  test("a session switch (/new, /resume) does not resend the start message: only a fresh process launch does", async () => {
    const controller = await launchedController({ sessionId: "ses_controller_switch_before" });
    await startOperatorController(controller, controller.context("ses_controller_switch_before"));
    await controller.handlers.get("session_switch")?.(
      {},
      controller.context("ses_controller_switch_after", "/tmp/ses_controller_switch_after.jsonl")
    );
    expect(
      await runStartCommand(controller, controller.context("ses_controller_switch_after"))
    ).toEqual([NOTHING_TO_DO]);

    expect(controller.sentUserMessages).toEqual([
      "Legion controller start: follow skill://legion-controller",
    ]);
  });

  // A re-claim after a session change registers the new session before it claims the role, so a
  // role claim refused there leaves that session registered: the warning says its `legion` tool
  // still mints, and the next navigation, though it changes nothing, claims again, since the last
  // claim did not finish. The warning goes to the host's widget, which Oh My Pi's `/new` keeps
  // when it resets the transcript after its session_switch handlers return (a notice shown while
  // the handler ran would be wiped), and the next claim, which succeeds, takes it down.
  test("a re-claim after a session change refused at the role claim warns that the session keeps its registration, and the next navigation claims again", async () => {
    let refuseRole = false;
    const controller = await launchedController({
      sessionId: "ses_controller_reclaim_before",
      roleClaim: () =>
        refuseRole
          ? Response.json({ error: "role claims are closed" }, { status: 403 })
          : undefined,
    });
    await startOperatorController(controller, controller.context("ses_controller_reclaim_before"));
    const notices: CommandNotice[] = [];
    const after: SessionContext = {
      ...controller.context("ses_controller_reclaim_after"),
      ui: { notify: (message, level) => notices.push({ message, level }), setWidget: recordWidget },
    };
    const registrations = () =>
      controller.requests.filter((request) => request.path === "/legion/v1/claims/register");

    refuseRole = true;
    await controller.handlers.get("session_switch")?.({}, after);

    expect(widgetCalls).toEqual([
      {
        key: "legion-controller-claim",
        lines: [
          "legion: re-claiming the controller for this session failed (role claims are closed). The session keeps its controller registration, so the `legion` tool's set_status still works, but until a re-claim succeeds controller wakes and merges will not reach this session.",
        ],
      },
    ]);
    expect(notices).toEqual([]);
    expect(scheduledTimeouts).toEqual([]);
    const legion = controller.tools.find((tool) => tool.name === "legion");
    if (legion === undefined) throw new Error("the controller's legion tool was not registered");
    await expect(
      legion.execute("after-switch-state", { op: "read_state" }, undefined, undefined, after)
    ).resolves.toMatchObject({
      content: [{ type: "text", text: expect.stringContaining("project OMP") }],
    });
    expect(registrations()).toHaveLength(2);

    refuseRole = false;
    await controller.handlers.get("session_tree")?.({}, after);

    expect(registrations()).toHaveLength(3);
    expect(controller.holder()).toBe("ses_controller_reclaim_after");
    expect(notices).toEqual([]);
    expect(widgetCalls.slice(1)).toEqual([{ key: "legion-controller-claim", lines: undefined }]);
    expect(controller.sentUserMessages).toEqual([
      "Legion controller start: follow skill://legion-controller",
    ]);
  });

  // A re-claim refused at its registration (a later `legion controller start` revoked the
  // capability) registered nothing, though the session id is still the one the last claim
  // registered: the warning says the session has no controller grant, not that it keeps a
  // registration. It too goes to the host's widget.
  test("a re-claim refused at its registration warns without saying the session keeps its registration, even for the session last registered", async () => {
    let refuseRegister = false;
    const controller = await launchedController({
      sessionId: "ses_controller_reclaim_revoked",
      register: () =>
        refuseRegister
          ? Response.json({ error: "capability revoked" }, { status: 403 })
          : undefined,
    });
    await startOperatorController(controller, controller.context("ses_controller_reclaim_revoked"));
    const notices: CommandNotice[] = [];
    // The same session id on a moved transcript, so the navigation claims again.
    const moved: SessionContext = {
      ...controller.context("ses_controller_reclaim_revoked", "/tmp/moved/revoked.jsonl"),
      ui: { notify: (message, level) => notices.push({ message, level }), setWidget: recordWidget },
    };
    const roleClaims = () =>
      controller.requests.filter((request) => request.path === "/v1/roles/set").length;
    const roleClaimsBefore = roleClaims();

    refuseRegister = true;
    await controller.handlers.get("session_tree")?.({}, moved);

    expect(widgetCalls).toEqual([
      {
        key: "legion-controller-claim",
        lines: [REGISTRATION_REVOKED_WARNING],
      },
    ]);
    expect(notices).toEqual([]);
    expect(scheduledTimeouts).toEqual([]);
    expect(roleClaims()).toBe(roleClaimsBefore);
  });

  // A re-claim refused for a new session shows its widget for that session. A `/resume` back to
  // the session the daemon still holds as the controller needs no claim, and that widget, which
  // says wakes and set_status fail, is not about the working session: the switch takes it down.
  test("a re-claim widget shown for a new session comes down when the operator switches back to the registered session", async () => {
    let refuseRegister = false;
    const registered = "ses_controller_widget_resume";
    const controller = await launchedController({
      sessionId: registered,
      register: () =>
        refuseRegister
          ? Response.json({ error: "daemon unavailable" }, { status: 503 })
          : undefined,
    });
    await startOperatorController(controller, controller.context(registered));
    const fresh: SessionContext = {
      ...controller.context("ses_controller_widget_new", "/tmp/ses_controller_widget_new.jsonl"),
      ui: { notify: () => undefined, setWidget: recordWidget },
    };
    refuseRegister = true;
    await controller.handlers.get("session_switch")?.({ reason: "new" }, fresh);
    expect(widgetCalls).toHaveLength(1);
    expect(widgetCalls[0]?.lines?.[0]).toContain(
      "re-claiming the controller for this session failed"
    );

    const back: SessionContext = {
      ...controller.context(registered),
      ui: { notify: () => undefined, setWidget: recordWidget },
    };
    await controller.handlers.get("session_switch")?.({ reason: "resume" }, back);

    expect(widgetCalls.slice(1)).toEqual([{ key: "legion-controller-claim", lines: undefined }]);
  });

  // The widget stays up until the operator moves on: the session's next run takes it down. The
  // run of the start message that session's claim sent does not, since it may begin after the
  // widget went up (here it does), and neither does a `task` subagent's run.
  test("a re-claim's widget comes down at the session's next run, not at its start turn's run or a subagent's", async () => {
    let refuseRegister = false;
    const session = "ses_controller_widget_cleared";
    const controller = await launchedController({
      sessionId: session,
      register: () =>
        refuseRegister
          ? Response.json({ error: "capability revoked" }, { status: 403 })
          : undefined,
    });
    await startOperatorController(controller, controller.context(session));
    refuseRegister = true;
    await controller.handlers.get("session_tree")?.(
      {},
      controller.context(session, "/tmp/moved/widget-cleared.jsonl")
    );
    expect(widgetCalls).toEqual([
      { key: "legion-controller-claim", lines: [REGISTRATION_REVOKED_WARNING] },
    ]);

    await controller.handlers.get("agent_start")?.({}, controller.context("ses_task_subagent"));
    // The start message's own run, which the start command's claim sent before the widget went up.
    await controller.handlers.get("agent_start")?.({}, controller.context(session));
    expect(widgetCalls).toHaveLength(1);

    await controller.handlers.get("agent_start")?.({}, controller.context(session));
    expect(widgetCalls.slice(1)).toEqual([{ key: "legion-controller-claim", lines: undefined }]);
    await controller.handlers.get("agent_start")?.({}, controller.context(session));
    expect(widgetCalls).toHaveLength(2);
  });

  // A host whose context has no widget: the re-claim's outcome comes as a notice from the
  // context's timer once the handler has returned, after an unfocused `/new`'s transcript reset.
  test("a host with no widget shows the re-claim's refusal from its timer once the handler has returned", async () => {
    let refuseRegister = false;
    const session = "ses_controller_reclaim_no_widget";
    const controller = await launchedController({
      sessionId: session,
      register: () =>
        refuseRegister
          ? Response.json({ error: "capability revoked" }, { status: 403 })
          : undefined,
    });
    await startOperatorController(controller, controller.context(session));
    const notices: CommandNotice[] = [];
    const moved: SessionContext = {
      ...controller.context(session, "/tmp/moved/no-widget.jsonl"),
      ui: { notify: (message, level) => notices.push({ message, level }) },
    };

    refuseRegister = true;
    await controller.handlers.get("session_tree")?.({}, moved);

    expect(notices).toEqual([]);
    await runScheduledTimeouts();
    expect(notices).toEqual([{ message: REGISTRATION_REVOKED_WARNING, level: "warning" }]);
    expect(widgetCalls).toEqual([]);
  });

  // The operator's own first turn started before the command ran: that run's one `agent_start` has
  // fired, clearing the unsent mark `session_start` set (a `task` subagent's run leaves it), and the
  // follow-up runs inside it (Oh My Pi drains follow-ups in the same run), so no later
  // `agent_start` would clear a mark. None is set.
  test("the start command run while the operator's own first turn runs queues the start message behind it as a follow-up and leaves no startup-turn mark", async () => {
    const controller = await launchedController({ sessionId: "ses_controller_typed_first" });
    const context = controller.context("ses_controller_typed_first");
    await controller.handlers.get("session_start")?.({}, context);
    const unsent = { session: "ses_controller_typed_first", sentAt: undefined };
    expect(envoyPluginInterface().startupTurn).toEqual(unsent);
    await controller.handlers.get("agent_start")?.({}, controller.context("ses_task_subagent"));
    expect(envoyPluginInterface().startupTurn).toEqual(unsent);
    await controller.handlers.get("agent_start")?.({}, context);
    expect(envoyPluginInterface().startupTurn).toBeUndefined();

    expect(await runStartCommand(controller, context, { idle: false })).toEqual([]);

    expect(controller.sentUserMessages).toEqual([
      "Legion controller start: follow skill://legion-controller",
    ]);
    expect(controller.sentUserMessageOptions).toEqual([{ deliverAs: "followUp" }]);
    expect(envoyPluginInterface().startupTurn).toBeUndefined();
  });

  // A `/new` behind a start claim that hangs at its registration: Oh My Pi's `/new` waits on its
  // session_switch handlers, so the re-claim queued behind that claim holds the `/new` until the
  // claim ends. The re-claim says it is waiting at once, through the context's own `ui.notify`,
  // while the registration is still held: nothing scheduled has run, nor need it.
  test("a session switch behind a start claim held at its registration says at once that it waits for that claim", async () => {
    const before = "ses_controller_before_hung";
    const after = "ses_controller_after_hung";
    let current = before;
    const firstRegistration = Promise.withResolvers<void>();
    const held = Promise.withResolvers<void>();
    let registrations = 0;
    const controller = await launchedController({
      sessionId: before,
      register: async () => {
        registrations += 1;
        if (registrations === 1) {
          firstRegistration.resolve();
          await held.promise;
        }
        return undefined;
      },
    });
    const base = controller.context(before);
    const context: SessionContext = {
      ...base,
      sessionManager: { ...base.sessionManager, getSessionId: () => current },
    };
    await controller.handlers.get("session_start")?.({}, context);
    const started = loggedErrors(() => runStartCommand(controller, context));
    await firstRegistration.promise;

    current = after;
    const switchNotices: CommandNotice[] = [];
    const waited = Promise.withResolvers<void>();
    const switchContext: SessionContext = {
      ...controller.context(after),
      ui: {
        notify: (message, level) => {
          switchNotices.push({ message, level });
          waited.resolve();
        },
        setWidget: recordWidget,
      },
    };
    const switched = controller.handlers.get("session_switch")?.({}, switchContext);
    await waited.promise;

    expect(switchNotices).toEqual([
      {
        message: "legion: waiting for the controller claim already running to finish.",
        level: "info",
      },
    ]);
    expect(registrations).toBe(1);
    expect(scheduledTimeouts).toEqual([]);
    expect(widgetCalls).toEqual([]);

    held.resolve();
    await started;
    await switched;
    expect(registrations).toBe(2);
  });

  // A `/new` while the command's claim runs: the claim registered the replaced session, and the
  // start message sent there would mark a session Envoy holds no role claim for, the role claim
  // for it would fail, and the warning would say the start message was sent. The claim stops at its
  // registration instead, sending nothing and saying nothing, and the session change's re-claim
  // registers the new session, sends the one start message there, marking it, and says the claim
  // moved to the new session. It says so in the host's widget: Oh My Pi's `/new` resets the
  // transcript after its session_switch handlers return, which wipes a notice shown before (the
  // start claim ends while the handler still waits behind it), and keeps the widget. The start
  // turn's own run leaves the widget up.
  test("a /new during the start command's claim sends nothing from that claim, and the session change's re-claim registers the new session, sends the one start message there, and says so where the /new's reset leaves it", async () => {
    const before = "ses_controller_before_new";
    const after = "ses_controller_after_new";
    const message = "Legion controller start: follow skill://legion-controller";
    let current = before;
    const firstRegistration = Promise.withResolvers<void>();
    const held = Promise.withResolvers<void>();
    const sentAtRegister: {
      session: string;
      sent: string[];
      mark: EnvoyPluginInterface["startupTurn"];
    }[] = [];
    const controller = await launchedController({
      sessionId: before,
      register: async (body) => {
        sentAtRegister.push({
          session: String(body.sessionId),
          sent: [...controller.sentUserMessages],
          mark: envoyPluginInterface().startupTurn,
        });
        if (sentAtRegister.length === 1) {
          firstRegistration.resolve();
          await held.promise;
        }
        return undefined;
      },
    });
    const base = controller.context(before);
    const context: SessionContext = {
      ...base,
      sessionManager: { ...base.sessionManager, getSessionId: () => current },
    };
    await controller.handlers.get("session_start")?.({}, context);

    const started = loggedErrors(() => runStartCommand(controller, context));
    await firstRegistration.promise;
    // The `/new`: the session changes in place, and its session_switch re-claims. The start
    // claim's registration is released only once the re-claim has said it waits behind it.
    current = after;
    const switchNotices: CommandNotice[] = [];
    const waited = Promise.withResolvers<void>();
    const switchContext: SessionContext = {
      ...controller.context(after),
      ui: {
        notify: (notice, level) => {
          switchNotices.push({ message: notice, level });
          waited.resolve();
        },
        setWidget: recordWidget,
      },
    };
    const switched = controller.handlers.get("session_switch")?.({}, switchContext);
    await waited.promise;
    held.resolve();
    const { value: notices, errors } = await started;
    await switched;

    expect(notices).toEqual([]);
    expect(errors).toEqual([]);
    expect(switchNotices).toEqual([
      {
        message: "legion: waiting for the controller claim already running to finish.",
        level: "info",
      },
    ]);
    expect(widgetCalls).toEqual([
      {
        key: "legion-controller-claim",
        lines: [
          "legion: the session changed while the controller claim ran; the claim for the new session follows and sends the start message there.",
        ],
      },
    ]);
    expect(scheduledTimeouts).toEqual([]);
    // The start claim registered the replaced session and sent nothing, and its unsent mark from
    // session_start is gone by the re-claim, which registered the new one, then sent the start
    // message into it.
    expect(sentAtRegister).toEqual([
      { session: before, sent: [], mark: { session: before, sentAt: undefined } },
      { session: after, sent: [], mark: undefined },
    ]);
    expect(controller.sentUserMessages).toEqual([message]);
    expect(envoyPluginInterface().startupTurn).toEqual({
      session: after,
      sentAt: expect.any(Number),
    });
    expect(controller.holder()).toBe(after);
    expect(await runStartCommand(controller, controller.context(after))).toEqual([NOTHING_TO_DO]);
    await controller.handlers.get("agent_start")?.({}, controller.context(after));
    expect(envoyPluginInterface().startupTurn).toBeUndefined();
    expect(widgetCalls).toHaveLength(1);
  });

  test("the session's first run clears the startup-turn mark; a run in another session (a task subagent) leaves it", async () => {
    const controller = await launchedController({ sessionId: "ses_controller_first_run" });
    await startOperatorController(controller, controller.context("ses_controller_first_run"));
    const sent = envoyPluginInterface().startupTurn;
    expect(sent?.session).toBe("ses_controller_first_run");

    await controller.handlers.get("agent_start")?.({}, controller.context("ses_task_subagent"));
    expect(envoyPluginInterface().startupTurn).toEqual(sent);

    await controller.handlers.get("agent_start")?.(
      {},
      controller.context("ses_controller_first_run")
    );
    expect(envoyPluginInterface().startupTurn).toBeUndefined();
  });

  test("the session's shutdown clears the startup-turn mark", async () => {
    const controller = await launchedController({ sessionId: "ses_controller_shutdown" });
    await startOperatorController(controller, controller.context("ses_controller_shutdown"));
    expect(envoyPluginInterface().startupTurn?.session).toBe("ses_controller_shutdown");

    await controller.handlers.get("session_shutdown")?.(
      {},
      controller.context("ses_controller_shutdown")
    );

    expect(envoyPluginInterface().startupTurn).toBeUndefined();
  });

  // The host rejects a start it fails to send (a prompt it drops before dispatch, or refuses): no
  // run starts, so no `agent_start` clears the mark the send set, and every check pi-envoy makes
  // would hold the session's startup cards until that sent mark's 30 s cap. Cleared, the mark
  // holds no later check; a check that read it before the rejection and held the cards it saw
  // reads the mark again at most `STARTUP_TURN_POLL_MS` (1 s) later (pi-envoy's
  // `src/card-wake.ts`), finds it gone and wakes for them: clearing the mark schedules no check.
  test("a start message whose send the host fails clears the startup-turn mark the send set", async () => {
    const failed = Promise.withResolvers<void>();
    const marksAtSend: EnvoyPluginInterface["startupTurn"][] = [];
    const controller = await launchedController({
      sessionId: "ses_controller_send_failed",
      sendUserMessage: () => {
        marksAtSend.push(envoyPluginInterface().startupTurn);
        failed.reject(new Error("the host dropped the prompt before dispatch"));
        return failed.promise;
      },
    });
    await startOperatorController(controller, controller.context("ses_controller_send_failed"));
    expect(controller.sentUserMessages).toEqual([
      "Legion controller start: follow skill://legion-controller",
    ]);
    expect(marksAtSend).toEqual([
      { session: "ses_controller_send_failed", sentAt: expect.any(Number) },
    ]);

    // The claim's handler was attached at the send, before this one, so it has run once this has.
    await failed.promise.catch(() => undefined);
    expect(envoyPluginInterface().startupTurn).toBeUndefined();
  });

  // `/legion-claim-controller` claims and sends the start message as the start command does, so
  // its refusal before the send says the same: the start `session_start` marked due is not coming
  // from it, and the mark goes.
  test("/legion-claim-controller refused before the send clears the unsent startup-turn mark", async () => {
    const controller = await launchedController({
      sessionId: "ses_controller_claim_refused",
      register: () => Response.json({ error: "capability revoked" }, { status: 403 }),
    });
    const context = controller.context("ses_controller_claim_refused");
    await controller.handlers.get("session_start")?.({}, context);
    expect(envoyPluginInterface().startupTurn).toEqual({
      session: "ses_controller_claim_refused",
      sentAt: undefined,
    });

    const claimCommand = controller.commands.find(
      (command) => command.name === "legion-claim-controller"
    );
    if (claimCommand === undefined) throw new Error("controller claim command was not registered");
    await loggedErrors(async () => {
      await expect(claimCommand.handler("", commandContext(context))).rejects.toThrow(
        "POST /legion/v1/claims/register failed with 403: capability revoked"
      );
    });

    expect(controller.sentUserMessages).toEqual([]);
    expect(envoyPluginInterface().startupTurn).toBeUndefined();
  });

  // A claim refused before the send while another claim waits behind it leaves the unsent mark:
  // the claim behind it may still send the start, and a card the cleared mark let take an idle turn
  // would run ahead of it. The mark each registration read is what shows it.
  test("a claim refused before the send while another claim waits behind it leaves the unsent startup-turn mark for that claim's send", async () => {
    const session = "ses_controller_claim_queued";
    const firstRegistering = Promise.withResolvers<void>();
    const refuseFirst = Promise.withResolvers<void>();
    const marksAtRegister: EnvoyPluginInterface["startupTurn"][] = [];
    const controller = await launchedController({
      sessionId: session,
      register: async () => {
        marksAtRegister.push(envoyPluginInterface().startupTurn);
        if (marksAtRegister.length > 1) return undefined;
        firstRegistering.resolve();
        await refuseFirst.promise;
        return Response.json({ error: "capability revoked" }, { status: 403 });
      },
    });
    const context = controller.context(session);
    await controller.handlers.get("session_start")?.({}, context);

    const claimCommand = controller.commands.find(
      (command) => command.name === "legion-claim-controller"
    );
    if (claimCommand === undefined) throw new Error("controller claim command was not registered");
    await loggedErrors(async () => {
      const first = claimCommand.handler("", commandContext(context));
      await firstRegistering.promise;
      // Queued while the first claim waits on its registration.
      const second = claimCommand.handler("", commandContext(context));
      refuseFirst.resolve();
      await expect(first).rejects.toThrow(
        "POST /legion/v1/claims/register failed with 403: capability revoked"
      );
      await second;
    });

    expect(marksAtRegister).toEqual([
      { session, sentAt: undefined },
      { session, sentAt: undefined },
    ]);
    expect(controller.sentUserMessages).toEqual([
      "Legion controller start: follow skill://legion-controller",
    ]);
    expect(envoyPluginInterface().startupTurn).toEqual({ session, sentAt: expect.any(Number) });
  });

  // The operator's controller claims and sends only from `/legion-controller-start`, which Oh My
  // Pi runs after its startup, while the Envoy entry opens the session's agent subject at its own
  // `session_start`: a card arriving in between would start its turn ahead of the start message.
  // So `session_start` marks the start turn unsent, which the Envoy entry reads
  // (packages/pi-envoy/src/card-wake.ts), and claims nothing; the start command's send marks it
  // sent.
  test("the operator's controller marks its start turn unsent at session_start and claims nothing, and the start command's send marks it sent", async () => {
    const marksAtRegister: EnvoyPluginInterface["startupTurn"][] = [];
    const controller = await launchedController({
      sessionId: "ses_controller_pending",
      onRequest: (path) => {
        if (path === "/legion/v1/claims/register") {
          marksAtRegister.push(envoyPluginInterface().startupTurn);
        }
      },
    });
    const context = controller.context("ses_controller_pending");
    await controller.handlers.get("session_start")?.({}, context);

    expect(envoyPluginInterface().startupTurn).toEqual({
      session: "ses_controller_pending",
      sentAt: undefined,
    });
    expect(daemonRequests(controller.requests)).toEqual([]);
    expect(controller.requests.map((request) => request.path)).not.toContain("/v1/roles/set");

    // The mark reads this process's clock, which the row holds still for the command's run.
    const sentAt = Date.UTC(2026, 10, 14, 9, 30);
    setSystemTime(new Date(sentAt));
    try {
      expect(await runStartCommand(controller, context)).toEqual([]);
    } finally {
      setSystemTime();
    }

    expect(marksAtRegister).toEqual([{ session: "ses_controller_pending", sentAt: undefined }]);
    expect(controller.sentUserMessages).toEqual([
      "Legion controller start: follow skill://legion-controller",
    ]);
    expect(envoyPluginInterface().startupTurn).toEqual({
      session: "ses_controller_pending",
      sentAt,
    });
  });

  // Only a controller with a start message of its own to send has a start turn to keep first: the
  // daemon's controller is marked sent at its ready (whatever start message it inherited), and
  // registers with no mark before that; a controller session with no start message sends none;
  // and a hand-started takeover's session, which is no controller (it claims from
  // `/legion-claim-controller`), has none either. Each row's marks are the ones read as each claim
  // request reached the daemon.
  for (const [name, arrange, marks] of [
    [
      "the daemon-launched controller",
      async (controller: LaunchedController) => {
        const bootFile = path.join(controller.secretsDir, "LEGION_BOOT_TOKEN");
        await writeFile(bootFile, `${LAUNCH_BOOT_TOKEN}\n`, { mode: 0o600 });
        delete process.env.LEGION_CONTROLLER_SECRET_FILE;
        process.env.LEGION_BOOT_TOKEN_FILE = bootFile;
        process.env.LEGION_SLACK_CHANNELS = "";
      },
      [
        { path: "/legion/v1/claims/register", mark: undefined },
        {
          path: "/legion/v1/claims/ready",
          mark: { session: "ses_no_pending_mark", sentAt: expect.any(Number) },
        },
      ],
    ],
    [
      "a controller session with no start message",
      async () => {
        delete process.env.LEGION_CONTROLLER_START_MESSAGE;
      },
      [],
    ],
    [
      "a hand-started takeover's session",
      async () => {
        delete process.env.LEGION_CONTROLLER;
        delete process.env.LEGION_ROLE;
      },
      [],
    ],
  ] as const) {
    test(`${name} marks no unsent start turn at session_start`, async () => {
      const marksAtRequest: { path: string; mark: EnvoyPluginInterface["startupTurn"] }[] = [];
      const controller = await launchedController({
        sessionId: "ses_no_pending_mark",
        stateFixture: "state-controller-claim.json",
        onRequest: (path) => {
          if (path.startsWith("/legion/v1/claims/")) {
            marksAtRequest.push({ path, mark: envoyPluginInterface().startupTurn });
          }
        },
      });
      await arrange(controller);
      try {
        await controller.handlers.get("session_start")?.(
          {},
          controller.context("ses_no_pending_mark")
        );
      } finally {
        delete process.env.LEGION_BOOT_TOKEN_FILE;
      }

      expect(marksAtRequest).toEqual([...marks]);
      if (marks.length === 0) expect(envoyPluginInterface().startupTurn).toBeUndefined();
    });
  }

  // A phase worker is no controller: whatever LEGION_CONTROLLER_START_MESSAGE it inherited, its
  // `session_start` boots its claim and marks no start turn.
  test("a phase worker marks no unsent start turn at session_start", async () => {
    const pane = await claimPane({ role: "implementer", sessionId: "ses_worker_no_mark" });
    process.env.LEGION_CONTROLLER_START_MESSAGE = "Legion controller start: inherited";

    await pane.start();

    expect(pane.exits).toEqual([]);
    expect(pane.requests.map((request) => request.path)).toContain("/legion/v1/claims/ready");
    expect(envoyPluginInterface().startupTurn).toBeUndefined();
  });

  // A claim refused before the send leaves no start coming: the unsent mark goes, so the Envoy
  // entry stops holding its startup cards for it.
  test("a start command whose claim is refused before the send clears the unsent mark", async () => {
    const controller = await launchedController({
      sessionId: "ses_controller_pending_refused",
      register: () => Response.json({ error: "capability revoked" }, { status: 403 }),
    });
    const context = controller.context("ses_controller_pending_refused");
    await controller.handlers.get("session_start")?.({}, context);
    expect(envoyPluginInterface().startupTurn).toEqual({
      session: "ses_controller_pending_refused",
      sentAt: undefined,
    });

    const { value: notices } = await loggedErrors(() => runStartCommand(controller, context));

    expect(notices).toEqual([
      claimRefused("POST /legion/v1/claims/register failed with 403: capability revoked"),
    ]);
    expect(controller.sentUserMessages).toEqual([]);
    expect(envoyPluginInterface().startupTurn).toBeUndefined();
  });

  // `controller: daemon`: the pod carries its launch's boot token, never a capability fetched over
  // the operator's bearer. The session registers with that token and, holding the role and the
  // topic, reports ready, which is when the daemon hands it the start message, so it marks the
  // start turn sent just before that report. The state it reads first is the daemon's own while
  // that daemon holds the controller's claim (internal/daemon's composition test), which the
  // plugin's client parses. The pod carries no LEGION_CONTROLLER_START_MESSAGE, and the session
  // sends no start message of its own: the daemon's delivery at ready is its one start message.
  test("a controller the daemon launched registers with its boot token, then reports ready once it holds the role", async () => {
    const markAtReady: EnvoyPluginInterface["startupTurn"][] = [];
    const controller = await launchedController({
      sessionId: "ses_controller_pod",
      stateFixture: "state-controller-claim.json",
      onRequest: (path) => {
        if (path === "/legion/v1/claims/ready")
          markAtReady.push(envoyPluginInterface().startupTurn);
      },
    });
    const bootFile = path.join(controller.secretsDir, "LEGION_BOOT_TOKEN");
    await writeFile(bootFile, `${LAUNCH_BOOT_TOKEN}\n`, { mode: 0o600 });
    delete process.env.LEGION_CONTROLLER_SECRET_FILE;
    delete process.env.LEGION_CONTROLLER_START_MESSAGE;
    process.env.LEGION_BOOT_TOKEN_FILE = bootFile;
    // The daemon always names its controller's Slack channels; this project has none.
    process.env.LEGION_SLACK_CHANNELS = "";
    // The mark reads this process's clock, which the row holds still from the session's start.
    const readyAt = Date.UTC(2026, 10, 14, 9, 30);
    setSystemTime(new Date(readyAt));
    let commandNotices: CommandNotice[];
    try {
      await controller.handlers.get("session_start")?.(
        {},
        controller.context("ses_controller_pod")
      );
      // Its start command, run while the process is still the daemon's controller.
      commandNotices = await runStartCommand(controller, controller.context("ses_controller_pod"));
    } finally {
      setSystemTime();
      delete process.env.LEGION_BOOT_TOKEN_FILE;
    }
    expect(daemonRequests(controller.requests)).toEqual([
      {
        path: "/legion/v1/claims/register",
        body: {
          bootToken: LAUNCH_BOOT_TOKEN,
          sessionId: "ses_controller_pod",
          ompSessionFile: "/tmp/ses_controller_pod.jsonl",
          agentId: "ses_controller_pod",
          pluginContract: PLUGIN_CONTRACT,
        },
      },
      {
        path: "/legion/v1/claims/ready",
        body: {
          claimToken: controller.token,
          sessionId: "ses_controller_pod",
          secret: controller.registration.secret,
          generation: controller.registration.generation,
        },
      },
    ]);
    const paths = controller.requests.map((request) => request.path);
    expect(paths.indexOf("/v1/roles/set")).toBeLessThan(paths.indexOf("/legion/v1/claims/ready"));
    expect(controller.sentUserMessages).toEqual([]);
    expect(markAtReady).toEqual([{ session: "ses_controller_pod", sentAt: readyAt }]);
    // Its start command had nothing to do: it claimed at session_start, and the daemon delivers
    // the start message.
    expect(commandNotices).toEqual([NOTHING_TO_DO]);
    expect(controller.sentUserMessages).toEqual([]);
    expect(controller.exits).toEqual([]);
  });

  // A daemon-launched controller whose claim cannot complete exits Oh My Pi, and the daemon
  // relaunches it, as a pane's failed boot does.
  test("a daemon-launched controller whose registration is refused exits", async () => {
    const controller = await launchedController({
      sessionId: "ses_controller_pod",
      register: () => Response.json({ error: "invalid boot token" }, { status: 403 }),
    });
    const staleBootToken = fixtureSecret("boot");
    const bootFile = path.join(controller.secretsDir, "LEGION_BOOT_TOKEN");
    await writeFile(bootFile, `${staleBootToken}\n`, { mode: 0o600 });
    delete process.env.LEGION_CONTROLLER_SECRET_FILE;
    process.env.LEGION_BOOT_TOKEN_FILE = bootFile;
    process.env.LEGION_SLACK_CHANNELS = "";
    try {
      // The test's exit hook throws in place of exiting; the throw ends the handler.
      await controller.handlers.get("session_start")?.(
        {},
        controller.context("ses_controller_pod")
      );
    } catch {
      // process would exit
    } finally {
      delete process.env.LEGION_BOOT_TOKEN_FILE;
    }
    expect(controller.exits).toEqual([1]);
    expect(controller.requests.map((request) => request.path)).not.toContain(
      "/legion/v1/claims/ready"
    );
  });

  // A daemon-launched controller whose role claim the listener answers 503 does not exit: the
  // daemon supervises it, and it claims again until the claim lands. Each wait is one warning
  // naming the attempt and the listener's answer, and its claim widget shows it holds no role
  // until the claim lands, which takes the widget down and reports ready. The listener answers
  // 503 to each of the first claim's transport attempts (LISTENER_CALL_ATTEMPTS), so the claim
  // itself is answered 503 once.
  test("a daemon-launched controller whose role claim is answered 503 logs each wait and shows it is waiting, then claims and reports ready", async () => {
    let claims = 0;
    const controller = await launchedController({
      sessionId: "ses_controller_busy",
      stateFixture: "state-controller-claim.json",
      roleClaim: () =>
        ++claims <= LISTENER_CALL_ATTEMPTS
          ? Response.json(
              { error: "envoy: the takeover record of the claim did not store" },
              { status: 503 }
            )
          : undefined,
    });
    const bootFile = path.join(controller.secretsDir, "LEGION_BOOT_TOKEN");
    await writeFile(bootFile, `${LAUNCH_BOOT_TOKEN}\n`, { mode: 0o600 });
    delete process.env.LEGION_CONTROLLER_SECRET_FILE;
    delete process.env.LEGION_CONTROLLER_START_MESSAGE;
    process.env.LEGION_BOOT_TOKEN_FILE = bootFile;
    process.env.LEGION_SLACK_CHANNELS = "";
    let warnings: LoggedWarning[];
    try {
      ({ warnings } = await loggedWarnings(async () => {
        await controller.handlers.get("session_start")?.(
          {},
          controller.context("ses_controller_busy")
        );
      }));
    } finally {
      delete process.env.LEGION_BOOT_TOKEN_FILE;
    }
    expect(claims).toBe(LISTENER_CALL_ATTEMPTS + 1);
    const waits = warnings.filter((warning) => warning.message.includes("was answered 503"));
    expect(waits).toHaveLength(1);
    expect(waits[0]?.message).toContain(
      `claim of Envoy role ${controller.token} was answered 503 at attempt 1; claiming it again in`
    );
    expect(waits[0]?.message).toContain("the takeover record of the claim did not store");
    const shown = widgetCalls.filter((call) => call.key === "legion-controller-claim");
    expect(shown.map((call) => call.lines?.length ?? 0)).toEqual([1, 0]);
    expect(shown[0]?.lines?.[0]).toStartWith(
      `legion: this controller holds no Envoy role yet: claim of Envoy role ${controller.token} was answered 503 at attempt 1`
    );
    expect(shown[1]?.lines).toBeUndefined();
    expect(controller.sentUserMessages).toEqual([]);
    expect(controller.exits).toEqual([]);
    expect(controller.requests.map((request) => request.path)).toContain("/legion/v1/claims/ready");
  });

  // A claim 503 can also answer a claim that landed and stands, whose handover of the session it
  // replaces is not recorded yet: the listener names it by the code `handover_unrecorded`. The
  // controller then holds its role, and its waiting line says so; any other claim 503 wrote
  // nothing, and its line says the controller holds no Envoy role yet.
  const handoverText =
    "the claim landed, but the handover record of the session it replaces did not store, so claim again";
  const holdsRole =
    "legion: this controller holds its Envoy role; the handover of the session it replaces is not recorded yet, so it claims again: ";
  const holdsNone = "legion: this controller holds no Envoy role yet: ";
  for (const [label, sessionId, body, waiting] of [
    [
      "the handover 503",
      "ses_controller_handover_coded",
      { error: handoverText, code: "handover_unrecorded" },
      holdsRole,
    ],
    [
      "a claim 503 that wrote nothing",
      "ses_controller_wrote_nothing",
      { error: "envoy: the takeover record of the claim did not store" },
      holdsNone,
    ],
  ] as const) {
    test(`a daemon-launched controller whose role claim meets ${label} shows what it holds while it claims again`, async () => {
      let claims = 0;
      const controller = await launchedController({
        sessionId,
        stateFixture: "state-controller-claim.json",
        roleClaim: () =>
          ++claims <= LISTENER_CALL_ATTEMPTS
            ? Response.json(body, { status: 503, headers: { "Retry-After": "1" } })
            : undefined,
      });
      const bootFile = path.join(controller.secretsDir, "LEGION_BOOT_TOKEN");
      await writeFile(bootFile, `${LAUNCH_BOOT_TOKEN}\n`, { mode: 0o600 });
      delete process.env.LEGION_CONTROLLER_SECRET_FILE;
      delete process.env.LEGION_CONTROLLER_START_MESSAGE;
      process.env.LEGION_BOOT_TOKEN_FILE = bootFile;
      process.env.LEGION_SLACK_CHANNELS = "";
      try {
        await loggedWarnings(async () => {
          await controller.handlers.get("session_start")?.({}, controller.context(sessionId));
        });
      } finally {
        delete process.env.LEGION_BOOT_TOKEN_FILE;
      }
      expect(claims).toBe(LISTENER_CALL_ATTEMPTS + 1);
      const shown = widgetCalls.filter((call) => call.key === "legion-controller-claim");
      expect(shown.map((call) => call.lines?.length ?? 0)).toEqual([1, 0]);
      expect(shown[0]?.lines?.[0]).toStartWith(
        `${waiting}claim of Envoy role ${controller.token} was answered 503 at attempt 1`
      );
      expect(shown[0]?.lines?.[0]).toContain(body.error);
      expect(controller.exits).toEqual([]);
      expect(controller.requests.map((request) => request.path)).toContain(
        "/legion/v1/claims/ready"
      );
    });
  }

  // A session change in the daemon-launched controller never reaches its Envoy role claim: the
  // daemon refuses to register a session other than the one it recorded with its same-agent
  // refusal (409, the sentence of claim.SameAgentRefusal; supervise's
  // TestAControllersSessionChangeIsRefusedAndItIsRelaunchedOnItsRecordedSession runs that fence),
  // so the controller exits, for the daemon to relaunch it on its recorded session, and claims the
  // role for the new session not at all.
  test("a daemon-launched controller whose session changed is refused at registration (409), exits, and claims no role for the new session", async () => {
    let switched = false;
    let roleClaimsAfterSwitch = 0;
    const controller = await launchedController({
      sessionId: "ses_controller_switched",
      stateFixture: "state-controller-claim.json",
      register: (body) =>
        body.sessionId === "ses_controller_switched"
          ? undefined
          : Response.json(
              { error: "Worker respawn must resume the same agent session" },
              { status: 409 }
            ),
      roleClaim: () => {
        if (switched) roleClaimsAfterSwitch += 1;
        return undefined;
      },
    });
    const bootFile = path.join(controller.secretsDir, "LEGION_BOOT_TOKEN");
    await writeFile(bootFile, `${LAUNCH_BOOT_TOKEN}\n`, { mode: 0o600 });
    delete process.env.LEGION_CONTROLLER_SECRET_FILE;
    delete process.env.LEGION_CONTROLLER_START_MESSAGE;
    process.env.LEGION_BOOT_TOKEN_FILE = bootFile;
    process.env.LEGION_SLACK_CHANNELS = "";
    try {
      await controller.handlers.get("session_start")?.(
        {},
        controller.context("ses_controller_switched")
      );
      expect(controller.exits).toEqual([]);
      switched = true;
      await loggedErrors(async () => {
        await controller.handlers.get("session_switch")?.(
          { reason: "new" },
          controller.context("ses_controller_switched_new")
        );
      });
    } finally {
      delete process.env.LEGION_BOOT_TOKEN_FILE;
    }
    const refused = controller.requests.filter(
      (request) =>
        request.path === "/legion/v1/claims/register" &&
        (request.body as { sessionId?: string } | undefined)?.sessionId ===
          "ses_controller_switched_new"
    );
    expect(refused).toHaveLength(1);
    expect(controller.exits).toEqual([1]);
    expect(roleClaimsAfterSwitch).toBe(0);
    expect(controller.holder()).toBe("ses_controller_switched");
  });

  // The bound follows who started the claim, not which controller runs it: `/legion-claim-controller`
  // typed in the daemon-launched controller's pane, whose claim the listener keeps answering 503,
  // shows each wait and fails as the command's error after its counted tries, and the process does
  // not exit. The daemon's own claim at session_start, answered as it is, waits on (the row above).
  test("/legion-claim-controller typed in a daemon-launched controller whose claim the listener keeps answering 503 fails on screen after its counted tries, and the process stays", async () => {
    let busy = false;
    let claims = 0;
    const controller = await launchedController({
      sessionId: "ses_controller_typed_busy",
      stateFixture: "state-controller-claim.json",
      roleClaim: () => {
        if (!busy) return undefined;
        claims += 1;
        return Response.json(
          { error: "envoy: the takeover record of the claim did not store" },
          { status: 503 }
        );
      },
    });
    const bootFile = path.join(controller.secretsDir, "LEGION_BOOT_TOKEN");
    await writeFile(bootFile, `${LAUNCH_BOOT_TOKEN}\n`, { mode: 0o600 });
    delete process.env.LEGION_CONTROLLER_SECRET_FILE;
    delete process.env.LEGION_CONTROLLER_START_MESSAGE;
    process.env.LEGION_BOOT_TOKEN_FILE = bootFile;
    process.env.LEGION_SLACK_CHANNELS = "";
    const notices: CommandNotice[] = [];
    let failure: unknown;
    try {
      await controller.handlers.get("session_start")?.(
        {},
        controller.context("ses_controller_typed_busy")
      );
      busy = true;
      const claimCommand = controller.commands.find(
        (command) => command.name === "legion-claim-controller"
      );
      if (claimCommand === undefined) {
        throw new Error("controller claim command was not registered");
      }
      const typed: SessionContext = {
        ...controller.context("ses_controller_typed_busy"),
        ui: {
          notify: (message, level) => notices.push({ message, level }),
          setWidget: recordWidget,
        },
      };
      // The waits between the tries are the claim's own timers, in this process: its growing wait
      // (`claimRoleAgainOnBusy`: 1, 2, 4 and 8 s) and envoy-client's retry delay between a
      // claim's transport attempts. So the row holds the clock they run on (Bun's fake timers)
      // and moves it a millisecond a turn until the command gives up, and the stand-ins answer in
      // memory between: the tries wait as long as the product says, and the row spends none of it.
      // A claim that never gives up fails, by name, once the real time left before the row's
      // deadline (`timeLeft`, read before the fake clock starts) has passed.
      await loggedWarnings(async () => {
        const boundMs = timeLeft();
        jest.useFakeTimers();
        try {
          let ended = false;
          void claimCommand.handler("", commandContext(typed)).then(
            () => {
              ended = true;
            },
            (error: unknown) => {
              failure = error;
              ended = true;
            }
          );
          await turnsUntil(() => ended, "the typed claim to give up after its counted tries", {
            boundMs,
            each: () => jest.advanceTimersByTime(1),
            state: () => `${claims} role claims answered 503, ${notices.length} notices`,
          });
        } finally {
          jest.useRealTimers();
        }
      });
    } finally {
      delete process.env.LEGION_BOOT_TOKEN_FILE;
    }
    expect(failure).toBeInstanceOf(Error);
    expect((failure as Error).name).toBe("EnvoyApiError");
    expect(claims).toBe(5 * LISTENER_CALL_ATTEMPTS);
    const waits = notices.filter((notice) => notice.message.includes("was answered 503"));
    expect(waits.map((notice) => notice.message.match(/at attempt (\d+)/)?.[1])).toEqual([
      "1",
      "2",
      "3",
      "4",
    ]);
    expect(controller.exits).toEqual([]);
    // The waiting line was up while the command claimed again, and came down once it gave up.
    const shown = widgetCalls.filter((call) => call.key === "legion-controller-claim");
    expect(shown.some((call) => call.lines?.[0]?.includes("at attempt 4") === true)).toBe(true);
    expect(shown.at(-1)?.lines).toBeUndefined();
  });

  // The same typed claim, met by the handover 503 at every try: the claim stands, so the failure
  // it gives up with after its counted tries says the controller holds its role and only the
  // handover of the session it replaces is missing, never that it holds nothing; its waiting line
  // said so while it claimed again.
  test("/legion-claim-controller whose claim stands while its handover is never recorded fails saying it holds the role and only the handover is missing", async () => {
    // Imported here, not at the top: the controller module reaches the host package, which this
    // file mocks in its body, after its static imports ran, and loads `./legion` the same way.
    const { CONTROLLER_CLAIM_BUSY_ATTEMPTS } = await import("../src/controller-session");
    let busy = false;
    let claims = 0;
    const controller = await launchedController({
      sessionId: "ses_controller_typed_handover",
      stateFixture: "state-controller-claim.json",
      roleClaim: () => {
        if (!busy) return undefined;
        claims += 1;
        return Response.json(
          { error: handoverText, code: "handover_unrecorded" },
          { status: 503, headers: { "Retry-After": "1" } }
        );
      },
    });
    const bootFile = path.join(controller.secretsDir, "LEGION_BOOT_TOKEN");
    await writeFile(bootFile, `${LAUNCH_BOOT_TOKEN}\n`, { mode: 0o600 });
    delete process.env.LEGION_CONTROLLER_SECRET_FILE;
    delete process.env.LEGION_CONTROLLER_START_MESSAGE;
    process.env.LEGION_BOOT_TOKEN_FILE = bootFile;
    process.env.LEGION_SLACK_CHANNELS = "";
    let failure: unknown;
    try {
      await controller.handlers.get("session_start")?.(
        {},
        controller.context("ses_controller_typed_handover")
      );
      busy = true;
      const claimCommand = controller.commands.find(
        (command) => command.name === "legion-claim-controller"
      );
      if (claimCommand === undefined) {
        throw new Error("controller claim command was not registered");
      }
      const typed: SessionContext = {
        ...controller.context("ses_controller_typed_handover"),
        ui: { notify: () => undefined, setWidget: recordWidget },
      };
      await loggedWarnings(async () => {
        failure = await claimCommand.handler("", commandContext(typed)).then(
          () => undefined,
          (error: unknown) => error
        );
      });
    } finally {
      delete process.env.LEGION_BOOT_TOKEN_FILE;
    }
    expect(claims).toBe(CONTROLLER_CLAIM_BUSY_ATTEMPTS * LISTENER_CALL_ATTEMPTS);
    expect(failure).toBeInstanceOf(Error);
    expect((failure as Error).message).toBe(
      `this controller holds its Envoy role ${controller.token}; only the handover of the session it replaces is missing, still not recorded after ${CONTROLLER_CLAIM_BUSY_ATTEMPTS} claims: ${handoverText}`
    );
    expect(controller.exits).toEqual([]);
    const shown = widgetCalls.filter((call) => call.key === "legion-controller-claim");
    expect(shown.some((call) => call.lines?.[0]?.startsWith(holdsRole) === true)).toBe(true);
    expect(shown.some((call) => call.lines?.[0]?.startsWith(holdsNone) === true)).toBe(false);
    expect(shown.at(-1)?.lines).toBeUndefined();
  }, 45_000);

  // A session change's re-claim in a controller the daemon did not launch holds its notices until
  // it settles; once its claim landed after a 503, none of its waits is shown, and the widget holds
  // no waiting line.
  test("an operator controller's re-claim that lands after a 503 shows none of its waits once it landed", async () => {
    let busy = false;
    let claims = 0;
    const controller = await launchedController({
      sessionId: "ses_controller_reclaim_lands",
      roleClaim: () => {
        if (!busy || ++claims > LISTENER_CALL_ATTEMPTS) return undefined;
        return Response.json(
          { error: "envoy: the takeover record of the claim did not store" },
          { status: 503 }
        );
      },
    });
    await startOperatorController(controller, controller.context("ses_controller_reclaim_lands"));
    busy = true;
    const notices: CommandNotice[] = [];
    const fresh: SessionContext = {
      ...controller.context("ses_controller_reclaim_lands_new", "/tmp/reclaim-lands-new.jsonl"),
      ui: { notify: (message, level) => notices.push({ message, level }), setWidget: recordWidget },
    };
    await loggedWarnings(async () => {
      await controller.handlers.get("session_switch")?.({ reason: "new" }, fresh);
    });
    expect(claims).toBe(LISTENER_CALL_ATTEMPTS + 1);
    expect(controller.holder()).toBe("ses_controller_reclaim_lands_new");
    expect(notices.filter((notice) => notice.message.includes("was answered 503"))).toEqual([]);
    const shown = widgetCalls.filter((call) => call.key === "legion-controller-claim");
    expect(shown.some((call) => call.lines?.[0]?.includes("at attempt 1") === true)).toBe(true);
    expect((shown.at(-1)?.lines ?? []).filter((line) => line.includes("was answered 503"))).toEqual(
      []
    );
  });

  // A typed claim in the daemon-launched controller stays up only when its role claim gave up on
  // the listener's 503. One whose role claim landed and whose controller-topic subscription then
  // met a 503 (the listener's session registry unavailable) exits as the daemon's own claim does,
  // so the daemon launches a controller that holds its topics again, rather than one that holds
  // the role without them and sends no ready.
  test("/legion-claim-controller typed in a daemon-launched controller whose controller-topic subscription is answered 503 after the role landed exits", async () => {
    let typed = false;
    let landed = false;
    const controller = await launchedController({
      sessionId: "ses_controller_typed_topic",
      stateFixture: "state-controller-claim.json",
      roleClaim: () => {
        if (typed) landed = true;
        return undefined;
      },
      answer: (path) =>
        landed && path === "/v1/interests/subscribe"
          ? Response.json({ error: "envoy: session registry unavailable" }, { status: 503 })
          : undefined,
    });
    const bootFile = path.join(controller.secretsDir, "LEGION_BOOT_TOKEN");
    await writeFile(bootFile, `${LAUNCH_BOOT_TOKEN}\n`, { mode: 0o600 });
    delete process.env.LEGION_CONTROLLER_SECRET_FILE;
    delete process.env.LEGION_CONTROLLER_START_MESSAGE;
    process.env.LEGION_BOOT_TOKEN_FILE = bootFile;
    process.env.LEGION_SLACK_CHANNELS = "";
    try {
      await controller.handlers.get("session_start")?.(
        {},
        controller.context("ses_controller_typed_topic")
      );
      typed = true;
      const claimCommand = controller.commands.find(
        (command) => command.name === "legion-claim-controller"
      );
      if (claimCommand === undefined)
        throw new Error("controller claim command was not registered");
      await loggedErrors(async () => {
        await claimCommand
          .handler("", commandContext(controller.context("ses_controller_typed_topic")))
          .catch(() => undefined);
      });
    } finally {
      delete process.env.LEGION_BOOT_TOKEN_FILE;
    }
    expect(landed).toBe(true);
    expect(controller.exits).toEqual([1]);
  });

  // A claim that waited on the listener's 503 and then landed takes its waiting line down as soon
  // as the role is held: a step after it that fails, here the controller-topic subscription, leaves
  // no line saying the claim is still being made.
  test("a typed controller claim that waited, landed and then failed at its controller topic leaves no waiting line", async () => {
    let typed = false;
    let claims = 0;
    let landed = false;
    const controller = await launchedController({
      sessionId: "ses_controller_landed_failed",
      roleClaim: () => {
        if (!typed) return undefined;
        if (++claims <= LISTENER_CALL_ATTEMPTS) {
          return Response.json(
            { error: "envoy: the takeover record of the claim did not store" },
            { status: 503 }
          );
        }
        landed = true;
        return undefined;
      },
      answer: (path) =>
        landed && path === "/v1/interests/subscribe"
          ? Response.json({ error: "envoy: session registry unavailable" }, { status: 503 })
          : undefined,
    });
    await startOperatorController(controller, controller.context("ses_controller_landed_failed"));
    typed = true;
    const claimCommand = controller.commands.find(
      (command) => command.name === "legion-claim-controller"
    );
    if (claimCommand === undefined) throw new Error("controller claim command was not registered");
    let failure: unknown;
    await loggedWarnings(async () => {
      failure = await claimCommand
        .handler("", commandContext(controller.context("ses_controller_landed_failed")))
        .then(
          () => undefined,
          (error: unknown) => error
        );
    });
    expect(landed).toBe(true);
    expect(failure).toBeInstanceOf(Error);
    const shown = widgetCalls.filter((call) => call.key === "legion-controller-claim");
    expect(shown.some((call) => call.lines?.[0]?.includes("at attempt 1") === true)).toBe(true);
    expect(shown.at(-1)?.lines).toBeUndefined();
  });

  test("claims with the capability LEGION_CONTROLLER_SECRET_FILE names over LEGION_CONTROLLER_SECRET, and /legion-claim-controller moves the role to a hand-started session", async () => {
    const controller = await launchedController({ sessionId: "ses_controller_pane" });
    process.env.LEGION_CONTROLLER_SECRET = "decoy";
    await startOperatorController(controller, controller.context("ses_controller_pane"));
    // A hand-started takeover session carries no controller marker.
    delete process.env.LEGION_CONTROLLER;
    delete process.env.LEGION_ROLE;
    const claimCommand = controller.commands.find(
      (command) => command.name === "legion-claim-controller"
    );
    if (claimCommand === undefined) throw new Error("controller claim command was not registered");
    await claimCommand.handler("", commandContext(controller.context("ses_controller_takeover")));

    expect(
      controller.requests
        .filter((request) => request.path === "/legion/v1/claims/register")
        .map((request) => request.body)
    ).toEqual([
      expect.objectContaining({
        bootToken: CONTROLLER_SECRET,
        sessionId: "ses_controller_pane",
      }),
      expect.objectContaining({
        bootToken: CONTROLLER_SECRET,
        sessionId: "ses_controller_takeover",
      }),
    ]);
    expect(controller.holder()).toBe("ses_controller_takeover");
  });

  test("set_status fails naming the daemon's refusal when it refuses the controller grant", async () => {
    const controller = await launchedController({
      sessionId: "ses_controller_refused",
      grant: () => Response.json({ error: "Invalid controller capability" }, { status: 403 }),
    });
    const context = controller.context("ses_controller_refused");
    await startOperatorController(controller, context);
    const legion = controller.tools.find((tool) => tool.name === "legion");

    await expect(
      legion?.execute(
        "controller-refused",
        { op: "set_status", issue: "REPO-42", status: "icebox", sequence: 17 },
        undefined,
        undefined,
        context
      )
    ).resolves.toMatchObject({
      isError: true,
      content: [
        {
          type: "text",
          text: "POST /legion/v1/grants failed with 403: Invalid controller capability",
        },
      ],
    });
    expect(controller.requests.map((request) => request.path)).not.toContain(
      "/legion/v1/issues/status"
    );
  });

  test("a tree navigation that changes nothing and a task subagent's switch claim nothing; a tree navigation after the transcript moved under the same id claims again with the moved file", async () => {
    const controller = await launchedController({ sessionId: "ses_pane_first" });
    await startOperatorController(
      controller,
      controller.context("ses_pane_first", "/tmp/first.jsonl")
    );
    const registrations = () =>
      controller.requests.filter((request) => request.path === "/legion/v1/claims/register");

    // A tree navigation that leaves the session id and transcript as they were claims nothing:
    // every registration replaces the running controller's session and secret.
    await controller.handlers.get("session_tree")?.(
      { newLeafId: "leaf" },
      controller.context("ses_pane_first", "/tmp/first.jsonl")
    );
    // A task-spawned subagent inside the pane loads its own instance of this module with the
    // pane's environment; its switch events must never take the controller role.
    const { childFile } = await createSubagentTranscriptPaths();
    const subagent = await createPi();
    legionExtension(subagent.pi);
    await subagent.handlers.get("session_switch")?.(
      { reason: "new" },
      sessionContext("ses_subagent", childFile)
    );
    expect(subagent.title.set).toEqual([]);
    expect(registrations()).toEqual([
      expect.objectContaining({
        body: expect.objectContaining({ ompSessionFile: "/tmp/first.jsonl" }),
      }),
    ]);
    expect(controller.holder()).toBe("ses_pane_first");

    // `!cd <dir>` (or /move) typed into the pane relocates the transcript under the same session
    // id with no session event of its own; the next tree navigation is where it is claimed again.
    await controller.handlers.get("session_tree")?.(
      { newLeafId: "leaf-2" },
      controller.context("ses_pane_first", "/tmp/elsewhere/first.jsonl")
    );
    expect(registrations()).toEqual([
      expect.objectContaining({
        body: expect.objectContaining({ ompSessionFile: "/tmp/first.jsonl" }),
      }),
      expect.objectContaining({
        body: expect.objectContaining({ ompSessionFile: "/tmp/elsewhere/first.jsonl" }),
      }),
    ]);
  });

  // OMP dispatches one session event to every extension's handler; the manifest lists envoy.ts
  // before legion.ts, but nothing in the code may depend on that. The claim legion.ts makes on
  // /new must reach the pane's own envoy instance in either order, because only that instance's
  // heartbeat re-asserts the role (LEGION-29): with last-bound-wins routing the legion-first
  // order would hand the claim to the subagent's instance, whose heartbeat would then see the
  // pane's id as drift and soft-claim the controller role for the subagent's session.
  for (const order of ["envoy.ts", "legion.ts"] as const) {
    test(`after /new in a pane that ran a task subagent, the heartbeat re-asserts the controller for the pane's new session when ${order} handles the switch first`, async () => {
      const controller = await launchedController({ sessionId: "ses_pane_first", order });
      const paneTicks: (() => void)[] = [];
      const pane = controllerPane(paneTicks);
      await startOperatorController(controller, pane.context);
      expect(controller.holder()).toBe("ses_pane_first");

      // The pane runs a `task`: a fresh pair of extension instances binds in this process and
      // the subagent's session starts.
      const { childFile } = await createSubagentTranscriptPaths();
      const subagent = await createPi();
      legionExtension(subagent.pi);
      const subagentTicks: (() => void)[] = [];
      await subagent.handlers.get("session_start")?.(
        {},
        {
          ...sessionContext("ses_subagent", childFile),
          setInterval: (callback) => subagentTicks.push(callback),
        }
      );

      // The operator types /new into the pane.
      pane.switchTo("ses_pane_second", "/tmp/second.jsonl");
      await controller.handlers.get("session_switch")?.({ reason: "new" }, pane.context);
      expect(controller.holder()).toBe("ses_pane_second");

      // A subagent shares the pane's Envoy identity: its instance registers no session and so
      // runs no heartbeat that could see the pane's new id as drift.
      expect(subagentTicks).toHaveLength(0);

      // The listener later loses sight of the pane (a reaped claim, a listener restart). The pane
      // armed two managed intervals — its own Envoy heartbeat, and the stall watch's sweep
      // (INFRA-1274) — and the subagent none, so only a topic the pane's instance holds is
      // re-asserted: the claim must have reached the pane's instance, and it soft-claims for the
      // session the pane holds now. Both are fired, since which was armed first is the bind order
      // this case varies.
      controller.listener.lost = true;
      expect(paneTicks).toHaveLength(2);
      const reasserted = controller.nextSoftClaim();
      for (const tick of paneTicks) tick();
      await reasserted;
      const softClaims = controller.requests.filter(
        (request) =>
          request.path === "/v1/roles/set" &&
          typeof request.body === "object" &&
          request.body !== null &&
          "soft" in request.body
      );
      // The re-assertion names the process making it: the client instance the pane registered its
      // new session under, never a literal id — a claim the subagent's instance made would carry
      // its own.
      expect(softClaims.at(-1)).toEqual({
        path: "/v1/roles/set",
        body: {
          session_id: "ses_pane_second",
          role: controller.token,
          soft: true,
          client_instance_id: registeredClientInstance(controller.requests, "ses_pane_second"),
        },
      });
      expect(softClaims.map((request) => JSON.stringify(request.body))).not.toContainEqual(
        expect.stringContaining('"session_id":"ses_subagent"')
      );
      expect(controller.holder()).toBe("ses_pane_second");
    });
  }

  test("the controller's legion tool reads the whole state without a grant and sets a status with a grant minted from its registration secret", async () => {
    const controller = await launchedController({ sessionId: "ses_controller_tool" });
    const context = controller.context("ses_controller_tool");
    // Nothing is registered before startup; from startup on the tool answers only for a claimed
    // session, which the start command's claim makes this one.
    expect(controller.tools.map((tool) => tool.name)).not.toContain("legion");

    await controller.handlers.get("session_start")?.({}, context);
    const legion = controller.tools.find((tool) => tool.name === "legion");
    if (legion === undefined) throw new Error("the controller's legion tool was not registered");
    await expect(
      legion.execute("controller-early", { op: "read_state" }, undefined, undefined, context)
    ).resolves.toMatchObject({
      isError: true,
      content: [
        { type: "text", text: "legion is available only to this session's registered claim" },
      ],
    });
    expect(await runStartCommand(controller, context)).toEqual([]);
    const requestsAfterClaim = controller.requests.length;

    await expect(
      legion.execute("controller-state", { op: "read_state" }, undefined, undefined, context)
    ).resolves.toMatchObject({
      content: [
        {
          type: "text",
          text: expect.stringMatching(/project OMP[\s\S]*\nissues [0-9]+\n/),
        },
      ],
    });
    // A status write that names no sequence, or one below 1, is refused before the tool mints a
    // grant: no request reaches the daemon.
    const requestsBeforeStatus = controller.requests.length;
    for (const parameters of [
      { op: "set_status", issue: "REPO-42", status: "todo" },
      { op: "set_status", issue: "REPO-42", status: "todo", sequence: 0 },
    ]) {
      await expect(
        legion.execute("controller-status-unfenced", parameters, undefined, undefined, context)
      ).resolves.toEqual({
        content: [
          {
            type: "text",
            text: "set_status requires sequence, the last_seq of your newest reading of the issue",
          },
        ],
        details: {},
        isError: true,
      });
    }
    expect(daemonRequests(controller.requests.slice(requestsBeforeStatus))).toEqual([]);
    await expect(
      legion.execute(
        "controller-status",
        { op: "set_status", issue: "REPO-42", status: "todo", sequence: 17 },
        undefined,
        undefined,
        context
      )
    ).resolves.toEqual({ content: [{ type: "text", text: "{}" }], details: {} });
    // The state read mints nothing; the status write mints one controller grant (`/grants`'
    // `{sessionId, secret}` form, the registration's secret) and posts it with the request, which
    // names the last_seq of the reading the status was decided on as expectedSequence.
    expect(daemonRequests(controller.requests.slice(requestsAfterClaim))).toEqual([
      { path: "/legion/v1/state", body: undefined },
      {
        path: "/legion/v1/grants",
        body: { sessionId: "ses_controller_tool", secret: controller.registration.secret },
      },
      {
        path: "/legion/v1/issues/status",
        body: {
          grantId: "controller-grant-1",
          issue: "REPO-42",
          status: "todo",
          expectedSequence: 17,
        },
      },
    ]);
    // A claim's operations are not the controller's.
    await expect(
      legion.execute(
        "controller-record",
        { op: "read_record", issue: "REPO-42" },
        undefined,
        undefined,
        context
      )
    ).resolves.toMatchObject({
      isError: true,
      content: [{ type: "text", text: "read_record is not available to a controller session" }],
    });
  });

  test("subscribes to its project's controller topic: it follows it and registers it with the listener", async () => {
    const topic = "notifications.legion.omp.controller";
    const controller = await launchedController({ sessionId: "ses_controller_notices" });
    const context = controller.context("ses_controller_notices");
    await startOperatorController(controller, context);

    // The registration is the subscription: the listener builds the session's one consumer from
    // the topics it registered, and nothing else is delivered to it (INFRA-771).
    expect(await followedTopics(controller, context)).toContain(topic);
    expect(registeredTopics(controller.requests, "ses_controller_notices")).toContain(topic);
  });

  test("closes its controller-topic subscription once a later controller takes the role: it unregisters the topic, and the later controller keeps its own", async () => {
    const topic = "notifications.legion.omp.controller";
    const first = await launchedController({ sessionId: "ses_controller_first" });
    const ticks: (() => void)[] = [];
    const refused = Promise.withResolvers<void>();
    const firstContext = first.context("ses_controller_first");
    await startOperatorController(first, {
      ...firstContext,
      setInterval: (callback) => ticks.push(callback),
      ui: {
        notify: (message) => {
          if (message.includes("this session no longer holds it")) refused.resolve();
        },
      },
    });
    expect(await followedTopics(first, firstContext)).toContain(topic);
    // A later `legion controller start`: a second session registers and takes the role. It is
    // another process, so this one's record of the session it bootstrapped does not apply to it.
    envoyPluginInterface().bootstrappedSession.file = undefined;
    const second = await createPi();
    legionExtension(second.pi);
    const secondContext = first.context("ses_controller_second");
    await startOperatorController(second, secondContext);

    // The first session's next heartbeat finds the role held by the second and is refused.
    for (const tick of ticks) tick();
    await refused.promise;

    // The replaced session takes the topic out of its interest, so the listener drops it from
    // the filter its consumer is built on and nothing more is relayed to it on the lane.
    expect(unregisteredTopics(first.requests, "ses_controller_first")).toEqual([[topic]]);
    expect(await followedTopics(first, firstContext)).not.toContain(topic);
    // The session that took the role keeps the lane: registered, followed, and never handed back.
    expect(registeredTopics(first.requests, "ses_controller_second")).toContain(topic);
    expect(await followedTopics(second, secondContext)).toContain(topic);
    expect(unregisteredTopics(first.requests, "ses_controller_second")).toEqual([]);
  });

  test("a replaced controller that is resumed takes no controller wakes", async () => {
    const topic = "notifications.legion.omp.controller";
    let replaced = false;
    // The daemon refuses the first session's capability once a later start replaced it.
    const first = await launchedController({
      sessionId: "ses_controller_first",
      register: (body) =>
        replaced && body.sessionId === "ses_controller_first"
          ? Response.json({ error: "Invalid boot token" }, { status: 403 })
          : undefined,
    });
    await startOperatorController(first, first.context("ses_controller_first"));
    // A later `legion controller start` takes the role, in another process.
    envoyPluginInterface().bootstrappedSession.file = undefined;
    const second = await createPi();
    legionExtension(second.pi);
    await startOperatorController(second, first.context("ses_controller_second"));
    replaced = true;

    // The first session's process died, and the session is resumed within the listener's reap
    // window: its transcript records the role claim, which the listener now refuses it.
    envoyPluginInterface().bootstrappedSession.file = undefined;
    // Only the resumed instance registers from here on; the first instance's registrations came
    // before this point.
    const requestsBeforeResume = first.requests.length;
    const resumed = await createPi();
    legionExtension(resumed.pi);
    const context = first.context("ses_controller_first");
    const { notices } = await startRefusedController(resumed, {
      ...context,
      sessionManager: {
        ...context.sessionManager,
        getBranch: () => [
          { type: "custom", customType: "envoy-role-claim", data: { role: first.token } },
        ],
      },
    });
    expect(notices).toEqual([
      claimRefused("POST /legion/v1/claims/register failed with 403: Invalid boot token"),
    ]);

    // One soft claim, and it names the process that made it: the client instance the resumed
    // process registered this session id under, never a literal id — the claim the first process
    // made under that same id carries its own.
    expect(
      first.requests.filter(
        (request) =>
          request.path === "/v1/roles/set" &&
          JSON.stringify(request.body) ===
            JSON.stringify({
              session_id: "ses_controller_first",
              role: first.token,
              soft: true,
              client_instance_id: registeredClientInstance(first.requests, "ses_controller_first"),
            })
      )
    ).toHaveLength(1);
    // The registration the resumed session makes is the filter its consumer is built from: it
    // names its own agent subject and not the lane, so no controller wake is relayed to it. The
    // lane comes back into the follow set from the listener's registry, as any stored interest
    // does, and a registration leaves out every topic the session holds no role for
    // (`reachesPrivateStreamSubject`), which is also what the listener refuses it.
    const resumedRegistration = registeredTopics(
      first.requests.slice(requestsBeforeResume),
      "ses_controller_first"
    );
    expect(resumedRegistration).toContain("notifications.agent.ses_controller_first");
    expect(resumedRegistration).not.toContain(topic);
  });

  // The daemon tells the controller it launches the project's Slack channels as
  // LEGION_SLACK_CHANNELS, always set, empty for none. That session follows each channel's
  // mention topic for as long as it holds the controller role, and registers it with the listener
  // for that long: the listener builds the session's one consumer out of the topics it
  // registered, so that registration is the only way a mention reaches it (INFRA-771). The end of
  // the role hands every one of them back. A resume drops any Slack topic an earlier session
  // registered for a channel the list does not name before it restores the rest. So a resumed
  // controller hears the list it is launched with and no other: a channel taken off the project,
  // or given to another project's controller, is not heard here again. Any other controller
  // hears no Slack channel at all, whatever it inherited: the daemon names a project's channels to
  // its own controller alone.
  describe("the project's Slack channels", () => {
    const mention = (channel: string) => `notifications.slack.*.${channel}.mention`;
    /** The Slack topics among `topics`, in the order they were given in. */
    const slackAmong = (topics: readonly string[]) =>
      topics.filter((topic) => topic.startsWith("notifications.slack."));
    const registeredSlack = (requests: DaemonRequest[]) =>
      requests.filter(
        (request) =>
          request.path === "/v1/interests/subscribe" &&
          JSON.stringify(request.body).includes("notifications.slack.")
      );
    /** A new Oh My Pi process resuming `sessionId`, whose transcript records the role claim, under
     * the channels its launch names. */
    const resume = async (first: LaunchedController, sessionId: string, channels: string) => {
      envoyPluginInterface().bootstrappedSession.file = undefined;
      process.env.LEGION_SLACK_CHANNELS = channels;
      const resumed = await createPi();
      legionExtension(resumed.pi);
      const context = first.context(sessionId);
      await resumed.handlers.get("session_start")?.(
        {},
        {
          ...context,
          sessionManager: {
            ...context.sessionManager,
            getBranch: () => [
              { type: "custom", customType: "envoy-role-claim", data: { role: first.token } },
            ],
          },
        }
      );
      return resumed;
    };

    test("the daemon's controller registers each channel's mentions while it holds its role, and once the role ends unregisters them with its lane and registers neither again", async () => {
      const lane = "notifications.legion.omp.controller";
      const controller = await daemonController("ses_controller_slack", "C00000000,G00000001");
      const ticks: (() => void)[] = [];
      const refused = Promise.withResolvers<void>();
      const context = controller.context("ses_controller_slack");
      await controller.handlers.get("session_start")?.(
        {},
        {
          ...context,
          setInterval: (callback) => ticks.push(callback),
          ui: {
            notify: (message) => {
              if (message.includes("this session no longer holds it")) refused.resolve();
            },
          },
        }
      );

      expect(controller.exits).toEqual([]);
      const held = registeredTopics(controller.requests, "ses_controller_slack");
      expect(slackAmong(held)).toEqual([mention("C00000000"), mention("G00000001")]);
      expect(held).toContain(lane);
      expect(slackAmong(await followedTopics(controller, context))).toEqual([
        mention("C00000000"),
        mention("G00000001"),
      ]);

      // Another session takes the controller role, and this one's next heartbeat is refused.
      envoyPluginInterface().bootstrappedSession.file = undefined;
      const second = await createPi();
      legionExtension(second.pi);
      await second.handlers.get("session_start")?.({}, controller.context("ses_controller_other"));
      for (const tick of ticks) tick();
      await refused.promise;
      // Every continuation of that heartbeat settles before the next macrotask: the role's end
      // closes its topics and hands them back there.
      await new Promise<void>((resolve) => setImmediate(resolve));
      // One more heartbeat, which registers whatever the session holds now.
      const requestsBeforeEnd = controller.requests.length;
      for (const tick of ticks) tick();
      await new Promise<void>((resolve) => setImmediate(resolve));

      // The role's lane and its channels go back to the listener together, and the registration
      // that follows carries neither: the session's consumer takes no mention and no wake again.
      expect(unregisteredTopics(controller.requests, "ses_controller_slack")).toEqual([
        [lane, mention("C00000000"), mention("G00000001")],
      ]);
      const afterEnd = registeredTopics(
        controller.requests.slice(requestsBeforeEnd),
        "ses_controller_slack"
      );
      expect(afterEnd).toContain("notifications.agent.ses_controller_slack");
      expect(afterEnd).not.toContain(lane);
      expect(slackAmong(afterEnd)).toEqual([]);
    });

    test("a resumed controller takes the list it is launched with: a removed channel, and every channel of an emptied list, are no longer heard", async () => {
      const first = await daemonController("ses_controller_slack_resume", "C00000000,G00000001");
      await first.handlers.get("session_start")?.({}, first.context("ses_controller_slack_resume"));

      for (const [channels, want] of [
        ["G00000001", [mention("G00000001")]],
        ["", []],
      ] as const) {
        const before = first.requests.length;
        await resume(first, "ses_controller_slack_resume", channels);
        // What the resumed process registered, which is what its consumer is filtered on.
        const registered = registeredTopics(
          first.requests.slice(before),
          "ses_controller_slack_resume"
        );
        expect(registered).toContain("notifications.agent.ses_controller_slack_resume");
        expect(slackAmong(registered)).toEqual([...want]);
      }
    });

    // A Slack topic subscribed by hand is registered with the listener, which restores it at every
    // resume. The resumed controller drops one whose channel its list does not name before it
    // restores anything, so it is never delivered; the session's other interests come back.
    test("a resume unregisters a Slack topic an earlier session subscribed to by hand for a channel its list does not name, and never hears it", async () => {
      const old = mention("COLD00001");
      const kept = "notifications.dispatch.issue.LEGION-1.>";
      const first = await daemonController("ses_controller_slack_old", "");
      await first.handlers.get("session_start")?.({}, first.context("ses_controller_slack_old"));
      const subscribe = first.tools.find((tool) => tool.name === "envoy_subscribe");
      if (subscribe === undefined) throw new Error("envoy_subscribe was not registered");
      await subscribe.execute(
        "subscribe-by-hand",
        { topics: [old, kept] },
        undefined,
        undefined,
        first.context("ses_controller_slack_old")
      );
      expect(registeredSlack(first.requests)).toHaveLength(1);

      const requestsBefore = first.requests.length;
      await resume(first, "ses_controller_slack_old", "");

      // What the resumed process registered: its consumer's filter, so the one list that decides
      // what reaches it. The dropped Slack topic is not on it; the session's other interest is.
      const resumed = registeredTopics(
        first.requests.slice(requestsBefore),
        "ses_controller_slack_old"
      );
      expect(resumed).not.toContain(old);
      expect(resumed).toContain(kept);
      const unsubscribed = first.requests
        .slice(requestsBefore)
        .filter((request) => request.path === "/v1/interests/unsubscribe");
      expect(unsubscribed).toEqual([
        {
          path: "/v1/interests/unsubscribe",
          body: { session_id: "ses_controller_slack_old", topics: [old] },
        },
      ]);
    });

    // A Slack topic the listener restores is a plain interest, which outlives the controller
    // role, so a resumed controller drops every one, a listed channel's team-qualified topic
    // included, and registers its channels only through the topics its role owns: once another
    // session takes the role, the old session registers no Slack topic at all.
    test("a resume drops a listed channel's persisted Slack interest too, so losing the role leaves no Slack subscription", async () => {
      const persisted = "notifications.slack.T00000000.C00000000.mention";
      const first = await daemonController("ses_controller_slack_owned", "");
      await first.handlers.get("session_start")?.({}, first.context("ses_controller_slack_owned"));
      const subscribe = first.tools.find((tool) => tool.name === "envoy_subscribe");
      if (subscribe === undefined) throw new Error("envoy_subscribe was not registered");
      await subscribe.execute(
        "subscribe-by-hand",
        { topics: [persisted] },
        undefined,
        undefined,
        first.context("ses_controller_slack_owned")
      );

      envoyPluginInterface().bootstrappedSession.file = undefined;
      process.env.LEGION_SLACK_CHANNELS = "C00000000";
      const requestsBefore = first.requests.length;
      const ticks: (() => void)[] = [];
      const refused = Promise.withResolvers<void>();
      const resumed = await createPi();
      legionExtension(resumed.pi);
      const context = first.context("ses_controller_slack_owned");
      await resumed.handlers.get("session_start")?.(
        {},
        {
          ...context,
          setInterval: (callback) => ticks.push(callback),
          ui: {
            notify: (message) => {
              if (message.includes("this session no longer holds it")) refused.resolve();
            },
          },
          sessionManager: {
            ...context.sessionManager,
            getBranch: () => [
              { type: "custom", customType: "envoy-role-claim", data: { role: first.token } },
            ],
          },
        }
      );
      // What the resumed process registered, which is what its own consumer is filtered on: the
      // listed channel's role-owned topic, and no restored one.
      const owned = () =>
        slackAmong(
          registeredTopics(first.requests.slice(requestsBefore), "ses_controller_slack_owned")
        );
      expect(owned()).toEqual([mention("C00000000")]);
      expect(
        first.requests
          .slice(requestsBefore)
          .filter((request) => request.path === "/v1/interests/unsubscribe")
      ).toEqual([
        {
          path: "/v1/interests/unsubscribe",
          body: { session_id: "ses_controller_slack_owned", topics: [persisted] },
        },
      ]);

      envoyPluginInterface().bootstrappedSession.file = undefined;
      const second = await createPi();
      legionExtension(second.pi);
      await second.handlers.get("session_start")?.({}, first.context("ses_controller_slack_other"));
      const requestsBeforeEnd = first.requests.length;
      for (const tick of ticks) tick();
      await refused.promise;
      await new Promise<void>((resolve) => setImmediate(resolve));
      // One more heartbeat registers whatever the session holds once the role has ended.
      for (const tick of ticks) tick();
      await new Promise<void>((resolve) => setImmediate(resolve));

      // The role's end hands back everything it owned: its lane and the listed channel's topic.
      expect(unregisteredTopics(first.requests.slice(requestsBeforeEnd))).toEqual([
        ["notifications.legion.omp.controller", mention("C00000000")],
      ]);
      expect(owned()).toEqual([]);
    });

    test("an operator's controller hears no Slack channel, whatever LEGION_SLACK_CHANNELS it inherited", async () => {
      process.env.LEGION_SLACK_CHANNELS = "C00000001";
      const controller = await launchedController({ sessionId: "ses_controller_operator_slack" });
      const context = controller.context("ses_controller_operator_slack");
      await startOperatorController(controller, context);

      expect(controller.exits).toEqual([]);
      const registered = registeredTopics(controller.requests, "ses_controller_operator_slack");
      expect(registered).toContain("notifications.legion.omp.controller");
      expect(slackAmong(registered)).toEqual([]);
      expect(slackAmong(await followedTopics(controller, context))).toEqual([]);
    });

    for (const [name, channels, why] of [
      [
        "without the variable",
        undefined,
        "LEGION_SLACK_CHANNELS is required for the controller the daemon launches",
      ],
      [
        "with an entry that is not a channel id",
        "C00000000,general",
        'LEGION_SLACK_CHANNELS entry "general" is not a Slack channel id (C or G, then capital letters and digits)',
      ],
    ] as const) {
      test(`the daemon's controller ${name} refuses its claim and exits`, async () => {
        const controller = await daemonController("ses_controller_slack_bad", channels);
        // The test's exit hook throws in place of exiting; the throw ends the handler.
        const { errors } = await loggedErrors(() =>
          Promise.resolve(
            controller.handlers.get("session_start")?.(
              {},
              controller.context("ses_controller_slack_bad")
            )
          ).catch(() => undefined)
        );
        expect(errors.join("\n")).toContain(why);
        expect(controller.exits).toEqual([1]);
        expect(controller.requests.map((request) => request.path)).not.toContain(
          "/legion/v1/claims/register"
        );
      });
    }
  });

  // The project's watched workflows, which the daemon names in the controller's registration
  // (`watchedWorkflows`) under both launch forms. The controller follows one default-branch topic
  // for each event of each entry, for as long as it holds its role, subscribed once the rest of
  // its claim is done and never registered as a plain interest, so the role's end hands them back
  // with its lane. Envoy's answer to one of them stops nothing of the claim: a topic the edge
  // refuses for the session's projects is dropped and named to the session, as pi-envoy drops any
  // such topic, and one the edge withholds while it cannot read the project's repositories (503
  // `repositories_unknown`) is named to the session and registered again after a growing wait. A
  // resumed controller drops every such topic its stored row holds before it claims, since the
  // edge judges that row's GitHub topics at each registration: a restored one would refuse the
  // role claim and the notice lane through such an outage. A process keeps the list its first
  // registration names for its whole life, as it keeps its Slack channels.
  describe("watched workflows", () => {
    const lane = "notifications.legion.omp.controller";
    const mention = slackMentionTopic("C00000000");
    const nightly: WatchedWorkflow = {
      owner: "acme",
      repo: "widgets",
      workflow: "nightly.yaml",
      events: ["schedule", "workflow_dispatch"],
    };
    const release: WatchedWorkflow = {
      owner: "acme",
      repo: "gadgets",
      workflow: "release.yml",
      events: ["push"],
    };
    const scheduled = githubDefaultBranchWorkflowSubject(
      "acme",
      "widgets",
      "nightly.yaml",
      "completed",
      "schedule"
    );
    const dispatched = githubDefaultBranchWorkflowSubject(
      "acme",
      "widgets",
      "nightly.yaml",
      "completed",
      "workflow_dispatch"
    );
    const pushed = githubDefaultBranchWorkflowSubject(
      "acme",
      "gadgets",
      "release.yml",
      "completed",
      "push"
    );
    /** The watched workflows' topics among `topics`, in the order they were given in. */
    const watchedAmong = (topics: readonly string[]) =>
      topics.filter((topic) => isGithubDefaultBranchWorkflowSubject(topic));
    const topicsOf = (body: Record<string, unknown> | undefined): readonly unknown[] =>
      Array.isArray(body?.topics) ? body.topics : [];
    /** What the controller's process told its session of its watched workflows, with each
     * message's delivery. */
    const toldWatched = (controller: LaunchedController) =>
      controller.sentMessages.flatMap((message, at) =>
        "customType" in message && message.customType === "legion-watched-workflows"
          ? [{ content: String(message.content), options: controller.sentMessageOptions[at] }]
          : []
      );
    /** Every text the session was shown as a message or a held notice: Envoy holds a notice for
     * a host that is not settled, which these contexts never are, in the session's transcript. */
    const shown = (controller: LaunchedController): string[] => [
      ...controller.sentMessages.flatMap((message) =>
        "content" in message && typeof message.content === "string" ? [message.content] : []
      ),
      ...controller.entries.flatMap(({ data }) =>
        typeof data === "object" && data !== null && "content" in data ? [String(data.content)] : []
      ),
    ];
    /** The edge listener's 503 to a registration while it cannot read the project's
     * repositories. */
    const repositoriesUnknown = () =>
      Response.json(
        { error: "the project's repositories could not be read", reason: "repositories_unknown" },
        { status: 503 }
      );

    test("watched workflows: the daemon's controller registers each entry's topics while it holds its role, and unregisters them when the role ends", async () => {
      const controller = await daemonController("ses_controller_watched", "", {
        watchedWorkflows: [nightly],
      });
      const ticks: (() => void)[] = [];
      const refused = Promise.withResolvers<void>();
      const context = controller.context("ses_controller_watched");
      await controller.handlers.get("session_start")?.(
        {},
        {
          ...context,
          setInterval: (callback) => ticks.push(callback),
          ui: {
            notify: (message) => {
              if (message.includes("this session no longer holds it")) refused.resolve();
            },
          },
        }
      );
      await until("the registration that carries both watched topics", () =>
        registeredTopics(controller.requests, "ses_controller_watched").includes(dispatched)
      );

      expect(controller.exits).toEqual([]);
      const held = registeredTopics(controller.requests, "ses_controller_watched");
      expect(watchedAmong(held)).toEqual([scheduled, dispatched]);
      expect(held).toContain(lane);
      expect(watchedAmong(await followedTopics(controller, context))).toEqual([
        scheduled,
        dispatched,
      ]);

      // Another session takes the controller role, and this one's next heartbeat is refused.
      envoyPluginInterface().bootstrappedSession.file = undefined;
      const second = await createPi();
      legionExtension(second.pi);
      await second.handlers.get("session_start")?.({}, controller.context("ses_controller_other"));
      for (const tick of ticks) tick();
      await refused.promise;
      await turn();
      const requestsBeforeEnd = controller.requests.length;
      for (const tick of ticks) tick();
      await turn();

      // The role's lane and its watched topics go back to the listener together, and the
      // registration that follows carries none of them.
      expect(unregisteredTopics(controller.requests, "ses_controller_watched")).toEqual([
        [lane, scheduled, dispatched],
      ]);
      const afterEnd = registeredTopics(
        controller.requests.slice(requestsBeforeEnd),
        "ses_controller_watched"
      );
      expect(afterEnd).toContain("notifications.agent.ses_controller_watched");
      expect(afterEnd).not.toContain(lane);
      expect(watchedAmong(afterEnd)).toEqual([]);
      expect(watchedAmong(await followedTopics(controller, context))).toEqual([]);
    });

    test("watched workflows: the operator's controller subscribes its registration's list", async () => {
      const controller = await launchedController({
        sessionId: "ses_controller_operator_watched",
        watchedWorkflows: [nightly, release],
      });
      const context = controller.context("ses_controller_operator_watched");
      expect(await startOperatorController(controller, context)).toEqual([]);
      await until("the registration that carries the three watched topics", () =>
        registeredTopics(controller.requests, "ses_controller_operator_watched").includes(pushed)
      );

      expect(controller.exits).toEqual([]);
      expect(
        watchedAmong(registeredTopics(controller.requests, "ses_controller_operator_watched"))
      ).toEqual([scheduled, dispatched, pushed]);
      expect(watchedAmong(await followedTopics(controller, context))).toEqual([
        scheduled,
        dispatched,
        pushed,
      ]);
      // The lane is registered, with the role claim, before any watched topic is.
      const registrations = interestTopics(
        controller.requests,
        "/v1/interests/subscribe",
        "ses_controller_operator_watched"
      );
      const laneAt = registrations.findIndex((topics) => topics.includes(lane));
      expect(laneAt).toBeGreaterThanOrEqual(0);
      expect(registrations.findIndex((topics) => watchedAmong(topics).length > 0)).toBeGreaterThan(
        laneAt
      );
      expect(toldWatched(controller)).toEqual([]);
    });

    test("watched workflows: a resumed controller drops the watched topics its stored row holds before it claims, and subscribes only its registration's list", async () => {
      let resumed = false;
      let withheldAfterResume = 0;
      const controller: LaunchedController = await daemonController(
        "ses_controller_watched_resume",
        "",
        {
          watchedWorkflows: [nightly],
          // The project's list has changed by the time the session is resumed.
          register: () =>
            resumed
              ? Response.json({ ...controller.registration, watchedWorkflows: [release] })
              : undefined,
          // From the resume on, the edge cannot read the repository of the first launch's
          // entry, and answers 503 to a registration that carries one of its topics.
          answer: (route, body) => {
            if (!resumed || route !== "/v1/interests/subscribe") return undefined;
            const topics = topicsOf(body);
            if (!topics.includes(scheduled) && !topics.includes(dispatched)) return undefined;
            withheldAfterResume += 1;
            return repositoriesUnknown();
          },
        }
      );
      await controller.handlers.get("session_start")?.(
        {},
        controller.context("ses_controller_watched_resume")
      );
      await until("the first launch's watched registration", () =>
        registeredTopics(controller.requests, "ses_controller_watched_resume").includes(dispatched)
      );

      // A new Oh My Pi process resumes the session: its transcript records the role claim, and
      // the listener's stored row holds the first launch's watched topics.
      envoyPluginInterface().bootstrappedSession.file = undefined;
      resumed = true;
      const requestsBefore = controller.requests.length;
      const resumedProcess = await createPi();
      legionExtension(resumedProcess.pi);
      const context = controller.context("ses_controller_watched_resume");
      const resumedContext: SessionContext = {
        ...context,
        sessionManager: {
          ...context.sessionManager,
          getBranch: () => [
            { type: "custom", customType: "envoy-role-claim", data: { role: controller.token } },
          ],
        },
      };
      await resumedProcess.handlers.get("session_start")?.({}, resumedContext);
      await until("the resumed process's watched registration", () =>
        registeredTopics(
          controller.requests.slice(requestsBefore),
          "ses_controller_watched_resume"
        ).includes(pushed)
      );

      const resumedRequests = controller.requests.slice(requestsBefore);
      const removal = resumedRequests.findIndex(
        (request) => request.path === "/v1/interests/unsubscribe"
      );
      expect(removal).toBeGreaterThanOrEqual(0);
      expect(
        resumedRequests.findIndex((request) => request.path === "/v1/roles/set")
      ).toBeGreaterThan(removal);
      expect(unregisteredTopics(resumedRequests, "ses_controller_watched_resume")).toEqual([
        [scheduled, dispatched],
      ]);
      // No registration of the resumed process carried the first launch's topics, so the edge
      // refused none of them, and the claim went through.
      expect(withheldAfterResume).toBe(0);
      expect(controller.exits).toEqual([]);
      expect(controller.holder()).toBe("ses_controller_watched_resume");
      expect(
        watchedAmong(registeredTopics(resumedRequests, "ses_controller_watched_resume"))
      ).toEqual([pushed]);
      expect(watchedAmong(await followedTopics(resumedProcess, resumedContext))).toEqual([pushed]);
    });

    // A later claim in the same process and the same session, here `/legion-claim-controller`
    // typed in the daemon's controller, whose registration names another list: the process keeps
    // the list its first registration named. Through the real Envoy plugin, the later claim's
    // watched task registers the first list's topics again, no registration carries a topic only
    // the new list names, and no watched topic leaves the listener's row.
    test("watched workflows: a later claim of the same session whose registration names another list registers the first list's topics again, never the new list's own, and unregisters nothing watched", async () => {
      const session = "ses_controller_watched_relisted";
      let typed = false;
      const controller: LaunchedController = await daemonController(session, "", {
        watchedWorkflows: [nightly],
        register: () =>
          typed
            ? Response.json({
                ...controller.registration,
                watchedWorkflows: [{ ...nightly, events: ["schedule"] }, release],
              })
            : undefined,
      });
      const context = controller.context(session);
      await controller.handlers.get("session_start")?.({}, context);
      await until("the first claim's watched registration", () =>
        registeredTopics(controller.requests, session).includes(dispatched)
      );

      typed = true;
      const requestsBefore = controller.requests.length;
      const claimCommand = controller.commands.find(
        (command) => command.name === "legion-claim-controller"
      );
      if (claimCommand === undefined)
        throw new Error("controller claim command was not registered");
      await claimCommand.handler("", commandContext(context));
      // The registrations after the later claim's ready: its watched task's, one per topic.
      const watchedRegistrations = () => {
        const requests = controller.requests.slice(requestsBefore);
        const ready = requests.findIndex((request) => request.path === "/legion/v1/claims/ready");
        if (ready === -1) return [];
        return interestTopics(requests.slice(ready + 1), "/v1/interests/subscribe", session);
      };
      await until(
        "the later claim's two watched registrations",
        () => watchedRegistrations().length >= 2
      );

      expect(controller.exits).toEqual([]);
      expect(controller.holder()).toBe(session);
      for (const topics of watchedRegistrations()) {
        expect(watchedAmong(topics)).toEqual([scheduled, dispatched]);
      }
      for (const topics of interestTopics(
        controller.requests,
        "/v1/interests/subscribe",
        session
      )) {
        expect(topics).not.toContain(pushed);
      }
      expect(watchedAmong(unregisteredTopics(controller.requests, session).flat())).toEqual([]);
      expect(watchedAmong(await followedTopics(controller, context))).toEqual([
        scheduled,
        dispatched,
      ]);
      expect(toldWatched(controller)).toEqual([]);
    });

    test("watched workflows: a topic the edge refuses 403 repository_not_in_project is dropped and named to the session, and the notice and Slack topics stay", async () => {
      let refusals = 0;
      const controller = await daemonController("ses_controller_watched_refused", "C00000000", {
        watchedWorkflows: [{ ...nightly, events: ["schedule"] }],
        answer: (route, body) => {
          if (route !== "/v1/interests/subscribe" || !topicsOf(body).includes(scheduled)) {
            return undefined;
          }
          refusals += 1;
          return Response.json(projectRefusal([scheduled]), { status: 403 });
        },
      });
      const ticks: (() => void)[] = [];
      const context: SessionContext = {
        ...controller.context("ses_controller_watched_refused"),
        setInterval: (callback) => ticks.push(callback),
      };
      await controller.handlers.get("session_start")?.({}, context);
      const refusedNotices = () =>
        shown(controller).filter((text) => text.includes("Envoy topics refused"));
      await until("the session told of the refused topic", () => refusedNotices().length > 0);
      // One more heartbeat: it registers what the session follows now, and asks for no refused
      // topic again.
      const registrationsBefore = interestTopics(controller.requests, "/v1/interests/subscribe");
      for (const tick of ticks) tick();
      await until(
        "the heartbeat's registration",
        () =>
          interestTopics(controller.requests, "/v1/interests/subscribe").length >
          registrationsBefore.length
      );
      await turn();

      expect(refusedNotices()).toHaveLength(1);
      expect(refusedNotices()[0]).toContain(scheduled);
      expect(refusedNotices()[0]).toContain("repository_not_in_project");
      expect(refusals).toBe(1);
      expect(controller.exits).toEqual([]);
      const followed = await followedTopics(controller, context);
      expect(followed).toContain(lane);
      expect(followed).toContain(mention);
      expect(followed).not.toContain(scheduled);
      const registered = registeredTopics(controller.requests, "ses_controller_watched_refused");
      expect(registered).toContain(lane);
      expect(registered).toContain(mention);
      expect(registered).not.toContain(scheduled);
      // Envoy named the refusal: the controller's process tells nothing of its own.
      expect(toldWatched(controller)).toEqual([]);
    });

    test("watched workflows: a registration the edge answers 503 repositories_unknown leaves the claim and the other topics, tells the session the entry, and registers the watched topic again until the edge takes it", async () => {
      let withholding = true;
      let withheld = 0;
      let taken = 0;
      const controller = await daemonController("ses_controller_watched_withheld", "C00000000", {
        watchedWorkflows: [{ ...nightly, events: ["schedule"] }],
        answer: (route, body) => {
          if (route !== "/v1/interests/subscribe" || !topicsOf(body).includes(scheduled)) {
            return undefined;
          }
          if (!withholding) {
            taken += 1;
            return undefined;
          }
          withheld += 1;
          return repositoriesUnknown();
        },
      });
      const context = controller.context("ses_controller_watched_withheld");
      await controller.handlers.get("session_start")?.({}, context);
      await until("the session told the withheld entry", () => toldWatched(controller).length > 0);

      const [waiting] = toldWatched(controller);
      for (const named of ["acme/widgets/nightly.yaml", scheduled, "repositories_unknown"]) {
        expect(waiting?.content).toContain(named);
      }
      expect(waiting?.options).toEqual({ deliverAs: "steer", triggerTurn: false });
      // The claim stands, and so do its other topics.
      expect(controller.exits).toEqual([]);
      expect(controller.holder()).toBe("ses_controller_watched_withheld");
      const followed = await followedTopics(controller, context);
      expect(followed).toContain(lane);
      expect(followed).toContain(mention);
      expect(followed).not.toContain(scheduled);

      withholding = false;
      await until("the watched topic registered again and taken", () => taken > 0);
      await until(
        "the session told that the topic landed",
        () => toldWatched(controller).length > 1
      );

      expect(withheld).toBeGreaterThan(0);
      const told = toldWatched(controller);
      expect(told).toHaveLength(2);
      expect(told[1]?.content).toContain(scheduled);
      expect(told[1]?.content).not.toContain("repositories_unknown");
      expect(told[1]?.options).toEqual({ deliverAs: "steer", triggerTurn: false });
      expect(await followedTopics(controller, context)).toEqual(
        expect.arrayContaining([lane, mention, scheduled])
      );
      expect(controller.exits).toEqual([]);
    });
  });

  // The subscription is the registration that carries the lane (INFRA-771), and the registration
  // needs the connection the session's relay subject rides on: here that connection is still
  // being redialled when a later controller takes the role. What the role's end leaves behind is
  // what this proves: the lane handed back to the listener, and in no registration after it.
  test("a controller whose role ends while its topic subscription is opening hands the lane back, and no registration after it carries the lane", async () => {
    const topic = "notifications.legion.omp.controller";
    const ticks: (() => void)[] = [];
    const refused = Promise.withResolvers<void>();
    const connectGate = Promise.withResolvers<void>();
    const reconnecting = Promise.withResolvers<void>();
    // Registration is where the claim stands when its connection drops: the role claim and the
    // topic's subscription follow, and the subscription waits for the reconnect.
    const first = await launchedController({
      sessionId: "ses_controller_first",
      register: () => {
        const live = natsConnections.find(
          (candidate) => candidate.name === "omp-ses_controller_first"
        );
        if (live !== undefined) live.closed = true;
        natsConnectGates.set("omp-ses_controller_first", () => connectGate.promise);
        reconnecting.resolve();
        return undefined;
      },
    });
    const firstContext = first.context("ses_controller_first");
    const starting = startOperatorController(first, {
      ...firstContext,
      setInterval: (callback) => ticks.push(callback),
      ui: {
        notify: (message) => {
          if (message.includes("this session no longer holds it")) refused.resolve();
        },
      },
    });
    await reconnecting.promise;
    // While the subscription waits, a later `legion controller start` takes the role, and the
    // first session's heartbeat is refused.
    envoyPluginInterface().bootstrappedSession.file = undefined;
    const second = await createPi();
    legionExtension(second.pi);
    await startOperatorController(second, first.context("ses_controller_second"));
    for (const tick of ticks) tick();
    await refused.promise;
    connectGate.resolve();
    await starting;
    await new Promise<void>((resolve) => setImmediate(resolve));

    expect(await followedTopics(first, firstContext)).not.toContain(topic);
    expect(unregisteredTopics(first.requests, "ses_controller_first")).toEqual([[topic]]);
    // The heartbeats that follow register what the session still holds, and the lane is not on
    // that list: the listener builds its consumer without it, so no wake reaches it again.
    const requestsBefore = first.requests.length;
    for (const tick of ticks) tick();
    await new Promise<void>((resolve) => setImmediate(resolve));
    const next = registeredTopics(first.requests.slice(requestsBefore), "ses_controller_first");
    expect(next).toContain("notifications.agent.ses_controller_first");
    expect(next).not.toContain(topic);
  });

  // A session that lost its role stops following its lane and hands it back. The machinery that
  // brings a session's inbound back after a dropped connection — the redial, and the
  // registration that follows it — must not bring the lane back with it (INFRA-771).
  test("a controller whose role ended does not take its lane back when its dropped connection reconnects", async () => {
    const topic = "notifications.legion.omp.controller";
    process.env.ENVOY_RESUBSCRIBE_DELAY_MS = "1";
    try {
      const first = await launchedController({ sessionId: "ses_controller_first" });
      const ticks: (() => void)[] = [];
      const refused = Promise.withResolvers<void>();
      const firstContext = first.context("ses_controller_first");
      await startOperatorController(first, {
        ...firstContext,
        setInterval: (callback) => ticks.push(callback),
        ui: {
          notify: (message) => {
            if (message.includes("this session no longer holds it")) refused.resolve();
          },
        },
      });
      // A later `legion controller start` takes the role, and the first session's heartbeat is
      // refused: the lane goes back to the listener.
      envoyPluginInterface().bootstrappedSession.file = undefined;
      const second = await createPi();
      legionExtension(second.pi);
      await startOperatorController(second, first.context("ses_controller_second"));
      for (const tick of ticks) tick();
      await refused.promise;
      await new Promise<void>((resolve) => setImmediate(resolve));
      expect(unregisteredTopics(first.requests, "ses_controller_first")).toEqual([[topic]]);
      // Everything the reconnect and the heartbeats register from here on.
      const requestsAfterEnd = first.requests.length;

      // The connection dies; the pump carrying the session's relay subject redials and opens it
      // again, and the heartbeat that follows registers what the session holds.
      const relaySubject = deliverSubject("ses_controller_first");
      const reopened = Promise.withResolvers<void>();
      natsSubscribeObserver = (subject) => {
        if (subject === relaySubject) reopened.resolve();
      };
      natsConnections.find((candidate) => candidate.name === "omp-ses_controller_first")?.drop();
      await reopened.promise;
      for (const tick of ticks) tick();
      await new Promise<void>((resolve) => setImmediate(resolve));

      // The session is on a live connection again, taking its relay subject, and the lane is
      // neither followed nor in the registration the listener builds its consumer from.
      const openSubjects = natsConnections
        .filter((candidate) => candidate.name === "omp-ses_controller_first" && !candidate.closed)
        .flatMap((connection) =>
          connection.subjects.filter((subject) => !connection.unsubscribed.includes(subject))
        );
      expect(openSubjects).toContain(relaySubject);
      expect(await followedTopics(first, firstContext)).not.toContain(topic);
      const next = registeredTopics(first.requests.slice(requestsAfterEnd), "ses_controller_first");
      expect(next).toContain("notifications.agent.ses_controller_first");
      expect(next).not.toContain(topic);
    } finally {
      delete process.env.ENVOY_RESUBSCRIBE_DELAY_MS;
    }
  });

  // The role ends first; then the session's connection dies and every redial fails for a while.
  // Neither the retries nor the resume that follows may bring the lane back into what the
  // session registers, which is the one list its consumer is built from (INFRA-771).
  test("a controller whose role ended keeps its lane out of every later retry's registration, and a resume does not get it back", async () => {
    const topic = "notifications.legion.omp.controller";
    process.env.ENVOY_RESUBSCRIBE_DELAY_MS = "1";
    try {
      let replaced = false;
      // The daemon refuses the first session's capability once a later start replaced it.
      const first = await launchedController({
        sessionId: "ses_controller_first",
        register: (body) =>
          replaced && body.sessionId === "ses_controller_first"
            ? Response.json({ error: "Invalid boot token" }, { status: 403 })
            : undefined,
      });
      const ticks: (() => void)[] = [];
      const refused = Promise.withResolvers<void>();
      await startOperatorController(first, {
        ...first.context("ses_controller_first"),
        setInterval: (callback) => ticks.push(callback),
        ui: {
          notify: (message) => {
            if (message.includes("this session no longer holds it")) refused.resolve();
          },
        },
      });
      // A later `legion controller start` takes the role, and this session's heartbeat is
      // refused: the lane goes back to the listener.
      envoyPluginInterface().bootstrappedSession.file = undefined;
      const second = await createPi();
      legionExtension(second.pi);
      await startOperatorController(second, first.context("ses_controller_second"));
      replaced = true;
      for (const tick of ticks) tick();
      await refused.promise;
      await new Promise<void>((resolve) => setImmediate(resolve));
      expect(unregisteredTopics(first.requests, "ses_controller_first")).toEqual([[topic]]);
      const requestsAfterEnd = first.requests.length;

      // The connection dies, and the redial fails.
      const failingConnect = Promise.withResolvers<void>();
      const reconnecting = Promise.withResolvers<void>();
      natsConnectGates.set("omp-ses_controller_first", () => {
        reconnecting.resolve();
        return failingConnect.promise;
      });
      natsConnections.find((candidate) => candidate.name === "omp-ses_controller_first")?.drop();
      await reconnecting.promise;
      await refused.promise;
      // Each retry schedules the next on the long interval, and the next reconnect succeeds.
      const relaySubject = deliverSubject("ses_controller_first");
      const reopened = Promise.withResolvers<void>();
      natsSubscribeObserver = (subject) => {
        if (subject === relaySubject) reopened.resolve();
      };
      const boundMs = timeLeft();
      jest.useFakeTimers();
      natsConnectGates.set("omp-ses_controller_first", async () => undefined);
      failingConnect.reject(new Error("nats: connection refused"));
      // The failed redial schedules the next one on the long interval. The clock moves until the
      // relay subject is subscribed again, not a fixed number of turns or timers: how many turns
      // the failure takes to reach `retryRelay`, and which other timers are set first, is the
      // code's business. Each turn yields to the event loop too (bun's fake clock does not own
      // `setImmediate`), so a step that waits on a macrotask still runs.
      let reopenedYet = false;
      void reopened.promise.then(() => {
        reopenedYet = true;
      });
      // turnsUntil takes a turn of the event loop after each move; a relay that never comes back
      // fails, by name, once the real time left before the row's deadline (`timeLeft`, read before
      // the fake clock starts) has passed.
      await turnsUntil(() => reopenedYet, "the relay subject subscribed again", {
        boundMs,
        each: () => {
          if (jest.getTimerCount() > 0) jest.advanceTimersByTime(60_000);
        },
      });
      jest.useRealTimers();
      await turn();
      for (const tick of ticks) tick();
      await turn();

      const openSubjects = natsConnections
        .filter((candidate) => candidate.name === "omp-ses_controller_first" && !candidate.closed)
        .flatMap((connection) =>
          connection.subjects.filter((subject) => !connection.unsubscribed.includes(subject))
        );
      expect(openSubjects).toContain(relaySubject);
      const afterRetries = registeredTopics(
        first.requests.slice(requestsAfterEnd),
        "ses_controller_first"
      );
      expect(afterRetries).toContain("notifications.agent.ses_controller_first");
      expect(afterRetries).not.toContain(topic);

      // The replaced session is resumed in a new process: nothing in the registry brings the
      // lane back into what it registers.
      envoyPluginInterface().bootstrappedSession.file = undefined;
      const requestsBeforeResume = first.requests.length;

      const resumed = await createPi();
      legionExtension(resumed.pi);
      const context = first.context("ses_controller_first");
      const { notices } = await startRefusedController(resumed, {
        ...context,
        sessionManager: {
          ...context.sessionManager,
          getBranch: () => [
            { type: "custom", customType: "envoy-role-claim", data: { role: first.token } },
          ],
        },
      });
      expect(notices).toEqual([
        claimRefused("POST /legion/v1/claims/register failed with 403: Invalid boot token"),
      ]);
      const resumedRegistration = registeredTopics(
        first.requests.slice(requestsBeforeResume),
        "ses_controller_first"
      );
      expect(resumedRegistration).toContain("notifications.agent.ses_controller_first");
      expect(resumedRegistration).not.toContain(topic);
    } finally {
      jest.useRealTimers();
      delete process.env.ENVOY_RESUBSCRIBE_DELAY_MS;
    }
  });

  test("a session switch in the controller registers the new session", async () => {
    const controller = await launchedController({ sessionId: "ses_controller_before" });
    await startOperatorController(controller, controller.context("ses_controller_before"));
    await controller.handlers.get("session_switch")?.(
      {},
      controller.context("ses_controller_after", "/tmp/ses_controller_after.jsonl")
    );

    const registrations = controller.requests.filter(
      (request) => request.path === "/legion/v1/claims/register"
    );
    expect(registrations.map((request) => JSON.stringify(request.body))).toEqual([
      expect.stringContaining('"sessionId":"ses_controller_before"'),
      expect.stringContaining('"sessionId":"ses_controller_after"'),
    ]);
    expect(daemonRequests(controller.requests).map((request) => request.path)).toEqual([
      "/legion/v1/claims/register",
      "/legion/v1/claims/register",
    ]);
  });

  // Oh My Pi runs one event's handlers extension by extension in manifest order (envoy.ts, then
  // legion.ts), awaiting each, but moves on to the next extension when a handler outlasts its
  // 30-second budget (`ExtensionRunner.emit` and `EXTENSION_HANDLER_TIMEOUT_MS`,
  // packages/coding-agent/src/extensibility/extensions/runner.ts at the pinned fork release), so a
  // slow rebind can still be running when legion.ts reclaims. Nothing may depend on the order.
  for (const order of ["envoy.ts", "legion.ts"] as const) {
    test(`keeps its controller topic open across /new and /resume when ${order} handles the switch first`, async () => {
      const topic = "notifications.legion.omp.controller";
      const controller = await launchedController({ sessionId: "ses_controller_before", order });
      const before = controller.context("ses_controller_before");
      await startOperatorController(controller, before);
      // The topic is open while the session follows it and the newest registration under the
      // session's own id carries it: the listener builds that session's consumer from that list,
      // so a switch that dropped either would leave the controller deaf on its lane.
      const openFor = async (sessionId: string, context: SessionContext) => {
        expect(await followedTopics(controller, context)).toContain(topic);
        const registered = registeredTopics(controller.requests, sessionId);
        expect(registered).toContain(`notifications.agent.${sessionId}`);
        expect(registered).toContain(topic);
      };
      await openFor("ses_controller_before", before);

      for (const sessionId of ["ses_controller_new", "ses_controller_resumed"] as const) {
        const reason = sessionId === "ses_controller_new" ? "new" : "resume";
        const context = controller.context(sessionId, `/tmp/${sessionId}.jsonl`);
        await controller.handlers.get("session_switch")?.({ reason }, context);
        await openFor(sessionId, context);
      }
    });
  }

  test("refuses before it registers when LEGION_PROJECT is not the daemon's project", async () => {
    // Registering replaces the running controller's session and secret, so a claim for another
    // project must stop before it.
    const controller = await launchedController({ sessionId: "ses_controller_other_project" });
    process.env.LEGION_PROJECT = "demo";

    const { notices } = await startRefusedController(
      controller,
      controller.context("ses_controller_other_project")
    );
    expect(notices).toEqual([
      claimRefused(
        "LEGION_PROJECT demo names controller role legion-demo-controller, but the daemon at http://daemon.test serves project OMP, whose controller role is legion-omp-controller"
      ),
    ]);
    expect(controller.requests.map((request) => request.path)).not.toContain(
      "/legion/v1/claims/register"
    );
    expect(controller.requests.map((request) => request.path)).not.toContain("/v1/roles/set");
    expect(natsConnections.flatMap((connection) => connection.subjects)).not.toContain(
      "notifications.legion.demo.controller"
    );
  });

  test("refuses before claiming the role when the registration names another controller role", async () => {
    const controller = await launchedController({
      sessionId: "ses_controller_other_role",
      daemonProject: "demo",
    });
    process.env.LEGION_PROJECT = "demo";

    const { notices } = await startRefusedController(
      controller,
      controller.context("ses_controller_other_role")
    );
    expect(notices).toEqual([
      claimRefused(
        "LEGION_PROJECT demo names controller role legion-demo-controller, but the daemon registered this controller as legion-omp-controller"
      ),
    ]);
    expect(controller.requests.map((request) => request.path)).not.toContain("/v1/roles/set");
    expect(natsConnections.flatMap((connection) => connection.subjects)).not.toContain(
      "notifications.legion.demo.controller"
    );
  });

  test("a controller without LEGION_PROJECT refuses before it registers", async () => {
    // Registering replaces the running controller's session and secret, so a claim that cannot
    // name its topic must stop before it.
    const controller = await launchedController({ sessionId: "ses_controller_no_project" });
    delete process.env.LEGION_PROJECT;

    const { notices } = await startRefusedController(
      controller,
      controller.context("ses_controller_no_project")
    );
    expect(notices).toEqual([claimRefused("LEGION_PROJECT is required for Legion")]);
    expect(controller.requests.map((request) => request.path)).not.toContain(
      "/legion/v1/claims/register"
    );
  });

  test("a refused capability is logged and shown as one warning, and the operator's session is not ended", async () => {
    const controller = await launchedController({
      sessionId: "ses_controller_replaced",
      register: () => Response.json({ error: "Invalid boot token" }, { status: 403 }),
    });

    const { notices, errors } = await startRefusedController(
      controller,
      controller.context("ses_controller_replaced")
    );
    expect(notices).toEqual([
      claimRefused("POST /legion/v1/claims/register failed with 403: Invalid boot token"),
    ]);
    expect(controller.exits).toEqual([]);
    expect(errors).toContain(
      "[legion] claims/register for the controller failed (403): Invalid boot token"
    );
    expect(controller.requests.map((request) => request.path)).not.toContain("/v1/roles/set");
  });

  // The daemon's detail is its own text: one that echoes the capability it was sent prints none of
  // it, in the log line or the notice, since the capability is held (#4140, P-k).
  test("a refusal whose detail echoes the capability prints none of it", async () => {
    const controller = await launchedController({
      sessionId: "ses_controller_echo",
      register: () =>
        Response.json({ error: `Invalid boot token ${CONTROLLER_SECRET}` }, { status: 403 }),
    });

    const { notices, errors } = await startRefusedController(
      controller,
      controller.context("ses_controller_echo")
    );
    expect(errors).toContain(
      "[legion] claims/register for the controller failed (403): Invalid boot token <withheld>"
    );
    const lines = [...errors, ...notices.map((notice) => String(notice.message))];
    for (const line of lines) expect(line).not.toContain(CONTROLLER_SECRET.slice(4, 18));
  });
});

/** The Envoy registration a role claim sends: the last `/v1/interests/subscribe` before the
 * `/v1/roles/set` claiming `role` (envoy.ts registers the session, then claims). The listener lists
 * a session under the title its latest registration carried. */
function registrationBeforeClaim(
  requests: readonly { readonly path: string; readonly body: unknown }[],
  role: string
): unknown {
  const claim = requests.findIndex(
    ({ path, body }) =>
      path === "/v1/roles/set" &&
      typeof body === "object" &&
      body !== null &&
      "role" in body &&
      body.role === role
  );
  if (claim === -1) throw new Error(`no role claim for ${role}`);
  const registration = requests
    .slice(0, claim)
    .findLast((request) => request.path === "/v1/interests/subscribe");
  if (registration === undefined) throw new Error(`no registration before the claim of ${role}`);
  return registration.body;
}

describe.skipIf(skip)("a Legion session's title", () => {
  test("a phase worker is titled by its role and issue before its role claim registers it with Envoy", async () => {
    const worker = await bootPane({ role: "implementer" });
    // The role is claimed at the session's first turn, so the registration that carries the
    // title to the listener is the one that claim sends.
    await firstTurn(worker);

    expect(worker.title.set).toEqual(["Legion implementer · REPO-43"]);
    expect(registrationBeforeClaim(worker.requests, worker.claimToken)).toMatchObject({
      title: "Legion implementer · REPO-43",
    });
  });

  test("the session's title file holds the Legion title for the pane's first dispatch command", async () => {
    const worker = await bootPane({ role: "implementer", sessionId: "ses_title_file" });

    expect(worker.title.set).toEqual(["Legion implementer · REPO-43"]);
    expect(readSessionTitle(sessionDirectory(process.env, "ses_title_file"))).toBe(
      "Legion implementer · REPO-43"
    );
  });

  test("a root architect is titled by its tree's issue", async () => {
    const pane = await bootPane({
      role: "architect",
      issue: "REPO-42",
      sessionId: "ses_root_title",
    });
    await firstTurn(pane);

    expect(pane.title.set).toEqual(["Legion architect · REPO-42"]);
    expect(registrationBeforeClaim(pane.requests, pane.claimToken)).toMatchObject({
      title: "Legion architect · REPO-42",
    });
  });

  test("a controller titles its lowercased project token with the canonical project spelling", async () => {
    // `legion controller start` gives the plugin LEGION_PROJECT=acme from controller.yaml's
    // project: ACME; Dispatch and Envoy must show the project as ACME.
    const controller = await launchedController({
      sessionId: "ses_acme_controller_title",
      project: "acme",
    });
    await startOperatorController(controller, controller.context("ses_acme_controller_title"));

    expect(controller.title.set).toEqual(["Legion controller · ACME"]);
    expect(registrationBeforeClaim(controller.requests, controller.token)).toMatchObject({
      title: "Legion controller · ACME",
    });
  });

  test("the controller titles the session a /new leaves it on", async () => {
    const controller = await launchedController({ sessionId: "ses_controller_title" });
    await startOperatorController(controller, controller.context("ses_controller_title"));

    expect(controller.title.set).toEqual(["Legion controller · OMP"]);
    expect(registrationBeforeClaim(controller.requests, controller.token)).toMatchObject({
      title: "Legion controller · OMP",
    });

    // `/new` clears the session manager's title in place and moves it to a fresh session.
    delete controller.title.name;
    delete controller.title.source;
    controller.requests.splice(0);
    await controller.handlers.get("session_switch")?.(
      { reason: "new" },
      controller.context("ses_controller_title_new")
    );

    expect(controller.title.set).toEqual(["Legion controller · OMP", "Legion controller · OMP"]);
    expect(registrationBeforeClaim(controller.requests, controller.token)).toMatchObject({
      session_id: "ses_controller_title_new",
      title: "Legion controller · OMP",
    });
  });

  test("a title a person chose is kept, and Envoy lists the session under it", async () => {
    const worker = await bootPane({
      role: "reviewer",
      title: { name: "Reviewing the flaky e2e", source: "user" },
    });
    await firstTurn(worker);

    expect(worker.title.set).toEqual([]);
    expect(registrationBeforeClaim(worker.requests, worker.claimToken)).toMatchObject({
      title: "Reviewing the flaky e2e",
    });
  });

  test("a title Oh My Pi generated from the first message gives way to the Legion title", async () => {
    const controller = await launchedController({ sessionId: "ses_controller_auto_title" });
    controller.title.name = "Legion Controller Start Procedure";
    controller.title.source = "auto";
    await startOperatorController(controller, controller.context("ses_controller_auto_title"));

    expect(controller.title.set).toEqual(["Legion controller · OMP"]);
    expect(registrationBeforeClaim(controller.requests, controller.token)).toMatchObject({
      title: "Legion controller · OMP",
    });
  });
});

describe.skipIf(skip)("the recreated-workspace notice", () => {
  const notices = (pane: ClaimPane) =>
    pane.sentMessages.flatMap((message, i) =>
      "customType" in message && message.customType === "legion-workspace-recreated"
        ? [{ message, options: pane.sentMessageOptions[i] }]
        : []
    );
  // A resumed session, its history uncompacted turns, whose role launcher said its workspace was
  // recreated: at session start the plugin saves one notice naming the issue's branch, and no
  // branch it assumes the repository's default to be, as a steer that starts no turn, so Oh My
  // Pi stores it ahead of the next turn whatever starts that turn.
  test("a resume told LEGION_WORKSPACE_RECREATED=true saves one notice ahead of its next turn", async () => {
    process.env.LEGION_WORKSPACE_RECREATED = "true";
    const history = [
      { type: "message", message: { role: "user", content: [{ type: "text", text: "TURN-1" }] } },
      {
        type: "message",
        message: { role: "assistant", content: [{ type: "text", text: "reply 1" }] },
      },
      { type: "message", message: { role: "user", content: [{ type: "text", text: "TURN-2" }] } },
      {
        type: "message",
        message: { role: "assistant", content: [{ type: "text", text: "reply 2" }] },
      },
    ];
    const pane = await bootPane({ role: "implementer", issue: "REPO-43", branch: history });
    expect(notices(pane)).toEqual([
      {
        message: {
          customType: "legion-workspace-recreated",
          content: expect.stringContaining("legion/REPO-43"),
          display: true,
          details: { id: expect.any(String) },
        },
        options: { deliverAs: "steer", triggerTurn: false },
      },
    ]);
    expect(JSON.stringify(notices(pane))).not.toMatch(/\bmain\b/);
    // The last handoff is a record on the issue, which the recreation did not touch.
    expect(JSON.stringify(notices(pane))).toContain(
      "dispatch handoff-read --issue REPO-43 --phase <phase>"
    );
  });

  test("a resume told false, or nothing, saves no notice", async () => {
    for (const value of ["false", undefined]) {
      if (value === undefined) delete process.env.LEGION_WORKSPACE_RECREATED;
      else process.env.LEGION_WORKSPACE_RECREATED = value;
      const pane = await bootPane({ role: "implementer", sessionId: `ses_recreated_${value}` });
      expect(notices(pane)).toEqual([]);
      expect(
        await pane.handlers.get("before_agent_start")?.({ prompt: "task" }, pane.context)
      ).toBeUndefined();
    }
  });

  // A session that is no Legion session is left alone even with the variable set: only the role
  // launcher sets it, beside the role variables, and pi-legion is inert outside a Legion session.
  test("a session that is no Legion session saves no notice", async () => {
    process.env.LEGION_WORKSPACE_RECREATED = "true";
    const fixture = await createPi({ bindEnvoy: false });
    legionExtension(fixture.pi);
    await fixture.handlers.get("session_start")?.({}, sessionContext("ses_person"));
    expect(fixture.sentMessages).toEqual([]);
    expect(
      await fixture.handlers.get("before_agent_start")?.(
        { prompt: "task" },
        sessionContext("ses_person")
      )
    ).toBeUndefined();
  });

  /** The pane's own notice id, its before_agent_start and context handlers, and a context whose
   * `getBranch()` returns what `branch()` does at each call. */
  const recoveryPane = async (branch: () => readonly unknown[]) => {
    process.env.LEGION_WORKSPACE_RECREATED = "true";
    const pane = await bootPane({ role: "implementer", issue: "REPO-43" });
    const sent = notices(pane)[0]?.message;
    const id =
      sent !== undefined && "details" in sent && typeof sent.details?.id === "string"
        ? sent.details.id
        : undefined;
    const beforeAgentStart = pane.handlers.get("before_agent_start");
    const requestOf = pane.handlers.get("context");
    if (id === undefined || beforeAgentStart === undefined || requestOf === undefined) {
      throw new Error("the pane sent no notice, or registered no before_agent_start or context");
    }
    const context = {
      ...pane.context,
      sessionManager: { ...pane.context.sessionManager, getBranch: branch },
    };
    return { pane, id, beforeAgentStart, requestOf, context };
  };
  const entry = (id: string) => ({
    type: "custom_message",
    customType: "legion-workspace-recreated",
    content: "Your workspace was recreated since your last turn: …",
    display: true,
    details: { id },
  });
  const copy = (id: string) => ({
    role: "custom",
    customType: "legion-workspace-recreated",
    content: "…",
    details: { id },
  });
  const task = { role: "user", content: [{ type: "text", text: "TURN-2" }] };
  const turn = (role: "user" | "assistant", text: string) => ({
    type: "message",
    message: { role, content: [{ type: "text", text }] },
  });

  // The daemon's next task is an RPC prompt, and Oh My Pi first recovers a failed last turn: an
  // empty `length` stop is dropped by moving the branch back to that turn's parent, which takes the
  // copy saved after it off the branch. before_agent_start runs after that recovery and puts the
  // notice into the run's messages when the branch no longer holds this process's copy; while the
  // branch holds it, nothing is added. Once the first run starts, nothing is owed. The recovery left
  // the saved copy in the live context, so from the re-send on each request keeps the first copy
  // alone, and before it no request is touched.
  test("a prompt whose recovery dropped the saved notice carries it again, once", async () => {
    let branch: readonly unknown[] = [];
    const { id, pane, beforeAgentStart, requestOf, context } = await recoveryPane(() => branch);
    branch = [
      turn("user", "TURN-1"),
      { type: "message", message: { role: "assistant", content: [], stopReason: "length" } },
      entry(id),
    ];

    expect(await beforeAgentStart({ prompt: "task" }, context)).toBeUndefined();
    expect(await requestOf({ messages: [copy(id), task, copy(id)] }, context)).toBeUndefined();
    branch = branch.slice(0, 1);
    expect(await beforeAgentStart({ prompt: "task" }, context)).toEqual({
      message: {
        customType: "legion-workspace-recreated",
        content: expect.stringContaining("from what was pushed to legion/REPO-43"),
        display: true,
        details: { id },
      },
    });
    await pane.handlers.get("agent_start")?.({}, context);
    expect(await beforeAgentStart({ prompt: "task" }, context)).toBeUndefined();
    expect(await requestOf({ messages: [copy(id), task, copy(id)] }, context)).toEqual({
      messages: [copy(id), task],
    });
    expect(await requestOf({ messages: [copy(id), task] }, context)).toBeUndefined();
  });

  test("a second request with another copy of the notice keeps the first request as its prefix", async () => {
    let branch: readonly unknown[] = [];
    const { id, beforeAgentStart, requestOf, context } = await recoveryPane(() => branch);
    branch = [entry(id)];
    const ctx = {
      ...context,
      model: {
        id: "gpt-6.2",
        api: "openai-responses",
        reasoning: true,
        thinking: { prefixBinding: true },
        compat: { supportsDeveloperRole: true },
      },
    };
    expect(await beforeAgentStart({ prompt: "task" }, ctx)).toBeUndefined();
    const notice = copy(id);
    const first = [notice, task];
    const firstResult = await requestOf({ messages: first }, ctx);
    expect(firstResult ?? { messages: first }).toEqual({ messages: [notice, task] });

    // Recovery took the saved copy off the branch, but the live messages still hold it.
    branch = [];
    expect(await beforeAgentStart({ prompt: "retry task" }, ctx)).toEqual({
      message: expect.objectContaining({ details: { id } }),
    });
    const duplicate = { ...notice, content: "The same notice sent again." };
    const nextTask = turn("user", "TURN-3").message;
    const second = [...first, duplicate, nextTask];
    expect(await requestOf({ messages: second }, ctx)).toEqual({
      messages: [...first, nextTask],
    });
  });

  // A session recreated twice carries the earlier recreation's notice in its history. When the
  // recovery drops this process's copy, that earlier notice is not it: the notice is sent again,
  // and the request filter leaves the earlier one where the history put it, keeping this process's
  // first copy too. The same holds when the earlier notice sits after the last good reply, as one
  // saved by a process lost before its turn's first reply does.
  test("a notice an earlier recreation saved does not stand in for this process's", async () => {
    let branch: readonly unknown[] = [];
    const { id, beforeAgentStart, requestOf, context } = await recoveryPane(() => branch);
    const earlier = "an-earlier-process";
    for (const recovered of [
      [turn("user", "TURN-1"), entry(earlier), turn("user", "X"), turn("assistant", "reply X")],
      [turn("user", "TURN-1"), turn("assistant", "reply 1"), entry(earlier), turn("user", "X")],
    ]) {
      branch = recovered;
      expect(await beforeAgentStart({ prompt: "task" }, context)).toEqual({
        message: expect.objectContaining({ details: { id } }),
      });
    }
    expect(
      await requestOf({ messages: [copy(earlier), copy(id), task, copy(id)] }, context)
    ).toEqual({ messages: [copy(earlier), copy(id), task] });
  });
});

// The model fallback (src/model-fallback.ts) as the entry wires it: every Legion role gets it, the
// architect and the controller included. Oh My Pi's router keeps every cooldown and chooses every
// route, so the entry records a content filter that ends a settled turn with Oh My Pi
// (`ctx.models.recordFailure`, of the route that served the turn) and does nothing else: it sets
// no model, writes no record of its own into the transcript and reads none back (R4 of
// dispatch://LINUX-2309/spec).
describe("the model fallback", () => {
  const OPUS = "anthropic/claude-opus-5-5";
  const SONNET = "anthropic/claude-sonnet-5";
  /** The custom entry type an earlier build of this plugin wrote its cooldown record under. */
  const EARLIER_RECORD = "legion-model-fallback";
  /** Anthropic's refusal text, as the provider ends a turn with it. */
  const REFUSAL_TEXT = "Refusal (reasoning_extraction): no";
  /** A settled turn a content filter ended after the model sent text, which Oh My Pi leaves where
   * it is; a new reply object each time, as each run's own reply is. The reply names the route
   * that produced it (`provider` and `model`), as Oh My Pi's `AssistantMessage` does. */
  const refused = (route = OPUS) => {
    const served = hostModel(route);
    return {
      messages: [
        {
          role: "assistant",
          provider: served.provider,
          model: served.id,
          content: [{ type: "text", text: "Looking at it." }],
          stopReason: "error",
          errorMessage: REFUSAL_TEXT,
        },
      ],
    };
  };
  /** The one failure the router is given for a refusal of `route`. */
  const failureOf = (route: string) => ({ model: route, failure: { reason: REFUSAL_TEXT } });
  /** A run `route` served that a content filter ended: the host's `assistant_message` of the
   * refused reply, which the agent loop awaits while that run still runs on its route, and then
   * the run's `agent_end`. */
  const refusedRun = async (
    pane: { readonly handlers: Map<string, Handler> },
    context: SessionContext,
    route = OPUS
  ): Promise<void> => {
    const end = refused(route);
    await hook(pane.handlers, "assistant_message")({ message: end.messages[0] }, context);
    await hook(pane.handlers, "agent_end")(end, context);
  };
  const records = (pane: { readonly entries: readonly AppendedEntry[] }) =>
    pane.entries.filter((saved) => saved.customType === EARLIER_RECORD);
  /** Every hook of the entry that an earlier build made its return from, run once. */
  const runHooks = async (
    pane: { readonly handlers: Map<string, Handler> },
    context: SessionContext
  ): Promise<void> => {
    await pane.handlers.get("before_agent_start")?.({ prompt: "task" }, context);
    await pane.handlers.get("context")?.({ messages: [] }, context);
  };

  // One rule for every fallback (dispatch://LINUX-2296/comment/7ff463a6-225f-4e14-9e4b-3f213e7eff98):
  // the router cools the route that failed and chooses the next run's.
  test("an architect's settled refusal is one failure recorded with Oh My Pi, and the entry sets no model and writes nothing", async () => {
    const pane = await bootPane({ role: "architect", issue: "REPO-42" });

    await refusedRun(pane, pane.context);
    await runHooks(pane, pane.context);

    expect(pane.models.failures).toEqual([failureOf(OPUS)]);
    expect(pane.models.set).toEqual([]);
    expect(records(pane)).toEqual([]);
  });

  test("a refusal of the route the router moved the session to is that route's failure, and a clean turn records nothing", async () => {
    const pane = await bootPane({ role: "implementer", issue: "REPO-43" });
    pane.models.current = SONNET;

    await refusedRun(pane, pane.context, SONNET);
    await hook(pane.handlers, "agent_end")(
      { messages: [{ role: "assistant", stopReason: "stop" }] },
      pane.context
    );

    expect(pane.models.failures).toEqual([failureOf(SONNET)]);
    expect(pane.models.set).toEqual([]);
  });

  /** The record an earlier build of this plugin left in a worker's transcript, its wait long
   * over. */
  const recorded = {
    type: "custom",
    customType: EARLIER_RECORD,
    data: {
      arming: { restoreTo: OPUS, entryId: "mc-fallback", dueAt: 1, cause: "refusal" },
      levels: { [OPUS]: 3 },
    },
  };

  test("a relaunched worker takes no return from a record an earlier build wrote, and records its own refusal with Oh My Pi", async () => {
    const pane = await bootPane({ role: "implementer", issue: "REPO-43", branch: [recorded] });
    pane.models.current = SONNET;

    await runHooks(pane, pane.context);
    expect(pane.models.set).toEqual([]);

    await refusedRun(pane, pane.context, SONNET);
    expect(pane.models.failures).toEqual([failureOf(SONNET)]);
    expect(records(pane)).toEqual([]);
  });

  /** The `model_change` entries an earlier build's fallback left on a branch: the model the
   * session ran on, and the host's walk off it two hours back. */
  const earlierFallback = [
    {
      type: "model_change",
      id: "mc-opus",
      timestamp: new Date(Date.now() - 3 * 3_600_000).toISOString(),
      model: OPUS,
      role: "default",
      resolvedModelIsFallback: false,
    },
    {
      type: "model_change",
      id: "mc-fallback",
      timestamp: new Date(Date.now() - 2 * 3_600_000).toISOString(),
      model: SONNET,
      role: "fallback",
      resolvedModelIsFallback: true,
    },
  ];

  test("a session change onto a branch an earlier fallback left moves no model, and the session's refusal is recorded", async () => {
    const pane = await bootPane({ role: "implementer", issue: "REPO-43" });
    pane.models.current = SONNET;
    const landed: SessionContext = {
      ...pane.context,
      sessionManager: { ...pane.context.sessionManager, getBranch: () => earlierFallback },
    };

    await pane.handlers.get("session_switch")?.({ reason: "switch" }, landed);
    await runHooks(pane, landed);
    await refusedRun(pane, landed, SONNET);

    expect(pane.models.set).toEqual([]);
    expect(pane.models.failures).toEqual([failureOf(SONNET)]);
    expect(records(pane)).toEqual([]);
  });

  test("a session that holds no Legion claim records nothing, and a claimed one records its refusal", async () => {
    const unclaimed = await claimPane({ role: "implementer", issue: "REPO-43" });
    await refusedRun(unclaimed, unclaimed.context);
    expect(unclaimed.models.failures).toEqual([]);
    expect(unclaimed.models.set).toEqual([]);
    expect(unclaimed.entries).toEqual([]);

    const claimed = await bootPane({ role: "implementer", issue: "REPO-44" });
    await refusedRun(claimed, claimed.context);
    expect(claimed.models.failures).toEqual([failureOf(OPUS)]);
  });

  // A controller registers its claim from its start command, not at `session_start`; its
  // refusals are recorded with Oh My Pi as any role's are, and nothing moves its model.
  test("a controller's refusal is recorded with Oh My Pi once its start command claims it, and no model is set", async () => {
    const sessionId = "ses_controller_fallback";
    const controller = await launchedController({ sessionId });
    const base = controller.context(sessionId);
    const session: SessionContext = {
      ...base,
      sessionManager: { ...base.sessionManager, getBranch: () => earlierFallback },
      models: routerModels(controller.models),
    };
    controller.models.current = SONNET;
    await controller.handlers.get("session_start")?.({}, session);

    expect(await runStartCommand(controller, session)).toEqual([]);
    await runHooks(controller, session);
    await refusedRun(controller, session, SONNET);

    expect(controller.models.failures).toEqual([failureOf(SONNET)]);
    expect(records(controller)).toEqual([]);
    expect(controller.models.set).toEqual([]);
  });
});

/**
 * The worker's watch on its own tool calls (INFRA-1274), as the entry wires it: which sessions
 * arm its sweep, what its `tool_call` handler does, and the whole ladder driven from the entry
 * against this faked host. The detector's own rules are `stall-watchdog.test.ts`'s, and each
 * collaborator's are its own test's; what is proven here is the wiring.
 */
describe("the stall watch the plugin's entry arms", () => {
  /** A call of a tool no deadline judges (`eval`, whose deadline the host may pause), as the
   * measured architect stall was. */
  const CODE = "while True:\n    pass\n";
  const stuckCall = {
    toolName: "eval",
    toolCallId: "toolu_stuck",
    input: { code: CODE },
  };

  /** The three numbers the watch runs on, set before an entry loads, since the entry reads them
   * once: a call no deadline judges is overdue 1 ms after its execution started, and each sweep
   * carries an overdue call one more step with no gap to wait out. */
  const shortLimits = (): void => {
    process.env.LEGION_STALL_CALL_BOUND_MS = "1";
    process.env.LEGION_STALL_CALL_GRACE_MS = "0";
    process.env.LEGION_STALL_STEP_MS = "0";
  };

  /** The agent's tree as the reader would report it: the agent itself and one child of the stuck
   * call. */
  const tree: StallProcessTree = {
    read: true,
    processes: [
      { pid: 11, command: "omp --mode rpc", startedAt: 1, state: "S", cpuMs: 10 },
      {
        pid: 12,
        command: "/usr/bin/python3 -u /tmp/omp-python-runner-1.py",
        startedAt: 2,
        state: "R",
        cpuMs: 20,
        toolCallId: stuckCall.toolCallId,
      },
    ],
  };

  /** The stall watch's process half, faked: the production one reads this machine's own `/proc`
   * and ends what it finds there, which no test may do. Each call it was asked to end goes to
   * `ended`. */
  const fakeProcesses = (ended: StallCall[]): StallWatchdogProcesses => ({
    tree: () => tree,
    endCall: (call) => {
      ended.push(call);
      return 1;
    },
  });

  /** The records the watch wrote to the session's transcript, in order. */
  const records = (entries: readonly AppendedEntry[]): StallWatchRecord[] =>
    entries
      .filter((entry) => entry.customType === STALL_WATCH_ENTRY)
      .map((entry) => entry.data as StallWatchRecord);

  /** Runs every interval callback a session armed, as the host does when its five seconds are up,
   * and waits for the sweep it started to have written `wanted` records in all. The host arms the
   * sweep with `void` and never awaits it — a step of the ladder can outlast the tick that armed
   * it — so there is no promise or event here to await, and each step crosses the teller's
   * publish before its record is written. The shared wait ends at the record, and its failure
   * names the records written by then. */
  const sweeps = async (
    intervals: readonly (() => void)[],
    entries: readonly AppendedEntry[],
    wanted: number
  ): Promise<StallWatchRecord[]> => {
    if (intervals.length === 0) throw new Error("this session armed no interval to sweep on");
    for (const tick of intervals) tick();
    return until(`the stall watch to have written ${wanted} records`, () => {
      const written = records(entries);
      return written.length >= wanted && written;
    }).catch((error: unknown) => {
      throw new Error(`${(error as Error).message}: it wrote ${JSON.stringify(records(entries))}`, {
        cause: error,
      });
    });
  };

  /** The clock the watch judges a call by is the machine's own (`Date.now` in the entry), so a
   * call is made overdue by moving the clock rather than by waiting: `afterEach` hands it back.
   * An hour is past every number this suite sets and past every default. */
  const anHourPasses = (): void => {
    setSystemTime(new Date(Date.now() + 3_600_000));
  };
  afterEach(() => {
    setSystemTime();
  });

  /** Hands the entry one call that starts and never returns, and then moves the clock past the
   * bound that judges it. */
  const callStarts = async (pane: ClaimPane, context = pane.context): Promise<void> => {
    await hook(pane.handlers, "tool_call")(stuckCall, context);
    await hook(pane.handlers, "tool_execution_start")(stuckCall, context);
    anHourPasses();
  };

  test("the tool_call handler records the call's arguments and returns at once: it awaits nothing, blocks nothing and revises nothing", async () => {
    shortLimits();
    setLegionStallProcessesForTests(() => fakeProcesses([]));
    const pane = await bootPane({
      role: "implementer",
      sessionId: "ses_stall_tool_call",
    });

    // legion.ts's own handler, not the pane's two run in turn: what is proven here is that this
    // one records before it returns, which the Envoy entry's handler ahead of it would otherwise
    // hide behind its own await.
    const toolCall = pane.handlersFor("tool_call").at(-1);
    if (toolCall === undefined) throw new Error("the entry registered no tool_call handler");
    const answer = toolCall(stuckCall, pane.context);
    // Still unawaited: the arguments are recorded already, so the execution start that follows in
    // this same tick finds that call and starts its clock rather than recording a second one from
    // its own, empty arguments — a handler that awaited anything first would lose both, and this
    // call would never be judged at all.
    await hook(pane.handlers, "tool_execution_start")(
      { toolName: "eval", toolCallId: stuckCall.toolCallId, args: {} },
      pane.context
    );
    // Nothing is blocked and no arguments are revised: the handler answers the host nothing.
    expect(await answer).toBeUndefined();
    anHourPasses();

    const { value: written } = await loggedWarnings(() => sweeps(pane.intervals, pane.entries, 1));
    const evidence = written[0] as StallEvidenceRecord;
    expect(evidence.kind).toBe("evidence");
    expect(evidence.tool).toBe("eval");
    // The digest the teller takes of those arguments, whitespace collapsed and bounded.
    expect(evidence.arguments).toContain('code="while True:');
  });

  test("a worker's session carries a stuck call up the whole ladder: the evidence, its own processes, the turn, then this process", async () => {
    shortLimits();
    const ended: StallCall[] = [];
    setLegionStallProcessesForTests(() => fakeProcesses(ended));
    let aborts = 0;
    const pane = await bootPane({
      role: "implementer",
      sessionId: "ses_stall_ladder",
      abort: () => {
        aborts += 1;
      },
    });
    await callStarts(pane);

    const { value: ladder } = await loggedWarnings(async () => {
      // The owner is told once, before any step, and the first step ends the call's own
      // processes; the turn, the process and the session go on.
      const first = await sweeps(pane.intervals, pane.entries, 2);
      expect(first.map((record) => record.kind)).toEqual(["evidence", "step"]);
      expect(ended.map((call) => call.toolCallId)).toEqual([stuckCall.toolCallId]);
      // The call is still open at the next sweep, so the second step ends the turn and sends the
      // session the message that starts the work again.
      await sweeps(pane.intervals, pane.entries, 3);
      expect(aborts).toBe(1);
      // And only then, the third: this process ends, which the daemon reads as a death.
      return sweeps(pane.intervals, pane.entries, 4);
    });

    expect(ladder.slice(1).map((record) => (record as StallStepTranscript).step)).toEqual([
      "end-processes",
      "abort-turn",
      "exit-process",
    ]);
    const restart = pane.sentMessages.filter(
      (message) => "customType" in message && message.customType === STALL_RESTART_MESSAGE
    );
    expect(restart).toHaveLength(1);
    expect(restart[0]).toMatchObject({ content: expect.stringContaining(stuckCall.toolCallId) });
    expect(pane.exits).toEqual([STALL_EXIT_CODE]);
    expect(
      JSON.parse(
        await readFile(stallExitsFile(pane.stateDir, classifySession(process.env)), "utf8")
      )
      // The file is named and stamped for this claim alone, so one worker's exits never spend
      // another's budget in a state directory several panes share.
    ).toMatchObject({ exits: 1, who: "repo-43-implementer" });
  });

  test("a root architect's session sweeps on the same interval", async () => {
    shortLimits();
    const ended: StallCall[] = [];
    setLegionStallProcessesForTests(() => fakeProcesses(ended));
    const pane = await bootPane({
      role: "architect",
      issue: "REPO-42",
      sessionId: "ses_stall_architect",
    });
    await callStarts(pane);

    const { value: written } = await loggedWarnings(() => sweeps(pane.intervals, pane.entries, 2));

    expect(written.map((record) => record.kind)).toEqual(["evidence", "step"]);
    expect((written[0] as StallEvidenceRecord).session).toBe("root-architect");
    expect(ended.map((call) => call.toolCallId)).toEqual([stuckCall.toolCallId]);
  });

  test("the controller's session arms a sweep of its own, which it has none of to report activity on", async () => {
    shortLimits();
    const ended: StallCall[] = [];
    setLegionStallProcessesForTests(() => fakeProcesses(ended));
    const controller = await launchedController({ sessionId: "ses_stall_controller" });
    const intervals: (() => void)[] = [];
    const context: SessionContext = {
      ...controller.context("ses_stall_controller"),
      setInterval: (callback) => {
        intervals.push(callback);
      },
    };
    await hook(controller.handlers, "session_start")({}, context);
    // Its `session_start` had no interval of its own before this change — the one the activity
    // report rides is armed in the non-controller branch — so a sweep here is this entry's, and
    // the records below are the proof that it runs.
    expect(intervals.length).toBeGreaterThan(0);

    await hook(controller.handlers, "tool_call")(stuckCall, context);
    await hook(controller.handlers, "tool_execution_start")(stuckCall, context);
    anHourPasses();
    const { value: written } = await loggedWarnings(() => sweeps(intervals, controller.entries, 2));

    // Its evidence is its own transcript and its log: the controller tells nobody, since the
    // role it would tell is the one its own session holds.
    expect(written.map((record) => record.kind)).toEqual(["evidence", "step"]);
    expect((written[0] as StallEvidenceRecord).session).toBe("controller");
    expect(ended.map((call) => call.toolCallId)).toEqual([stuckCall.toolCallId]);
  });

  test("a `task` subagent's session arms no sweep and records nothing: its last step would end the worker with it", async () => {
    shortLimits();
    setLegionStallProcessesForTests(() => fakeProcesses([]));
    const { childFile } = await createSubagentTranscriptPaths();
    const pane = await bootPane({
      role: "implementer",
      sessionId: "ses_stall_subagent",
      sessionFile: childFile,
    });

    await callStarts(pane);

    expect(pane.intervals).toEqual([]);
    expect(records(pane.entries)).toEqual([]);
  });

  test("a subagent's own call never reaches the worker's watch, whichever instance the host hands it to", async () => {
    shortLimits();
    const ended: StallCall[] = [];
    setLegionStallProcessesForTests(() => fakeProcesses(ended));
    const pane = await bootPane({ role: "implementer", sessionId: "ses_stall_parent" });
    // The host names the runner an event belongs to on the context it hands the handler. A
    // subagent's call recorded here would carry the worker to a step that ends the worker.
    const subagent: SessionContext = { ...pane.context, agent: { kind: "sub" } };

    await callStarts(pane, subagent);
    for (const tick of pane.intervals) tick();
    expect(records(pane.entries)).toEqual([]);

    // And a subagent's turn ending closes none of the worker's calls — the `task` call running
    // that subagent least of all, which is the one call a worker holds open the longest.
    await hook(pane.handlers, "tool_call")(
      { toolName: "task", toolCallId: "toolu_task", input: { prompt: "do the work" } },
      pane.context
    );
    await hook(pane.handlers, "tool_execution_start")(
      { toolName: "task", toolCallId: "toolu_task", args: {} },
      pane.context
    );
    await hook(pane.handlers, "turn_end")(
      { message: { role: "assistant", stopReason: "stop" } },
      subagent
    );
    anHourPasses();
    const { value: written } = await loggedWarnings(() => sweeps(pane.intervals, pane.entries, 2));

    expect(written.map((record) => record.kind)).toEqual(["evidence", "step"]);
    expect((written[0] as StallEvidenceRecord).tool).toBe("task");
    expect(ended.map((call) => call.toolCallId)).toEqual(["toolu_task"]);
  });

  test("a subagent's run settling closes none of the worker's calls, so its stuck one is still judged", async () => {
    shortLimits();
    const ended: StallCall[] = [];
    setLegionStallProcessesForTests(() => fakeProcesses(ended));
    const pane = await bootPane({ role: "implementer", sessionId: "ses_stall_sub_agent_end" });
    const subagent: SessionContext = { ...pane.context, agent: { kind: "sub" } };
    await callStarts(pane);

    // The second road a turn is closed by (the entry's `agent_end` handler): a run that
    // settled, which is what closes one that ended with no turn end of its own. A subagent's
    // run settles inside the worker's turn — the `task` call running it is still open — and
    // settling is the ordinary end of every subagent, so this arrives in every run that
    // delegates at all.
    await hook(pane.handlers, "agent_end")(
      { messages: [{ role: "assistant", stopReason: "stop" }] },
      subagent
    );

    // The worker's own stuck call is untouched by it: the next sweep tells its owner and steps.
    // Were that run's end taken for this session's, the call would be closed here and the sweep
    // would write nothing at all, which is the stall this change exists to end.
    const { value: written } = await loggedWarnings(() => sweeps(pane.intervals, pane.entries, 2));

    expect(written.map((record) => [record.kind, record.toolCallId])).toEqual([
      ["evidence", stuckCall.toolCallId],
      ["step", stuckCall.toolCallId],
    ]);
    expect(ended.map((call) => call.toolCallId)).toEqual([stuckCall.toolCallId]);
  });

  test("a subagent's run cancelled on its own closes none of the worker's calls, so its stuck one is still judged", async () => {
    shortLimits();
    const ended: StallCall[] = [];
    setLegionStallProcessesForTests(() => fakeProcesses(ended));
    const pane = await bootPane({ role: "implementer", sessionId: "ses_stall_sub_message_end" });
    const subagent: SessionContext = { ...pane.context, agent: { kind: "sub" } };
    await callStarts(pane);

    // The third road, and the one that needs no id of the worker's to match: an assistant
    // message that ended aborted closes every call the watch holds and the turn's one abort
    // with them (`assistantMessage` in `pi-shared/src/stall-watchdog.ts`, through `closeAll`),
    // since an aborted turn is readable nowhere else. A subagent the host cancelled on its own
    // settles with exactly that message, inside the worker's turn, so unguarded it would carry
    // off every call the worker holds open — the `task` call running that subagent among them,
    // which would leave the worker's stuck call judged by nobody and its turn free to be
    // aborted a second time. It is the failure the `agent_end` case above pins, by the other
    // road.
    await hook(pane.handlers, "message_end")(
      { message: { role: "assistant", stopReason: "aborted" } },
      subagent
    );

    const { value: written } = await loggedWarnings(() => sweeps(pane.intervals, pane.entries, 2));

    expect(written.map((record) => [record.kind, record.toolCallId])).toEqual([
      ["evidence", stuckCall.toolCallId],
      ["step", stuckCall.toolCallId],
    ]);
    expect(ended.map((call) => call.toolCallId)).toEqual([stuckCall.toolCallId]);
  });

  test("a subagent's `tool_call` is kept out of the worker's open calls, which the first rung counts", async () => {
    shortLimits();
    const ended: StallCall[] = [];
    // The list this host is built with is the one the entry hands the first rung
    // (the `openCalls` the entry hands its process host), which is where `stallCallProcesses`
    // in `src/stall-recovery.ts` counts the open calls of a tool: what is read here is what
    // that rule would read.
    let openCalls: () => readonly StallCall[] = () => {
      throw new Error("the entry armed no watch, so it built no process host");
    };
    setLegionStallProcessesForTests((deps) => {
      openCalls = deps.openCalls;
      return fakeProcesses(ended);
    });
    const pane = await bootPane({ role: "implementer", sessionId: "ses_stall_open_calls" });
    const subagent: SessionContext = { ...pane.context, agent: { kind: "sub" } };
    const openIds = (): string[] => openCalls().map((call) => call.toolCallId);

    await callStarts(pane);
    expect(openIds()).toEqual([stuckCall.toolCallId]);

    // The subagent makes a call of the same tool. `tool_call` is the one event that writes a
    // call down from its arguments alone, before any clock of its own starts
    // (`callRequested` in `pi-shared/src/stall-watchdog.ts`), so it is the one that would put a
    // call the worker never made among the worker's own.
    const subagentCall = { toolName: "eval", toolCallId: "toolu_sub", input: { code: "1 + 1" } };
    await hook(pane.handlers, "tool_call")(subagentCall, subagent);
    expect(openIds()).toEqual([stuckCall.toolCallId]);

    // And it would never leave: the two events that close a call are guarded in the same way, so
    // a call written down there would be a second open `eval` for the rest of the session, and
    // the rung that ends a stuck `eval`'s runner declines while two are open.
    await hook(pane.handlers, "tool_execution_start")(subagentCall, subagent);
    await hook(pane.handlers, "tool_execution_end")({ toolCallId: "toolu_sub" }, subagent);
    await hook(pane.handlers, "tool_result")(
      { toolName: "eval", toolCallId: "toolu_sub", input: {}, details: {}, isError: false },
      subagent
    );
    expect(openIds()).toEqual([stuckCall.toolCallId]);

    // Those two closing guards are load-bearing, and the case below is theirs: a subagent's
    // call id can equal one the worker holds open. The id is the provider's, which pi-ai hands
    // on unchanged (`id: toolCall.id || ""` in `providers/openai-completions.ts`), and a
    // provider is free to make it a function of the call alone rather than of the request —
    // Kimi-K2 documents its tool-call id as `functions.<name>:<idx>` — so a worker and the
    // subagent it delegated to, each on their first call of the same tool, carry the same id.
    // With that collision and either guard gone, the subagent's `tool_execution_end` or
    // `tool_result` deletes the worker's record (`close` in
    // `pi-shared/src/stall-watchdog.ts`), and the worker's own stuck call is judged by nothing.
  });

  test("a subagent's call ending closes none of the worker's, though a provider can give the two the same id", async () => {
    shortLimits();
    const ended: StallCall[] = [];
    setLegionStallProcessesForTests(() => fakeProcesses(ended));
    const pane = await bootPane({ role: "implementer", sessionId: "ses_stall_sub_close" });
    const subagent: SessionContext = { ...pane.context, agent: { kind: "sub" } };
    await callStarts(pane);

    // The two events that close a call close it by id alone, and the id is the provider's own:
    // the subagent's call carries the worker's here, which is what a provider numbering its
    // calls per request hands out. Unguarded, either of these would take the worker's record
    // with it.
    await hook(pane.handlers, "tool_execution_end")({ toolCallId: stuckCall.toolCallId }, subagent);
    await hook(pane.handlers, "tool_result")(
      { ...stuckCall, input: {}, details: {}, isError: false },
      subagent
    );

    const { value: written } = await loggedWarnings(() => sweeps(pane.intervals, pane.entries, 2));

    expect(written.map((record) => [record.kind, record.toolCallId])).toEqual([
      ["evidence", stuckCall.toolCallId],
      ["step", stuckCall.toolCallId],
    ]);
    expect(ended.map((call) => call.toolCallId)).toEqual([stuckCall.toolCallId]);
  });

  test("no step runs while the host reports the session idle, and a call that ended before the sweep is left alone", async () => {
    shortLimits();
    const ended: StallCall[] = [];
    setLegionStallProcessesForTests(() => fakeProcesses(ended));
    const idle = { answer: true };
    const pane = await bootPane({
      role: "implementer",
      sessionId: "ses_stall_quiet",
      idle: () => idle.answer,
    });
    await callStarts(pane);

    // Idle: the host runs no turn, so nothing of this call is touched. The sweep decides to do
    // nothing before its first await — on the host's idle answer, and on there being no open call
    // at all — so a record absent when the tick returns is a record never written.
    for (const tick of pane.intervals) tick();
    expect(records(pane.entries)).toEqual([]);

    // Running again, with the call now closed by its own execution end: its record went with it,
    // so there is nothing to judge.
    idle.answer = false;
    await hook(pane.handlers, "tool_execution_end")(
      { toolCallId: stuckCall.toolCallId },
      pane.context
    );
    for (const tick of pane.intervals) tick();
    expect(records(pane.entries)).toEqual([]);
    expect(ended).toEqual([]);
  });

  test("the turn's end closes every call it held open, so a later sweep judges none of them", async () => {
    shortLimits();
    const ended: StallCall[] = [];
    setLegionStallProcessesForTests(() => fakeProcesses(ended));
    const pane = await bootPane({
      role: "implementer",
      sessionId: "ses_stall_turn_end",
    });
    await callStarts(pane);

    await hook(pane.handlers, "turn_end")(
      { message: { role: "assistant", stopReason: "aborted" } },
      pane.context
    );
    // As above, a sweep with no open call left decides that before its first await.
    for (const tick of pane.intervals) tick();

    expect(records(pane.entries)).toEqual([]);
    expect(ended).toEqual([]);
  });

  /** A call of this session left open and overdue, so a sweep has a record to write and there
   * is something to wait on: a bare tick returns before a sweep that writes has written, so it
   * cannot tell a sweep that wrote nothing from one that has not written yet. */
  const openCallWaitingToBeSwept = async (pane: ClaimPane): Promise<void> => {
    const open = { toolName: "eval", toolCallId: "toolu_open", input: { code: CODE } };
    await hook(pane.handlers, "tool_call")(open, pane.context);
    await hook(pane.handlers, "tool_execution_start")(open, pane.context);
    anHourPasses();
  };

  test("a turn that merely ended closes the calls it held open, so the next sweep judges none of them", async () => {
    shortLimits();
    const ended: StallCall[] = [];
    setLegionStallProcessesForTests(() => fakeProcesses(ended));
    const pane = await bootPane({
      role: "implementer",
      sessionId: "ses_stall_turn_stop",
    });
    await callStarts(pane);

    // A turn that ended the ordinary way carries `stopReason: "stop"`, which the assistant
    // message reads as nothing at all (`assistantMessage` in
    // `pi-shared/src/stall-watchdog.ts`), unlike the `aborted` of the case above: the end of
    // the turn itself is all that closes this call.
    await hook(pane.handlers, "turn_end")(
      { message: { role: "assistant", stopReason: "stop" } },
      pane.context
    );
    await openCallWaitingToBeSwept(pane);

    const { value: written } = await loggedWarnings(() => sweeps(pane.intervals, pane.entries, 2));

    // The call of the ended turn is judged by nothing, though it is an hour overdue: the sweep
    // carries the open one alone, and its processes are the only ones the first rung ended.
    expect(written.map((record) => [record.kind, record.toolCallId])).toEqual([
      ["evidence", "toolu_open"],
      ["step", "toolu_open"],
    ]);
    expect(ended.map((call) => call.toolCallId)).toEqual(["toolu_open"]);
  });

  test("a run that settled with no turn end of its own closes them at `agent_end`", async () => {
    shortLimits();
    const ended: StallCall[] = [];
    setLegionStallProcessesForTests(() => fakeProcesses(ended));
    const pane = await bootPane({
      role: "implementer",
      sessionId: "ses_stall_agent_end",
    });
    await callStarts(pane);

    // No `turn_end` at all, and a last message that says the run settled: `agent_end` is the
    // only thing here that closes this call.
    await hook(pane.handlers, "agent_end")(
      { messages: [{ role: "assistant", stopReason: "stop" }] },
      pane.context
    );
    await openCallWaitingToBeSwept(pane);

    const { value: written } = await loggedWarnings(() => sweeps(pane.intervals, pane.entries, 2));

    expect(written.map((record) => [record.kind, record.toolCallId])).toEqual([
      ["evidence", "toolu_open"],
      ["step", "toolu_open"],
    ]);
    expect(ended.map((call) => call.toolCallId)).toEqual(["toolu_open"]);
  });

  test("a run that ends with the host going on closes them too, so no step is taken against the turn after it", async () => {
    shortLimits();
    const ended: StallCall[] = [];
    setLegionStallProcessesForTests(() => fakeProcesses(ended));
    const pane = await bootPane({
      role: "implementer",
      sessionId: "ses_stall_run_continues",
    });
    await callStarts(pane);

    // The other road of the same handler: a run of this session that is not the last, because
    // the host has something to go on with — a background job's follow-up, which arrives with
    // `willContinue` and `awaitingAsyncWork` set, or a steering delivery it took while the turn
    // ran, at whose end `ctx.hasPendingMessages()` is true. The watch reads neither and closes
    // the run's calls at either end, which is what this case holds. That is a choice and not
    // the host's doing: it is right because the host writes every call's `tool_execution_end`
    // before a run's `turn_end` and `agent_end`, so no call of the run is open at this point,
    // and because the turn after it is a turn of its own — a ladder still judging the ended
    // run's calls would end the processes of a call nobody waits on and abort the turn the host
    // is running now.
    await hook(pane.handlers, "agent_end")(
      { willContinue: true, messages: [{ role: "assistant", stopReason: "stop" }] },
      pane.context
    );
    await openCallWaitingToBeSwept(pane);

    const { value: written } = await loggedWarnings(() => sweeps(pane.intervals, pane.entries, 2));

    expect(written.map((record) => [record.kind, record.toolCallId])).toEqual([
      ["evidence", "toolu_open"],
      ["step", "toolu_open"],
    ]);
    expect(ended.map((call) => call.toolCallId)).toEqual(["toolu_open"]);
  });

  test("a call that ends while its turn goes on leaves the book at its execution's end, so the sweep that follows judges it not at all", async () => {
    shortLimits();
    const ended: StallCall[] = [];
    setLegionStallProcessesForTests(() => fakeProcesses(ended));
    const pane = await bootPane({
      role: "implementer",
      sessionId: "ses_stall_execution_end",
    });
    await callStarts(pane);

    // The ordinary end of an ordinary call, and the one the live proof cannot hold alone: there
    // the host ends the turn a breath after the call, so the turn's own close takes the record
    // whatever this handler did (`legion-stall-watchdog-omp.test.ts`, the backgrounded call).
    // Here nothing else happens, so this close is the only one there is. It is what keeps a
    // finished call out of the ladder's way — most calls of a multi-call turn end while the turn
    // goes on — and without it a call nobody waits on would be judged an hour later, its
    // processes ended and the turn working on it aborted.
    await hook(pane.handlers, "tool_execution_end")(
      { toolCallId: stuckCall.toolCallId },
      pane.context
    );
    await openCallWaitingToBeSwept(pane);

    const { value: written } = await loggedWarnings(() => sweeps(pane.intervals, pane.entries, 2));

    expect(written.map((record) => [record.kind, record.toolCallId])).toEqual([
      ["evidence", "toolu_open"],
      ["step", "toolu_open"],
    ]);
    expect(ended.map((call) => call.toolCallId)).toEqual(["toolu_open"]);
  });

  test("a call whose result is delivered without an execution end leaves the book at that result", async () => {
    shortLimits();
    const ended: StallCall[] = [];
    setLegionStallProcessesForTests(() => fakeProcesses(ended));
    const pane = await bootPane({
      role: "implementer",
      sessionId: "ses_stall_tool_result",
    });
    await callStarts(pane);

    // The second road of the same close, held by a case of its own because each handler is the
    // only one of the two that runs for some call: a result delivered for a call whose execution
    // end this session never saw closes it here and nowhere else.
    await hook(pane.handlers, "tool_result")(
      { ...stuckCall, input: {}, details: {}, isError: false },
      pane.context
    );
    await openCallWaitingToBeSwept(pane);

    const { value: written } = await loggedWarnings(() => sweeps(pane.intervals, pane.entries, 2));

    expect(written.map((record) => [record.kind, record.toolCallId])).toEqual([
      ["evidence", "toolu_open"],
      ["step", "toolu_open"],
    ]);
    expect(ended.map((call) => call.toolCallId)).toEqual(["toolu_open"]);
  });

  test("an assistant message that ended aborted closes the calls of the turn it ended", async () => {
    shortLimits();
    const ended: StallCall[] = [];
    setLegionStallProcessesForTests(() => fakeProcesses(ended));
    const pane = await bootPane({
      role: "implementer",
      sessionId: "ses_stall_aborted_message",
    });
    await callStarts(pane);

    // Where an aborted turn is readable at all: `agent_end` carries no `stopReason`, so the
    // last assistant message is the one thing that says a turn was interrupted — the ladder's
    // own abort among the things that interrupt it. On this host a `turn_end` follows about 3 ms
    // later and would close the same calls, so this is the one road that is held here rather
    // than on the real binary, and it is the road the subagent guard on `message_end` is about.
    await hook(pane.handlers, "message_end")(
      { message: { role: "assistant", stopReason: "aborted" } },
      pane.context
    );
    await openCallWaitingToBeSwept(pane);

    const { value: written } = await loggedWarnings(() => sweeps(pane.intervals, pane.entries, 2));

    expect(written.map((record) => [record.kind, record.toolCallId])).toEqual([
      ["evidence", "toolu_open"],
      ["step", "toolu_open"],
    ]);
    expect(ended.map((call) => call.toolCallId)).toEqual(["toolu_open"]);
  });

  test("the session's shutdown closes the calls it had open, so nothing of it is judged after it", async () => {
    shortLimits();
    const ended: StallCall[] = [];
    setLegionStallProcessesForTests(() => fakeProcesses(ended));
    const pane = await bootPane({
      role: "implementer",
      sessionId: "ses_stall_shutdown",
    });
    await callStarts(pane);

    // Whatever the session had open is not this watch's business once the session is going
    // down: requirement R2 names a session's end among the things that close a call, and this
    // is where the entry wires it.
    await hook(pane.handlers, "session_shutdown")({}, pane.context);
    await openCallWaitingToBeSwept(pane);

    const { value: written } = await loggedWarnings(() => sweeps(pane.intervals, pane.entries, 2));

    expect(written.map((record) => [record.kind, record.toolCallId])).toEqual([
      ["evidence", "toolu_open"],
      ["step", "toolu_open"],
    ]);
    expect(ended.map((call) => call.toolCallId)).toEqual(["toolu_open"]);
  });

  test("a session switch closes the calls the session it left had open", async () => {
    shortLimits();
    const ended: StallCall[] = [];
    setLegionStallProcessesForTests(() => fakeProcesses(ended));
    const pane = await bootPane({
      role: "implementer",
      sessionId: "ses_stall_switch",
    });
    await callStarts(pane);

    // The pane is left on another session — a switch, a branch or a tree navigation, which this
    // entry answers alike — and the calls of the session it left are gone with it, so a call
    // stuck there is judged by nobody and a later stuck call starts the ladder at its first
    // step.
    await hook(pane.handlers, "session_switch")({}, pane.context);
    await openCallWaitingToBeSwept(pane);

    const { value: written } = await loggedWarnings(() => sweeps(pane.intervals, pane.entries, 2));

    expect(written.map((record) => [record.kind, record.toolCallId])).toEqual([
      ["evidence", "toolu_open"],
      ["step", "toolu_open"],
    ]);
    expect(ended.map((call) => call.toolCallId)).toEqual(["toolu_open"]);
  });
});

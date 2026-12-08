/** Starts the Dispatch e2e harness: every row of `e2e/harness-listeners.ts` a run needs, in the
 *  table's order (the fakes, then the Dispatch server, then the plain-HTTP proxy). A row whose
 *  port variable is unset serves on a port the OS chose and stays held until it serves — the
 *  server through a socket `scripts/e2e/lib/held-port.py` holds and hands it, each Bun listener by
 *  binding port 0 — and reports it on its listening line, which this module reads. A row whose
 *  variable is set serves on exactly that port, and an occupied one fails with "address already in
 *  use". Each row starts in the environment the rows before it reported, so the server's names the
 *  fakes' ports and the proxy's the server's.
 *
 *  In two-process mode the round-robin proxy starts before Dispatch A and B, whose ports it
 *  forwards to, since both serve its origin. Their ports are held first (`heldAhead` in
 *  e2e/harness-listeners.ts): a `held-port.py keep` per server holds a port the OS chose from
 *  before the first row starts until the harness stops, its port is in the environment of every
 *  row, and the server serves on it through the keeper's socket.
 *
 *  This is the harness's one starter: `e2e/harness-pool.ts` (Playwright's own runner, through
 *  `e2e/global-setup.ts`), `e2e/local-instance.ts` (`bun run dispatch:local`) and the docs media
 *  harness (`docs/site/media/harness.ts`) call it, then set the ports it returns in the
 *  environment of whatever addresses the harness. A run with `PLAYWRIGHT_BASE_URL` starts only
 *  the rows marked `deployed`, the fakes a deployed server is tested with. The pool calls it once
 *  per stack, each call with that stack's database and file-store bucket in `options.env`
 *  (`e2e/harness-ports.ts`), so one process starts a whole harness per Playwright worker.
 *
 *  Nothing here is Bun's, because Playwright's runner is node's: the processes are
 *  `node:child_process`'s (`e2e/local-instance-support.ts`), and their output is read as a node
 *  stream. The listeners themselves are still bun programs, started as `bun <script>`
 *  (`e2e/harness-listeners.ts`). */

import type { ChildProcess } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { text } from "node:stream/consumers";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";

import { type HarnessListener, targetedListeners } from "./harness-listeners";
import { harnessPorts, harnessVariables } from "./harness-ports";
import { type DispatchProcess, dispatchProcesses } from "./harness-processes";
import {
  type PipedRunning,
  Supervisor,
  startCheck,
  startRefusal,
  type WatchedOutput,
  watchOutput,
} from "./local-instance-support";
import type { StartProcessOptions } from "./process-control";

const dispatchPackage = fileURLToPath(new URL("..", import.meta.url));
const heldPortScript = fileURLToPath(
  new URL("../../../scripts/e2e/lib/held-port.py", import.meta.url)
);
/** How long a port keeper may take to hold its port. */
const keeperBootMs = 30_000;

export interface HarnessProcess {
  readonly listener: HarnessListener;
  /** The process, the leader of a process group of its own, as `node:child_process` returns it:
   *  `exitCode` and `signalCode` say how it ended. */
  readonly child: ChildProcess;
  /** The file its output goes to under `logDir`, or undefined when it goes to this process's
   *  stderr. */
  readonly log: string | undefined;
  /** Settles once the process has closed its output and all of it is written. */
  readonly drained: Promise<void>;
}

/** Stops, restarts and restores the two Dispatch processes of a two-process harness, keeping the
 *  round-robin proxy informed around every transition and serializing operations one at a time. */
export interface HarnessProcessControl {
  stop(target: DispatchProcess): Promise<void>;
  start(target: DispatchProcess, options?: StartProcessOptions): Promise<void>;
  restore(): Promise<void>;
}

export interface Harness {
  /** The port each started listener serves on, by its variable (`DISPATCH_E2E_PORT`,
   *  `FAKE_ENVOY_PORT`, `FAKE_GITHUB_PORT`, `FAKE_MODEL_PORT`, `FAKE_BROKER_PORT`,
   *  `PLAIN_HTTP_PORT`, and in two-process mode `DISPATCH_E2E_PORT_A` and `DISPATCH_E2E_PORT_B`):
   *  the environment a process that addresses the harness needs. */
  readonly env: Readonly<Record<string, string>>;
  readonly processes: readonly HarnessProcess[];
  /** Present in two-process mode, where `e2e/harness-pool.ts` exposes it on the stack's control
   *  server. */
  readonly processControl?: HarnessProcessControl;
  /** Rejects as soon as one of the processes exits by itself, naming it. */
  firstExit(): Promise<never>;
  /** SIGTERM to every process group, SIGKILL to whatever still runs 10 s later; resolves once
   *  every leader has exited. */
  stop(): Promise<void>;
}

export interface HarnessOptions {
  /** Variables every process this harness starts gets on top of this process's own, and which
   *  its ports resolve through: one stack's database and file-store bucket
   *  (`e2e/harness-pool.ts`), so one process can start a harness per stack. Absent, the harness
   *  is this process's environment, which is what every other starter gives it. */
  readonly env?: Readonly<Record<string, string>>;
  /** Listener table to start instead of `targetedListeners()`: a test seam for harness tests that
   *  run stand-in listeners (`e2e/__tests__/harness-control.test.ts`). */
  readonly listeners?: readonly HarnessListener[];
  /** A directory for each process's output, as `<id>.log`; unset, it goes to this process's
   *  stderr. */
  readonly logDir?: string;
  /** Aborting it while the harness starts stops every process started so far, and the start
   *  rejects with `Interrupted`. */
  readonly signal?: AbortSignal;
}

interface Watched extends HarnessProcess, WatchedOutput {
  /** The port on its listening line, once the line has been read. */
  readonly reported: () => number | undefined;
}

/** One of the two Dispatch processes of a two-process harness, as `createProcessControl` stops
 *  and starts it: what it was started with, and the process that runs now. */
interface ManagedProcess {
  readonly listener: HarnessListener;
  readonly baseEnv: Readonly<NodeJS.ProcessEnv>;
  readonly givenPort: number;
  current: Watched | undefined;
  webDistOverride: string | undefined;
}

/** Copies the process's output to `logDir` or this process's stderr (`watchOutput`), and reads
 *  each line for the listener's report. */
function watch(running: PipedRunning, listener: HarnessListener, logDir?: string): Watched {
  const log = logDir === undefined ? undefined : join(logDir, `${listener.id}.log`);
  let port: number | undefined;
  const output = watchOutput(running, log, (line) => {
    const match = port === undefined ? listener.report.exec(line) : null;
    if (match !== null) port = Number(match[1]);
  });
  return { ...output, listener, reported: () => port };
}

/** The refusal for a listener that did not come up, quoting its last lines. An explicitly set port
 *  it could not bind is named as such. */
function refusal(watched: Watched, given: number, what: string): Error {
  const { listener, tail } = watched;
  const inUse = given !== 0 && /EADDRINUSE|address already in use/.test(tail.join("\n"));
  const head = inUse
    ? `${listener.name} cannot listen on ${harnessVariables[listener.key]}=${given}: address already in use`
    : `${listener.name} ${what}`;
  return startRefusal(watched, head);
}

/** Waits for the listener's report and, for a listener with a health path, for that path to
 *  answer 200, and returns the port it serves on. It fails as soon as the process exits, so a
 *  server whose build failed is reported at once rather than when the wait runs out. */
async function serving(watched: Watched, given: number, supervisor: Supervisor): Promise<number> {
  const { listener } = watched;
  const check = startCheck(watched, supervisor, listener.bootMs, (reason) =>
    refusal(watched, given, reason)
  );
  let port = watched.reported();
  while (port === undefined) {
    await check("before it reported its port", "report its port");
    port = watched.reported();
  }
  if (listener.health === undefined) return port;
  const url = `http://127.0.0.1:${port}${listener.health}`;
  for (;;) {
    try {
      const response = await supervisor.untilInterrupted(
        fetch(url, { signal: AbortSignal.timeout(5000) })
      );
      if (response.ok) return port;
    } catch (error) {
      if (supervisor.signal.aborted) throw error;
      // not answering yet
    }
    await check(`before it answered 200 at ${url}`, `answer 200 at ${url}`);
  }
}

/** A port held for a `heldAhead` row, and the unix socket its keeper hands it out on. */
interface Kept {
  readonly port: number;
  readonly socket: string;
}

/** Starts a `held-port.py keep` in `dir` that holds a port the OS chose for `listener` until the
 *  harness stops, and returns once the keeper has written the port. */
async function keepPort(
  listener: HarnessListener,
  dir: string,
  supervisor: Supervisor,
  environment: NodeJS.ProcessEnv
): Promise<Kept> {
  const name = `the port keeper for ${listener.name}`;
  const portFile = join(dir, `${listener.id}.port`);
  const socket = join(dir, `${listener.id}.sock`);
  const { child } = supervisor.startPiped(
    name,
    ["python3", heldPortScript, "keep", "--port-file", portFile, "--socket", socket],
    dispatchPackage,
    environment
  );
  // Both streams are read to their end, so a full pipe never stops the keeper; its stderr is the
  // reason it failed. They are node streams, so `node:stream/consumers`' `text` collects them
  // rather than `new Response(...)`, which takes no node stream.
  const stderr = text(child.stderr).catch(() => "");
  text(child.stdout).catch(() => "");
  const deadline = Date.now() + keeperBootMs;
  // The keeper writes the file through a rename once it serves its socket, so a file that exists
  // holds the whole port.
  while (!existsSync(portFile)) {
    if (child.exitCode !== null || child.signalCode !== null) {
      throw new Error(
        `The Dispatch e2e harness cannot start: ${name} exited ` +
          `${child.exitCode ?? child.signalCode}: ${(await stderr).trim()}`
      );
    }
    if (Date.now() > deadline) {
      throw new Error(
        `The Dispatch e2e harness cannot start: ${name} did not hold a port within ` +
          `${keeperBootMs / 1000} s`
      );
    }
    await supervisor.untilInterrupted(sleep(100));
  }
  return { port: Number(readFileSync(portFile, "utf8").trim()), socket };
}

/** Starts the harness (see the module comment) and returns once every listener serves. A failure
 *  stops every process it started before it throws. */
export async function startHarness(options: HarnessOptions = {}): Promise<Harness> {
  // This harness's environment: this process's, under the stack's own variables when a caller
  // starts more than one harness (`options.env`). Every port below resolves through it, and
  // every process started inherits it.
  const environment: NodeJS.ProcessEnv = { ...process.env, ...options.env };
  // Refuses a malformed or duplicated port before anything starts.
  const given = harnessPorts(environment);
  const listeners = options.listeners ?? targetedListeners();
  if (options.logDir !== undefined) mkdirSync(options.logDir, { recursive: true });
  const supervisor = new Supervisor();
  const interrupt = () => supervisor.interrupt();
  options.signal?.addEventListener("abort", interrupt, { once: true });
  if (options.signal?.aborted) interrupt();
  let keeperDir: string | undefined;
  const stop = async () => {
    await supervisor.stop();
    if (keeperDir !== undefined) rmSync(keeperDir, { force: true, recursive: true });
  };
  const env: Record<string, string> = {};
  const kept = new Map<HarnessListener, Kept>();
  const processes: Watched[] = [];
  const managedByTarget: Partial<Record<DispatchProcess, ManagedProcess>> = {};
  try {
    for (const listener of listeners) {
      if (listener.heldAhead === undefined || given[listener.key].port !== 0) continue;
      keeperDir ??= mkdtempSync(join(tmpdir(), "dispatch-e2e-held-"));
      const held = await keepPort(listener, keeperDir, supervisor, environment);
      kept.set(listener, held);
      env[harnessVariables[listener.key]] = String(held.port);
    }
    for (const listener of listeners) {
      const held = kept.get(listener);
      const heldInputs =
        listener.heldAhead === undefined
          ? {}
          : held === undefined
            ? { [listener.heldAhead.portEnv]: String(given[listener.key].port) }
            : { [listener.heldAhead.keeperEnv]: held.socket };
      const baseEnv: NodeJS.ProcessEnv = {
        ...environment,
        ...env,
        ...listener.env,
        ...heldInputs,
      };
      const running = supervisor.startPiped(listener.name, listener.argv, dispatchPackage, baseEnv);
      const watched = watch(running, listener, options.logDir);
      processes.push(watched);
      env[harnessVariables[listener.key]] = String(
        await serving(watched, given[listener.key].port, supervisor)
      );
      if (listener.key === "dispatchA" || listener.key === "dispatchB") {
        managedByTarget[listener.key === "dispatchA" ? "a" : "b"] = {
          baseEnv,
          current: watched,
          givenPort: given[listener.key].port,
          listener,
          webDistOverride: undefined,
        };
      }
    }
  } catch (error) {
    await stop();
    throw error;
  } finally {
    options.signal?.removeEventListener("abort", interrupt);
  }

  const proxyPort = env[harnessVariables.dispatch];
  const processControl: HarnessProcessControl | undefined =
    proxyPort !== undefined && managedByTarget.a !== undefined && managedByTarget.b !== undefined
      ? createProcessControl(
          { a: managedByTarget.a, b: managedByTarget.b },
          `http://127.0.0.1:${proxyPort}`,
          supervisor,
          processes,
          options.logDir
        )
      : undefined;

  return {
    env,
    firstExit: () => supervisor.firstExit(),
    processControl,
    processes,
    stop,
  };
}

function createProcessControl(
  managed: Record<DispatchProcess, ManagedProcess>,
  proxyOrigin: string,
  supervisor: Supervisor,
  processes: Watched[],
  logDir: string | undefined
): HarnessProcessControl {
  let queue: Promise<void> = Promise.resolve();
  const serialized = <T>(work: () => Promise<T>): Promise<T> => {
    const next = queue.then(work, work);
    queue = next.then(
      () => undefined,
      () => undefined
    );
    return next;
  };

  const notifyProxy = async (action: "stopped" | "started", target: DispatchProcess) => {
    const response = await fetch(`${proxyOrigin}/_proxy/${action}/${target}`, { method: "POST" });
    if (!response.ok) {
      throw new Error(
        `The round-robin proxy refused /_proxy/${action}/${target} (${response.status}): ` +
          `${(await response.text()).trim()}`
      );
    }
  };

  const isAlive = (target: DispatchProcess): boolean => {
    const { current } = managed[target];
    return (
      current !== undefined && current.child.exitCode === null && current.child.signalCode === null
    );
  };

  const stopUnlocked = async (target: DispatchProcess): Promise<void> => {
    await notifyProxy("stopped", target);
    const state = managed[target];
    if (state.current !== undefined) {
      const running = state.current;
      state.current = undefined;
      await supervisor.stopOne(running.child);
    }
  };

  const startUnlocked = async (
    target: DispatchProcess,
    startOptions?: StartProcessOptions
  ): Promise<void> => {
    const state = managed[target];
    const webDist = startOptions?.webDist;
    if (isAlive(target)) {
      if (state.webDistOverride === webDist) {
        await notifyProxy("started", target);
        return;
      }
      await stopUnlocked(target);
    }
    const startEnv: NodeJS.ProcessEnv =
      webDist === undefined
        ? { ...state.baseEnv }
        : { ...state.baseEnv, DISPATCH_E2E_SERVER_WEB_DIST: webDist };
    const running = supervisor.startPiped(
      state.listener.name,
      state.listener.argv,
      dispatchPackage,
      startEnv
    );
    const watched = watch(running, state.listener, logDir);
    try {
      await serving(watched, state.givenPort, supervisor);
    } catch (error) {
      await supervisor.stopOne(running.child);
      throw error;
    }
    state.current = watched;
    state.webDistOverride = webDist;
    const slot = processes.findIndex((entry) => entry.listener.key === state.listener.key);
    if (slot !== -1) processes[slot] = watched;
    await notifyProxy("started", target);
  };

  return {
    restore: () =>
      serialized(async () => {
        for (const target of dispatchProcesses) {
          if (!isAlive(target) || managed[target].webDistOverride !== undefined) {
            await startUnlocked(target, undefined);
          }
        }
      }),
    start: (target, startOptions) => serialized(() => startUnlocked(target, startOptions)),
    stop: (target) => serialized(() => stopUnlocked(target)),
  };
}

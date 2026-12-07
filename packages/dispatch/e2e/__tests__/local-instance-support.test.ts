import { afterEach, beforeEach, describe, expect, jest, test } from "bun:test";
import { closeSync, constants, openSync, writeSync } from "node:fs";
import { join } from "node:path";
import {
  type FakeDispatchServer,
  startFakeDispatch,
} from "@legion/envoy-client/test/fake-dispatch";
import { temporaryDirectories } from "@legion/test-fixtures/temporary-directories";
import type { ServerWebSocket } from "bun";

import { shellQuote } from "../../scripts/shell-quote";
import { expectTimeout } from "../expect-timeout";
import {
  awaitDecisionBlock,
  awaitPostgres,
  awaitSeededInbox,
  databaseUrlRefusal,
  type InboxRowRead,
  Interrupted,
  type OpenAskRead,
  type SeededInboxRow,
  Supervisor,
} from "../local-instance-support";
import { bounds, eventually, rowLimit, runBounded, watch } from "./bounded-subprocess";

const makeDirectory = temporaryDirectories("local-instance-support");

/** True while any process of group `pgid` is alive: signal 0 to the group reaches every member. */
function groupAlive(pgid: number): boolean {
  try {
    process.kill(-pgid, 0);
    return true;
  } catch {
    return false;
  }
}

/** The pid a real child process writes to `path` as one whole line, as `echo` writes it: a file
 *  not yet ending in its newline is not read as a pid. A write another process makes raises no
 *  event here, so the file is read until it holds one. */
async function pidFrom(path: string): Promise<number> {
  const read = () =>
    Bun.file(path)
      .text()
      .catch(() => "");
  await eventually(`a pid in ${path}`, async () => /^\d+\n$/u.test(await read()));
  return Number(await read());
}

function processAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
}

/** The pid of a process the supervisor started. `node:child_process` types it as optional, since
 *  a process that never started has none; one the supervisor handed back is running, so a missing
 *  pid is this test's own failure. */
function pidOf(running: { readonly child: { readonly pid?: number } }): number {
  const { pid } = running.child;
  if (pid === undefined) throw new Error("the supervisor started a process with no pid");
  return pid;
}

/** How long each `sleep` the `Supervisor.stop` rows start runs, and how long the held process's
 *  `read` waits for the line that releases it, in seconds: the limit of the first two of those
 *  rows, the largest of the four, so every such sleep and `read` outlasts its own row. A sleep no
 *  stop ended is then still running at every check its row makes, and never meets a check that it
 *  is gone by ending on its own. No held process ends by itself inside its row either: the line
 *  that releases it ends it, or the row's own kill does, and where the run is killed first it
 *  ends by itself once its `read` gives up, after its row. */
const outlastsRow = rowLimit("short", "short", "short", "short", "short") / 1000;

/** Sends SIGKILL to `pid`, a process or, when negative, a process group, where it is still
 *  alive: what a stop under test left behind, so a failed row leaves no sleep running. A process
 *  the stop ended answers ESRCH, which is no failure; any other error is the row's own. */
function killLeft(pid: number): void {
  try {
    process.kill(pid, "SIGKILL");
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ESRCH") throw error;
  }
}

/** One macrotask turn. It resolves on a `setImmediate`, which comes only once the microtask
 *  queue has drained, and which Bun's fake clock leaves real, so every promise already chained,
 *  however deep, has run by then without a fake clock moving. The `untilInterrupted` row waits
 *  two turns before it stops listening for an unhandled rejection: Bun 1.4.4 reports one within
 *  the first turn, and the second keeps the row from resting on which turn that is. */
const nextTurn = () => new Promise<void>((resolve) => setImmediate(resolve));

/** Runs every row of the calling `describe` on Bun's fake timers. A wait's deadline, its sleeps
 *  and each read's budget are `setTimeout`s and `Date.now()` readings, so a row moves the clock
 *  with `jest.advanceTimersByTime` and decides by where the clock stands, never by how fast the
 *  machine runs. */
function onFakeClock(): void {
  beforeEach(() => {
    jest.useFakeTimers();
  });
  // A fake clock left behind stops the timers of every row the same worker runs after this one.
  afterEach(() => {
    jest.useRealTimers();
  });
}

/** Moves the fake clock `ms` on one millisecond at a time, and lets what each step released run
 *  before the next, so a sleep or a read the helper starts inside the span is timed from the
 *  moment it starts. One jump is not enough: once the process has spawned a child, Bun fires
 *  every timer of the span before the helper's continuations run, and the next sleep then
 *  starts at the end of the span. Each step ends on `nextTurn`, so every promise the helper
 *  chained runs as far as it goes before the clock moves again. */
async function pass(ms: number): Promise<void> {
  await nextTurn();
  for (let step = 0; step < ms; step += 1) {
    jest.advanceTimersByTime(1);
    await nextTurn();
  }
}

/** Moves the fake clock on as `pass` does until `waiting` settles, and answers how far it had
 *  moved by then, in milliseconds. A wait still unsettled once the clock has moved `limitMs`
 *  fails here, naming that limit, rather than on the runner's timeout. */
async function clockWhenSettled(waiting: Promise<unknown>, limitMs: number): Promise<number> {
  const started = Date.now();
  const settled = watch(waiting);
  await nextTurn();
  for (let step = 0; !settled() && step < limitMs; step += 1) {
    jest.advanceTimersByTime(1);
    await nextTurn();
  }
  if (!settled()) {
    throw new Error(`the wait had not settled once the fake clock moved ${limitMs} ms`);
  }
  // The clock moves only in the loop above, so it still reads the moment the wait settled.
  return Date.now() - started;
}

/** The message `waiting` rejects with, which must be an Error. */
async function rejectionOf(waiting: Promise<unknown>): Promise<string> {
  const error = await waiting.then(
    () => undefined,
    (reason: unknown) => reason
  );
  expect(error).toBeInstanceOf(Error);
  return (error as Error).message;
}

/** The bound each wait's never-holding row gives it, and how long past that bound the wait may
 *  still give up: within one second, as each wait's own interval keeps it. */
const neverHoldsBoundMs = 2_000;
const pastBoundMs = 1_000;

/** How far a never-holding row moves the clock before it stops waiting: past the bound and the
 *  margin the row asserts, so a wait that gives up late fails that assertion, and only a wait
 *  that never gives up fails on this limit. */
const unsettledLimitMs = neverHoldsBoundMs + 2 * pastBoundMs;

/** A `Supervisor.stop` the row started and did not await. A stop that never sees a leader exit
 *  never returns, so the row waits for `returned` with `eventually`, which fails naming the stop,
 *  rather than awaiting a promise that only the runner's clock ends. `read` runs in the stop's own
 *  settle handler, the moment the stop returns: the runtime reaps a child and raises its exit
 *  only between macrotasks, so nothing ends after the return and before `read`, and `atReturn`
 *  answers what `read` saw then. The handlers below catch every outcome, so the promise never
 *  rejects unhandled while the row fails on another line: a stop that throws counts as returned,
 *  and `forced` and `atReturn` throw what it threw. */
function underway<Read>(
  stopping: Promise<boolean>,
  read: () => Read
): {
  readonly returned: () => boolean;
  readonly forced: () => boolean;
  readonly atReturn: () => Read;
} {
  let outcome:
    | { readonly forced: boolean; readonly read: Read }
    | { readonly error: unknown }
    | undefined;
  stopping.then(
    (forced) => {
      const seen = read();
      outcome = { forced, read: seen };
    },
    (error: unknown) => {
      outcome = { error };
    }
  );
  const settled = () => {
    if (outcome === undefined) throw new Error("the stop has not returned");
    if ("error" in outcome) throw outcome.error;
    return outcome;
  };
  return {
    atReturn: () => settled().read,
    forced: () => settled().forced,
    returned: () => outcome !== undefined,
  };
}

const supervisors: Supervisor[] = [];
function supervisor(): Supervisor {
  const made = new Supervisor();
  supervisors.push(made);
  return made;
}
afterEach(async () => {
  await Promise.all(supervisors.splice(0).map((made) => made.stop(100)));
});

describe("Supervisor.stop", () => {
  // Each of the two rows holds one leader past the SIGTERM until the row lets it go, so the row,
  // and not the scheduler, decides which leader exits last. Each row catches a stop that skips
  // its held leader, so the two rows together catch a stop that skips either.
  for (const held of ["leader", "quiet"] as const) {
    test(
      `ends every process group it started, a grandchild included, when the ${held} process exits last`,
      async () => {
        const directory = makeDirectory();
        const pidFile = join(directory, "leader.pid");
        const heldPidFile = join(directory, "held.pid");
        const release = join(directory, "release");
        // The held leader ignores SIGTERM and exits once the row writes a line to the FIFO
        // `release`, or once `outlastsRow` has passed, so it ends by itself after the row when
        // the run is killed. It opens the FIFO for reading and writing, so its open waits for no
        // writer, and the row's write finds a reader as long as the held leader runs. It writes
        // its pid once it ignores SIGTERM.
        const hold = `mkfifo ${release}; exec 3<> ${release}; trap '' TERM; echo $$ > ${heldPidFile}; read -t ${outlastsRow} _ <&3`;
        const made = supervisor();
        const leaderRunning = made.start(
          "leader",
          [
            "bash",
            "-c",
            held === "leader"
              ? // The sleep starts ahead of the trap, so it does not ignore SIGTERM too.
                `sleep ${outlastsRow} & echo $! > ${pidFile}; ${hold}`
              : `sleep ${outlastsRow} & echo $! > ${pidFile}; wait`,
          ],
          "/"
        );
        const quietRunning = made.start(
          "quiet",
          held === "quiet" ? ["bash", "-c", hold] : ["sleep", `${outlastsRow}`],
          "/"
        );
        const leader = pidOf(leaderRunning);
        const quiet = pidOf(quietRunning);
        const [other, otherPid, otherRunning] =
          held === "leader"
            ? (["quiet", quiet, quietRunning] as const)
            : (["leader", leader, leaderRunning] as const);
        const otherExited = watch(otherRunning.exited);
        let grandchild: number | undefined;
        try {
          grandchild = await pidFrom(pidFile);
          const alone = grandchild;
          const heldPid = await pidFrom(heldPidFile);
          expect(groupAlive(leader)).toBe(true);
          expect(groupAlive(quiet)).toBe(true);

          // The force-kill fires at half the short bound, inside the waits below: a stop that
          // leaves one group to it rather than to SIGTERM fails on `forced`, or on the held
          // leader's exit before the row let it go. Each leader is the supervisor's own child, so
          // the runtime has reaped it by the return of a stop that waited for both.
          const stop = underway(made.stop(bounds.short / 2), () => ({
            leader: processAlive(leader),
            quiet: groupAlive(quiet),
          }));
          await eventually(
            `the ${other} process ${otherPid} to exit on the stop's SIGTERM`,
            otherExited
          );
          // A stop that waited for that leader alone settles in the microtasks its exit
          // released, and one macrotask turn runs them all.
          await nextTurn();
          expect(
            processAlive(heldPid),
            `the held leader ${heldPid} exited before the row let it go`
          ).toBe(true);
          expect(stop.returned(), `the stop returned while leader ${heldPid} still ran`).toBe(
            false
          );
          // Non-blocking, so a FIFO with no reader fails the open rather than hanging the row.
          const released = openSync(release, constants.O_WRONLY | constants.O_NONBLOCK);
          try {
            writeSync(released, "\n");
          } finally {
            closeSync(released);
          }

          await eventually(
            `the stop of the leader ${leader} and the quiet process ${quiet} to return`,
            stop.returned
          );
          expect(stop.forced(), "the stop's force-kill ran: SIGTERM did not end every group").toBe(
            false
          );
          const atReturn = stop.atReturn();
          expect(atReturn.leader, `the leader ${leader} outlived the stop`).toBe(false);
          expect(atReturn.quiet, `the group of the quiet process ${quiet} outlived the stop`).toBe(
            false
          );

          // The grandchild is no child of the supervisor: once its parent is gone, its zombie
          // answers `kill(pid, 0)` until init reaps it, which raises no event here and can come
          // after the return. So the leader's group, the grandchild in it, is read until it is
          // gone.
          await eventually(
            `the group of the leader ${leader}, its grandchild ${alone} included, to end`,
            () => !groupAlive(leader) && !processAlive(alone)
          );
        } finally {
          killLeft(-leader);
          killLeft(-quiet);
          if (grandchild !== undefined) killLeft(grandchild);
        }
      },
      // Five waits the short bound of `eventually` ends, one after another: the grandchild's pid
      // in its file, the held leader's pid in its file, the other leader's exit, the stop's
      // return, then the leader's group leaving the process table.
      rowLimit("short", "short", "short", "short", "short")
    );
  }

  test(
    "returns as soon as the leaders exit, not after the force-kill delay",
    async () => {
      const made = supervisor();
      const quiet = pidOf(made.start("quiet", ["sleep", `${outlastsRow}`], "/"));
      try {
        // The force-kill fires after the short bound, past the wait below, so a stop that waits
        // for that delay rather than for the leader to exit fails on the wait, naming the stop.
        const stop = underway(made.stop(2 * bounds.short), () => groupAlive(quiet));
        await eventually(
          `the stop of the quiet process ${quiet} to return before its force-kill`,
          stop.returned
        );
        expect(stop.atReturn(), "the leader's group outlived the stop").toBe(false);
      } finally {
        killLeft(-quiet);
      }
    },
    // The wait for the stop's return, which the short bound of `eventually` ends.
    rowLimit("short")
  );

  test(
    "ends a foreground step that a stop interrupts",
    async () => {
      const pidFile = join(makeDirectory(), "step.pid");
      const made = supervisor();
      const step = made.run(["bash", "-c", `echo $$ > ${pidFile}; exec sleep ${outlastsRow}`], "/");
      let pid: number | undefined;
      try {
        pid = await pidFrom(pidFile);
        made.interrupt();
        await expect(step).rejects.toBeInstanceOf(Interrupted);
        // The force-kill fires after the short bound, past the wait below, as in the row above.
        // So a stop that waits for that delay, and a stop whose SIGTERM does not end the step,
        // both fail at that wait, by name: neither returns before the force-kill.
        const group = pid;
        const stop = underway(made.stop(2 * bounds.short), () => groupAlive(group));
        await eventually(`the stop of the interrupted step ${pid} to return`, stop.returned);
        expect(stop.atReturn(), "the interrupted step's group outlived the stop").toBe(false);
      } finally {
        if (pid !== undefined) killLeft(-pid);
      }
    },
    // Two waits the short bound of `eventually` ends, one after the other: the step's pid in its
    // file, then the stop's return.
    rowLimit("short", "short")
  );
});

describe("Supervisor.untilInterrupted", () => {
  test("handles the step it was given after an interrupt, so nothing goes unhandled", async () => {
    const made = supervisor();
    made.interrupt();
    const unhandled: unknown[] = [];
    const record = (reason: unknown) => {
      unhandled.push(reason);
    };
    process.on("unhandledRejection", record);
    try {
      const { promise: step, reject } = Promise.withResolvers<never>();
      await expect(made.untilInterrupted(step)).rejects.toBeInstanceOf(Interrupted);
      reject(new Error("the step fails after the interrupt"));
      await nextTurn();
      await nextTurn();
    } finally {
      process.off("unhandledRejection", record);
    }
    expect(unhandled).toEqual([]);
  });

  test("answers the step's own result when no stop is under way", async () => {
    expect(await supervisor().untilInterrupted(Promise.resolve(7))).toBe(7);
  });
});

describe("databaseUrlRefusal", () => {
  test.each([
    "postgres://postgres@127.0.0.1:55439/dispatch_local?sslmode=disable",
    "postgres://u@LOCALHOST/d",
    "postgres://u@[::1]:5432/d",
    "postgres:///d?host=/var/run/postgresql",
    "postgresql://%2Fvar%2Frun%2Fpostgresql/d",
    "postgres:///d",
  ])("accepts %s", (url) => {
    expect(databaseUrlRefusal(url)).toBeUndefined();
  });

  test.each([
    ["postgres://u@db.example.com/x", "not db.example.com"],
    ["postgres://u@127.0.0.1/x?host=db.example.com", "not db.example.com"],
    ["postgres:///d?host=127.0.0.1,db.example.com", "not db.example.com"],
    ["postgres://u@127.0.0.1:5432,db.example.com:5432/d", "a single postgres:// URL"],
    ["host=db.example.com dbname=d", "a single postgres:// URL"],
  ])("refuses %s, saying %s", (url, said) => {
    expect(databaseUrlRefusal(url)).toContain(said);
  });
});

/** The quoting cases dev-postgres.sh's `quote` is held to as well, so the two copies of the rule
 *  cannot drift apart. */
const quoteCases = (await Bun.file(
  new URL("../../../envoy/scripts/fixtures/shell-quote.json", import.meta.url)
).json()) as { word: string; quoted: string }[];

describe("shellQuote", () => {
  test("the shared table has cases", () => {
    expect(quoteCases.length).toBeGreaterThan(0);
  });

  test.each(quoteCases)(
    "quotes $word as $quoted, which reads back whole in bash",
    async (row) => {
      expect(shellQuote(row.word)).toBe(row.quoted);
      const { code, named, stderr, stdout } = await runBounded({
        argv: ["bash", "-c", `printf %s ${shellQuote(row.word)}`],
        bound: "short",
        from: import.meta.url,
      });
      if (code !== 0) throw new Error(`${named} exited ${code}: ${stderr}`);
      expect(stdout).toBe(row.word);
    },
    rowLimit("short")
  );
});

// `agentViewRefusal` opens a real live socket, and this package's test preload replaces
// `WebSocket` with a stub for the web unit tests (`web/src/__tests__/setup.ts`), which never
// connects. So these rows run it in a child process, as `bun run dispatch:local` does, against a
// stand-in Dispatch this process serves.
const supportModule = new URL("../local-instance-support.ts", import.meta.url).pathname;

describe("agentViewRefusal", () => {
  const SESSION = "019a1c01-0d7b-7a2a-8e93-4a5b6c7d8e01";
  const servers: FakeDispatchServer<unknown>[] = [];
  afterEach(() => {
    for (const server of servers.splice(0)) server.stop();
  });

  /** The answer `agentViewRefusal` gives for `sessionId` against `baseUrl` with `boundMs`, read
   *  from a process with the runtime's own WebSocket: its refusal, or null for none, and how long
   *  the call took there, in whole milliseconds rounded up. */
  async function answerFrom(
    baseUrl: string,
    headers: Record<string, string>,
    sessionId: string,
    boundMs: number
  ): Promise<{ readonly refusal: string | null; readonly elapsedMs: number }> {
    const script =
      `const { agentViewRefusal } = await import(${JSON.stringify(supportModule)});\n` +
      "const started = performance.now();\n" +
      `const answer = await agentViewRefusal(${JSON.stringify(baseUrl)}, ` +
      `${JSON.stringify(headers)}, ${JSON.stringify(sessionId)}, ${boundMs});\n` +
      "const elapsedMs = Math.ceil(performance.now() - started);\n" +
      "process.stdout.write(JSON.stringify({ elapsedMs, refusal: answer ?? null }));\n";
    const { code, named, stderr, stdout } = await runBounded({
      argv: [process.execPath, "-e", script],
      bound: "short",
      from: import.meta.url,
    });
    if (code !== 0) throw new Error(`the child ${named} exited ${code}: ${stderr}`);
    return JSON.parse(stdout) as { readonly refusal: string | null; readonly elapsedMs: number };
  }

  /** `answerFrom`'s refusal, where the first frame gets the short bound, which the child's own
   *  bound ends too, so no row reads a stall of this machine as Dispatch's silence. */
  async function refusalFrom(
    baseUrl: string,
    headers: Record<string, string>,
    sessionId: string
  ): Promise<string | null> {
    return (await answerFrom(baseUrl, headers, sessionId, bounds.short)).refusal;
  }

  /** A Dispatch whose live socket answers the agent view's subscribe with `answer`, recording the
   *  headers of the upgrade and every frame it was sent. */
  function dispatchAnswering(
    answer: (socket: ServerWebSocket<undefined>, sub: string) => void
  ): FakeDispatchServer<unknown> {
    const dispatch = startFakeDispatch<{ readonly sub: string }>({
      live: (socket, frame) => answer(socket, frame.sub),
    });
    servers.push(dispatch);
    return dispatch;
  }

  test(
    "an agent view Dispatch carries is no refusal, and it subscribes as the page does",
    async () => {
      const dispatch = dispatchAnswering((socket, sub) =>
        socket.send(
          JSON.stringify({
            data: { responding: false, v: 1 },
            event: "responder",
            sub,
            type: "agent",
          })
        )
      );
      expect(await refusalFrom(dispatch.url, { Cookie: "dsession=alice" }, SESSION)).toBeNull();
      expect(dispatch.cookies).toEqual(["dsession=alice"]);
      expect(dispatch.received).toEqual([
        {
          sub: "local-instance-smoke",
          type: "subscribe",
          view: { kind: "agent", session_id: SESSION },
        },
      ]);
    },
    rowLimit("short")
  );

  test(
    "a session id Dispatch refuses is the refusal, named",
    async () => {
      const dispatch = dispatchAnswering((socket, sub) =>
        socket.send(
          JSON.stringify({
            code: "SESSION_ID_INPUT",
            message: "session_id must be a session uuid",
            sub,
            type: "error",
          })
        )
      );
      const refusal = await refusalFrom(dispatch.url, {}, "planner-session");
      expect(refusal).toContain("SESSION_ID_INPUT");
      expect(refusal).toContain("session_id must be a session uuid");
    },
    rowLimit("short")
  );

  test(
    "a socket that closes before any answer says so",
    async () => {
      const dispatch = dispatchAnswering((socket) => socket.close(1011, "internal error"));
      expect(await refusalFrom(dispatch.url, {}, SESSION)).toBe(
        "the live socket closed first (1011 internal error)"
      );
    },
    rowLimit("short")
  );

  test(
    "a live socket that cannot be opened at all says so",
    async () => {
      const dispatch = dispatchAnswering(() => undefined);
      const port = new URL(dispatch.url).port;
      for (const server of servers.splice(0)) server.stop();
      expect(await refusalFrom(`http://127.0.0.1:${port}`, {}, SESSION)).toBe(
        "the live socket could not be opened"
      );
    },
    rowLimit("short")
  );

  test(
    "a Dispatch that never answers is the refusal within 1 s of the 2 s bound, naming what came instead",
    async () => {
      const other = JSON.stringify({
        data: { responding: true, v: 1 },
        event: "responder",
        sub: "another-page",
        type: "agent",
      });
      const dispatch = dispatchAnswering((socket) => socket.send(other));
      const { elapsedMs, refusal } = await answerFrom(dispatch.url, {}, SESSION, neverHoldsBoundMs);
      expect(elapsedMs).toBeGreaterThanOrEqual(neverHoldsBoundMs);
      expect(elapsedMs).toBeLessThanOrEqual(neverHoldsBoundMs + pastBoundMs);
      expect(refusal).toBe(
        `Dispatch's first frame for the agent view of ${SESSION} (subscription ` +
          `local-instance-smoke) had not come after 2.0 s; the socket received 1 other frame, ` +
          `the last ${other}`
      );
    },
    rowLimit("short")
  );
});

describe("awaitSeededInbox", () => {
  onFakeClock();

  /** Five rows like the seed's: four of its own asks, the runbook's on a document and no issue,
   *  and the spec's decision row, declared by its block id on its issue. */
  const declared: readonly SeededInboxRow[] = [
    { askId: "ask-blocking", kind: "ask", made: "the blocking ask on CORE-2" },
    { askId: "ask-snoozed", kind: "ask", made: "the snoozed ask on CORE-3" },
    { askId: "ask-rotate", kind: "ask", made: "the rotate ask on CORE-4" },
    { askId: "ask-runbook", kind: "ask", made: "the runbook document's ask" },
    {
      blockId: "b-9f3c1a",
      issueKey: "CORE-1",
      kind: "block",
      made: "the spec decision block on CORE-1",
    },
  ];
  const decisionRow: InboxRowRead = {
    block_id: "b-9f3c1a",
    id: "ask-decision",
    issue_key: "CORE-1",
  };
  /** The four rows ahead of the decision row, which is the one a short set lacks. */
  const shortSet: readonly InboxRowRead[] = [
    { block_id: null, id: "ask-blocking", issue_key: "CORE-2" },
    { block_id: null, id: "ask-snoozed", issue_key: "CORE-3" },
    { block_id: null, id: "ask-rotate", issue_key: "CORE-4" },
    {
      block_id: null,
      document: { name: "Runbook", project: "CORE", slug: "runbook" },
      id: "ask-runbook",
      issue_key: null,
    },
  ];
  const wholeSet: readonly InboxRowRead[] = [...shortSet, decisionRow];
  const missingDecision = "    - the spec decision block on CORE-1 (block b-9f3c1a)";
  /** The fact the wait reads, which its failure starts with. */
  const fact = "inbox rows: the Inbox lists exactly the 5 rows the seed declares";
  /** The closing line of every failure before the owner's: how many rows the seed declares. */
  const declares = "  the seed declares 5 rows.";
  const owner =
    "  These rows are written by the seed (packages/dispatch/e2e/workspace.ts) and by Dispatch's " +
    "own document settlement, not by the change under test.";
  /** For every row that waits out its deadline: 300 ms on the moved clock. */
  const quick = { boundMs: 300, intervalMs: 20 };

  /** A reader that answers `answer(call)` for its 1-based call, or throws it when it is an error,
   *  and counts its calls. */
  function reader(answer: (call: number) => readonly InboxRowRead[] | Error) {
    const made = {
      calls: 0,
      read: async (): Promise<readonly InboxRowRead[]> => {
        made.calls += 1;
        const answered = answer(made.calls);
        if (answered instanceof Error) throw answered;
        return answered;
      },
    };
    return made;
  }

  /** Moves the clock `ms` on and checks that `waiting` has settled by then, so a wait that never
   *  ends fails on this line rather than on the runner's timeout. */
  async function settledAfter(ms: number, waiting: Promise<unknown>): Promise<void> {
    const settled = watch(waiting);
    await pass(ms);
    expect(
      settled(),
      `awaitSeededInbox had neither answered nor rejected once the fake clock moved ${ms} ms more`
    ).toBe(true);
  }

  /** Moves the clock to 1 ms short of `deadline` and checks that `waiting` has not settled, then
   *  1 ms and `interval` more and checks that it has: it settles at its deadline, or, where
   *  `interval` is given, no later than one interval past it. */
  async function settlesAt(
    deadline: number,
    waiting: Promise<unknown>,
    interval = 0
  ): Promise<void> {
    const settled = watch(waiting);
    await pass(deadline - 1);
    expect(
      settled(),
      "awaitSeededInbox had settled before the fake clock reached its deadline"
    ).toBe(false);
    await pass(1 + interval);
    const by = interval === 0 ? "reached its deadline" : "moved one interval past its deadline";
    expect(
      settled(),
      `awaitSeededInbox had neither answered nor rejected once the fake clock ${by}`
    ).toBe(true);
  }

  /** The message `waiting` rejects with, which must be an Error ending in the owner line. */
  async function failureOf(waiting: Promise<unknown>): Promise<string> {
    const message = await rejectionOf(waiting);
    expect(message.split("\n").at(-1)).toBe(owner);
    return message;
  }

  test("a row that arrives late is waited for", async () => {
    const inbox = reader((call) => (call < 3 ? shortSet : wholeSet));
    const waiting = awaitSeededInbox(declared, inbox.read, { boundMs: 10_000, intervalMs: 20 });
    // Reads at 0, 20 and 40 ms.
    await settledAfter(40, waiting);
    const match = await waiting;
    expect(match.reads).toBe(3);
    expect(match.line).toBe("inbox rows: 5 of 5 declared rows matched in 3 reads");
  });

  test("the right number of rows with one not declared names it and the absent row", async () => {
    // The stray row carries the declared block id on another issue, so it is not the decision row.
    const stray: InboxRowRead = { block_id: "b-9f3c1a", id: "ask-stray", issue_key: "CORE-7" };
    const inbox = reader(() => [...shortSet, stray]);
    const waiting = awaitSeededInbox(declared, inbox.read, quick);
    await settledAfter(quick.boundMs, waiting);
    const message = await failureOf(waiting);
    expect(message).toContain(
      [
        "  the last read answered: 5 rows",
        "  missing (the seed declares it, the Inbox did not list it):",
        missingDecision,
        "  unexpected (the Inbox listed it, the seed declares no such row):",
        "    - ask ask-stray on CORE-7 (block b-9f3c1a)",
        declares,
      ].join("\n")
    );
  });

  test("every declared row and one more names the extra row and no missing row", async () => {
    const extra: InboxRowRead = { block_id: null, id: "ask-extra", issue_key: "CORE-9" };
    const inbox = reader(() => [...wholeSet, extra]);
    const waiting = awaitSeededInbox(declared, inbox.read, quick);
    await settledAfter(quick.boundMs, waiting);
    const message = await failureOf(waiting);
    expect(message).toContain(
      [
        "  the last read answered: 6 rows",
        "  missing (the seed declares it, the Inbox did not list it):",
        "    - none",
        "  unexpected (the Inbox listed it, the seed declares no such row):",
        "    - ask ask-extra on CORE-9 (block none)",
        declares,
      ].join("\n")
    );
  });

  test("a row that never arrives is named missing after the deadline", async () => {
    const inbox = reader(() => shortSet);
    const waiting = awaitSeededInbox(declared, inbox.read, quick);
    await settlesAt(quick.boundMs, waiting);
    const message = await failureOf(waiting);
    const waited = message.match(
      new RegExp(`^${fact}: still not so after (\\d+\\.\\d) s and ${inbox.calls} reads\\.\\n`)
    );
    expect(waited).not.toBeNull();
    expect(Number(waited?.[1])).toBeGreaterThanOrEqual(0.3);
    expect(message).toContain(
      [
        "  the last read answered: 4 rows",
        "  missing (the seed declares it, the Inbox did not list it):",
        missingDecision,
        "  unexpected (the Inbox listed it, the seed declares no such row):",
        "    - none",
        declares,
      ].join("\n")
    );
    expect(message).not.toContain("the last read failed");
  });

  test("a wait given the browser rows' bound ends at its 15 s", async () => {
    // `e2e/workspace.e2e.ts` passes its project's expect timeout, so this deadline is the one
    // its seed's wait has.
    const inbox = reader(() => shortSet);
    const waiting = awaitSeededInbox(declared, inbox.read, { boundMs: expectTimeout });
    await settlesAt(15_000, waiting);
    const message = await failureOf(waiting);
    expect(message.split("\n")[0]).toBe(
      `${fact}: still not so after 15.0 s and ${inbox.calls} reads.`
    );
  });

  test("the whole set at once returns on the first read", async () => {
    const inbox = reader(() => wholeSet);
    const waiting = awaitSeededInbox(declared, inbox.read, quick);
    await settledAfter(0, waiting);
    const match = await waiting;
    expect(inbox.calls).toBe(1);
    expect(match.reads).toBe(1);
    expect(match.line).toBe("inbox rows: 5 of 5 declared rows matched in 1 read");
  });

  test("an abort while a read hangs rejects with Interrupted at once", async () => {
    const asked = Promise.withResolvers<void>();
    const stopping = new AbortController();
    const waiting = awaitSeededInbox(
      declared,
      () => {
        asked.resolve();
        return new Promise<never>(() => {});
      },
      { boundMs: 10_000, intervalMs: 20, signal: stopping.signal }
    );
    await asked.promise;
    // The clock does not move after the abort: "at once" is before any timer fires.
    stopping.abort();
    await settledAfter(0, waiting);
    await expect(waiting).rejects.toBeInstanceOf(Interrupted);
  });

  test("reads that fail first and then answer the whole set return", async () => {
    const inbox = reader((call) =>
      call <= 3 ? new Error("GET /api/v1/inbox failed: 502 bad gateway") : wholeSet
    );
    const waiting = awaitSeededInbox(declared, inbox.read, { boundMs: 10_000, intervalMs: 20 });
    // Reads at 0, 20, 40 and 60 ms.
    await settledAfter(60, waiting);
    const match = await waiting;
    expect(inbox.calls).toBe(4);
    expect(match.reads).toBe(inbox.calls);
    expect(match.line).toBe(`inbox rows: 5 of 5 declared rows matched in ${inbox.calls} reads`);
  });

  test("reads that always fail say that no read answered, and the last error", async () => {
    const inbox = reader((call) => new Error(`GET /api/v1/inbox failed: 500 attempt ${call}`));
    const waiting = awaitSeededInbox(declared, inbox.read, quick);
    await settledAfter(quick.boundMs, waiting);
    const message = await failureOf(waiting);
    const lines = message.split("\n");
    expect(lines[0]).toMatch(
      new RegExp(`^${fact}: no read answered in \\d+\\.\\d s over ${inbox.calls} reads\\.$`)
    );
    expect(lines.slice(1)).toEqual([
      `  the last read failed: GET /api/v1/inbox failed: 500 attempt ${inbox.calls}`,
      declares,
      owner,
    ]);
  });

  test("a second copy of a declared row is unexpected, and no row is missing", async () => {
    const inbox = reader(() => [...wholeSet, shortSet[1]]);
    const waiting = awaitSeededInbox(declared, inbox.read, quick);
    await settledAfter(quick.boundMs, waiting);
    const message = await failureOf(waiting);
    expect(message).toContain(
      [
        "  the last read answered: 6 rows",
        "  missing (the seed declares it, the Inbox did not list it):",
        "    - none",
        "  unexpected (the Inbox listed it, the seed declares no such row):",
        "    - ask ask-snoozed on CORE-3 (block none)",
        declares,
      ].join("\n")
    );
  });

  test("a short set and then failed reads name the missing row and the last error", async () => {
    const inbox = reader((call) =>
      call === 1 ? shortSet : new Error(`GET /api/v1/inbox failed: 500 attempt ${call}`)
    );
    const waiting = awaitSeededInbox(declared, inbox.read, quick);
    await settledAfter(quick.boundMs, waiting);
    const message = await failureOf(waiting);
    expect(message).toStartWith(`${fact}: still not so after `);
    expect(message).toContain(
      [
        "  the last read answered: 4 rows",
        "  missing (the seed declares it, the Inbox did not list it):",
        missingDecision,
        "  unexpected (the Inbox listed it, the seed declares no such row):",
        "    - none",
        `  the last read failed: GET /api/v1/inbox failed: 500 attempt ${inbox.calls}`,
        declares,
        owner,
      ].join("\n")
    );
  });

  test("a read that never answers is a failed read once the deadline passes", async () => {
    const waiting = awaitSeededInbox(declared, () => new Promise<never>(() => {}), quick);
    await settlesAt(quick.boundMs, waiting);
    const message = await failureOf(waiting);
    expect(message.split("\n").slice(1)).toEqual([
      "  the last read failed: the read had not answered within 0.3 s",
      declares,
      owner,
    ]);
  });

  test("a read that hangs near the deadline holds the wait one interval past it at most", async () => {
    // Short sets answer at once for the first 200 ms; the read that starts after that never
    // answers, and may take only the time the deadline leaves it, not a whole deadline.
    const started = Date.now();
    let calls = 0;
    const read = (): Promise<readonly InboxRowRead[]> => {
      calls += 1;
      return Date.now() - started < 200 ? Promise.resolve(shortSet) : new Promise<never>(() => {});
    };
    const waiting = awaitSeededInbox(declared, read, quick);
    await settlesAt(quick.boundMs, waiting, quick.intervalMs);
    const message = await failureOf(waiting);
    expect(calls).toBeGreaterThan(1);
    const lines = message.split("\n");
    expect(lines[0]).toMatch(
      new RegExp(`^${fact}: still not so after \\d+\\.\\d s and ${calls} reads\\.$`)
    );
    expect(lines.slice(1, -3)).toEqual([
      "  the last read answered: 4 rows",
      "  missing (the seed declares it, the Inbox did not list it):",
      missingDecision,
      "  unexpected (the Inbox listed it, the seed declares no such row):",
      "    - none",
    ]);
    expect(lines.at(-3)).toMatch(
      /^ {2}the last read failed: the read had not answered within 0\.\d s$/
    );
    expect(lines.at(-2)).toBe(declares);
    expect(lines.at(-1)).toBe(owner);
  });

  test("the wait ends at the deadline and starts no read after it", async () => {
    // Reads at 0 ms and at 200 ms; the second sleep is cut to the 100 ms the deadline leaves, so
    // no third read starts at 400 ms with no time left to answer in.
    const inbox = reader(() => shortSet);
    const waiting = awaitSeededInbox(declared, inbox.read, { boundMs: 300, intervalMs: 200 });
    await settlesAt(300, waiting);
    const message = await failureOf(waiting);
    expect(inbox.calls).toBeLessThanOrEqual(2);
    expect(message.split("\n")[0]).toMatch(/ and [12] reads?\.$/);
    expect(message).not.toContain("the last read failed");
  });

  test("an unexpected row on a document is named by the document", async () => {
    const stray: InboxRowRead = {
      block_id: null,
      document: { name: "Notes", project: "CORE", slug: "notes" },
      id: "ask-notes",
      issue_key: null,
    };
    const inbox = reader(() => [...wholeSet, stray]);
    const waiting = awaitSeededInbox(declared, inbox.read, quick);
    await settledAfter(quick.boundMs, waiting);
    const message = await failureOf(waiting);
    expect(message).toContain("    - ask ask-notes on the document Notes (block none)\n");
  });

  test("an abort while it sleeps between reads rejects with Interrupted at once", async () => {
    const stopping = new AbortController();
    const asked = Promise.withResolvers<void>();
    const inbox = reader(() => {
      asked.resolve();
      return shortSet;
    });
    const waiting = awaitSeededInbox(declared, inbox.read, {
      boundMs: 10_000,
      intervalMs: 5_000,
      signal: stopping.signal,
    });
    // The first read has answered, and once its promises have run the helper is in its 5 s
    // sleep. The clock does not move after the abort: "at once" is before any timer fires.
    await asked.promise;
    await nextTurn();
    stopping.abort();
    await settledAfter(0, waiting);
    await expect(waiting).rejects.toBeInstanceOf(Interrupted);
    expect(inbox.calls).toBe(1);
  });

  test("a read that never holds gives up within 1 s of its 2 s bound, naming the rows it last read", async () => {
    const inbox = reader(() => shortSet);
    const waiting = awaitSeededInbox(declared, inbox.read, { boundMs: neverHoldsBoundMs });
    const at = await clockWhenSettled(waiting, unsettledLimitMs);
    expect(at).toBeGreaterThanOrEqual(neverHoldsBoundMs);
    expect(at).toBeLessThanOrEqual(neverHoldsBoundMs + pastBoundMs);
    expect(await failureOf(waiting)).toBe(
      [
        `${fact}: still not so after 2.0 s and ${inbox.calls} reads.`,
        "  the last read answered: 4 rows",
        "  missing (the seed declares it, the Inbox did not list it):",
        missingDecision,
        "  unexpected (the Inbox listed it, the seed declares no such row):",
        "    - none",
        declares,
        owner,
      ].join("\n")
    );
  });
});

describe("awaitDecisionBlock", () => {
  onFakeClock();

  /** A read of an issue's open asks that answers `answer(call)` for its 1-based call, and counts
   *  its calls. */
  function openAsks(answer: (call: number) => readonly OpenAskRead[]) {
    const made = {
      calls: 0,
      read: async (): Promise<readonly OpenAskRead[]> => {
        made.calls += 1;
        return answer(made.calls);
      },
    };
    return made;
  }

  test("a block that arrives on the third read is the answer", async () => {
    const asks = openAsks((call) =>
      call < 3 ? [] : [{ block_id: "b-9f3c1a", id: "ask-decision" }]
    );
    const waiting = awaitDecisionBlock("CORE-1", asks.read, neverHoldsBoundMs);
    // Reads at 0, 100 and 200 ms.
    expect(await clockWhenSettled(waiting, neverHoldsBoundMs)).toBe(200);
    expect(await waiting).toBe("b-9f3c1a");
    expect(asks.calls).toBe(3);
  });

  test("open asks that never name a block give up within 1 s of the 2 s bound, naming the last read", async () => {
    const asks = openAsks((call) => [{ block_id: null, id: `ask-other-${call}` }]);
    const waiting = awaitDecisionBlock("CORE-1", asks.read, neverHoldsBoundMs);
    const at = await clockWhenSettled(waiting, unsettledLimitMs);
    expect(at).toBeGreaterThanOrEqual(neverHoldsBoundMs);
    expect(at).toBeLessThanOrEqual(neverHoldsBoundMs + pastBoundMs);
    expect(await rejectionOf(waiting)).toBe(
      [
        "seedWorkspace: CORE-1's open asks name its spec's decision block: still not so after " +
          `2.0 s and ${asks.calls} reads.`,
        `  the last read answered: ask ask-other-${asks.calls} (block none)`,
      ].join("\n")
    );
  });
});

describe("awaitPostgres", () => {
  onFakeClock();

  test("a server that never answers gives up within 1 s of the 2 s bound, naming psql's last error", async () => {
    const attempts: { readonly query: string; readonly limitMs: number }[] = [];
    const refused = (attempt: number) =>
      `psql: error: connection to server at "127.0.0.1", port 55432 failed: Connection refused ` +
      `(attempt ${attempt})`;
    const probe = async (query: string, limitMs: number): Promise<string> => {
      attempts.push({ limitMs, query });
      throw new Error(refused(attempts.length));
    };
    const waiting = awaitPostgres("127.0.0.1:55432", probe, neverHoldsBoundMs);
    const at = await clockWhenSettled(waiting, unsettledLimitMs);
    expect(at).toBeGreaterThanOrEqual(neverHoldsBoundMs);
    expect(at).toBeLessThanOrEqual(neverHoldsBoundMs + pastBoundMs);
    expect(await rejectionOf(waiting)).toBe(
      [
        `PostgreSQL at 127.0.0.1:55432 answers \`select 1\`: no read answered in 2.0 s over ` +
          `${attempts.length} reads.`,
        `  the last read failed: ${refused(attempts.length)}`,
      ].join("\n")
    );
    // Attempts at 0, 500, 1000 and 1500 ms, each given the time the deadline left it then.
    expect(attempts).toEqual(
      [2_000, 1_500, 1_000, 500].map((limitMs) => ({ limitMs, query: "select 1" }))
    );
  });
});

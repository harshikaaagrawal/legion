import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import {
  copyFileSync,
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { createConnection } from "node:net";
import { join } from "node:path";
import { claudeExecutable, readLines, record } from "./claude-bridge-stop-probe";

const [work, pin, bunx, keyFile] = process.argv.slice(2);
const probe = join(import.meta.dir, "claude-bridge-stop-probe.ts");
const model = process.env.CLAUDE_BRIDGE_STOP_MODEL || "claude-haiku-4-5";
// initialize's bound is 30 s; stop's is 3 s. The check allows 2 s, independently of
// when this client gives up reading the answer. A complete long turn includes 30 s of Bash
// and two model calls, so leave room for the provider before calling a control inconclusive.
const startupMs = 30_000;
const modelMs = 90_000;
const stopAnswerMs = 5_000;
const stopLimitMs = 2_000;
const quietMs = 3_000;
// slow.sh sleeps 30 times for 1 s between writing slow-started and slow-finished.
const slowMs = 30_000;
const interrupted = ["aborted_streaming", "aborted_tools", "stop_hook_prevented"];
const long =
  "Use the Bash tool to run exactly `sh ./slow.sh` in the foreground (not in the background; it takes 30 seconds). After it finishes, reply with the single word DONE.";

type Block = { type: string; text?: string; name?: string; input?: { command?: string } };
type Frame = {
  type?: string;
  subtype?: string;
  id?: string;
  command?: string;
  success?: boolean;
  agentInvoked?: boolean;
  error?: unknown;
  data?: { isStreaming?: boolean };
  message?: { content?: string | Block[] };
  session_id?: string;
  isReplay?: boolean;
  is_error?: boolean;
  result?: string;
  terminal_reason?: string;
  errors?: string[];
  claude_code_version?: string;
  mcp_servers?: { name: string; status: string }[];
  request?: { subtype?: string };
  request_id?: string;
  response?: { request_id?: string; subtype?: string; response?: { pid?: number } };
};
type Answer = {
  id: string;
  ok?: boolean;
  outcome?: string;
  code?: string;
  withdrawn?: string[];
  running?: boolean;
  turn?: string;
};
type TraceRow = { ms: number; channel: string; line: string; pid?: number };
type Observation = TraceRow & { index: number; frame: Frame };
type Arm = "head" | "base";
type Step = { input: Observation; result: Observation; stream: Observation[] };
type Identity = { pid: number; exe: string; started: string; session: string };
type Shell = { pid: number; started: string; seenAtMs: number };
type Timing = {
  ms: number;
  answerMs: number;
  beforeInit: boolean;
  retriedAtInit: boolean;
  answerAfterResult: boolean;
  terminalReason?: string;
};
type Delivery = { id: string; content: string; message: string };

function text(frame: Frame): string {
  const content = frame.message?.content;
  if (typeof content === "string") return content;
  return (
    content
      ?.filter((block) => block.type === "text")
      .map((block) => block.text)
      .join("\n") ?? ""
  );
}

function parseRows<T>(raw: string): T[] {
  const end = raw.lastIndexOf("\n");
  return end < 0
    ? []
    : raw
        .slice(0, end)
        .split("\n")
        .filter(Boolean)
        .map((line) => JSON.parse(line) as T);
}

function hasId(row: TraceRow, channel: string, id: string): boolean {
  if (row.channel !== channel) return false;
  const frame: unknown = JSON.parse(row.line);
  return frame !== null && typeof frame === "object" && "id" in frame && frame.id === id;
}

async function until<T>(read: () => T | undefined, ms: number, what: string): Promise<T> {
  const deadline = performance.now() + ms;
  do {
    const value = read();
    if (value !== undefined) return value;
    await Bun.sleep(20);
  } while (performance.now() < deadline);
  throw new Error(`timed out waiting for ${what} (${ms} ms)`);
}

// A turns update wakes its waiter in the socket's read callback, without a filesystem poll
// before sending the early stop. The same reader keeps all RPC and inbox answers for assertions.
class Rows<T> {
  readonly values: T[] = [];
  readonly changed = new Set<() => void>();
  failure?: Error;

  push(value: T) {
    this.values.push(value);
    for (const notify of this.changed) notify();
  }

  close(error: Error) {
    this.failure = error;
    for (const notify of this.changed) notify();
  }

  async wait(match: (row: T) => boolean, ms: number, what: string, from = 0): Promise<T> {
    const { promise, resolve, reject } = Promise.withResolvers<T>();
    let cursor = from;
    const check = () => {
      for (; cursor < this.values.length; cursor++) {
        if (match(this.values[cursor])) {
          resolve(this.values[cursor]);
          return;
        }
      }
      if (this.failure) reject(this.failure);
    };
    this.changed.add(check);
    const timer = setTimeout(
      () => reject(new Error(`timed out waiting for ${what} (${ms} ms)`)),
      ms
    );
    try {
      check();
      return await promise;
    } finally {
      this.changed.delete(check);
      clearTimeout(timer);
    }
  }
}

class Inbox {
  readonly rows = new Rows<Answer>();
  readonly socket;
  readonly connected = Promise.withResolvers<void>();

  constructor(
    readonly trace: string,
    readonly label: string,
    path: string
  ) {
    this.socket = createConnection({ path });
    this.socket.once("connect", this.connected.resolve);
    this.socket.on("error", (err) => {
      this.connected.reject(err);
      this.rows.close(err);
    });
    this.socket.once("close", () => this.rows.close(new Error(`${label} inbox socket closed`)));
    readLines(this.socket, (line) => {
      record(trace, `inbox.${label}.out`, line);
      this.rows.push(JSON.parse(line) as Answer);
    });
  }

  write(row: object) {
    const line = JSON.stringify(row);
    record(this.trace, `inbox.${this.label}.in`, line);
    this.socket.write(`${line}\n`);
  }
}

class Session {
  readonly id = randomUUID();
  readonly home: string;
  readonly cwd: string;
  readonly config: string;

  constructor(readonly dir: string) {
    this.home = join(dir, "home");
    this.cwd = join(dir, "cwd");
    this.config = join(dir, "config");
    for (const path of [this.home, this.cwd, this.config]) mkdirSync(path, { recursive: true });
    writeFileSync(
      join(this.cwd, "slow.sh"),
      `#!/bin/sh
printf '%s\\n' "$$" > slow-started
for i in $(seq 1 30); do sleep 1; done
printf '%s\\n' slept > slow-finished
`
    );
    writeFileSync(
      join(dir, "prompt.txt"),
      "This is a local smoke proof. Follow the current user prompt literally. Do not inspect the environment or use tools unless asked.\n"
    );
  }

  transcriptPath(): string | undefined {
    const projects = join(this.config, "projects");
    if (!existsSync(projects)) return undefined;
    for (const project of readdirSync(projects)) {
      const file = join(projects, project, `${this.id}.jsonl`);
      if (existsSync(file)) return file;
    }
  }

  transcript(): string {
    const path = this.transcriptPath();
    return path ? readFileSync(path, "utf8") : "";
  }
}

class Bridge {
  readonly dir: string;
  readonly trace: string;
  readonly signFile: string;
  readonly rpc = new Rows<Frame>();
  readonly logs = new Rows<string>();
  readonly sockets: Inbox[] = [];
  readonly closed = Promise.withResolvers<void>();
  readonly proc;
  path = "";
  #stop?: Promise<void>;
  #traceBytes = -1;
  #rows: TraceRow[] = [];
  // Complete trace rows never change. null caches a Claude line with invalid JSON.
  #observations: (Observation | null | undefined)[] = [];

  constructor(
    readonly session: Session,
    readonly arm: Arm,
    readonly resume: boolean,
    name: string
  ) {
    this.dir = join(session.dir, name);
    mkdirSync(this.dir);
    this.trace = join(this.dir, "trace.jsonl");
    this.signFile = join(this.dir, "mcp-environment.json");
    writeFileSync(this.trace, "");
    const config = join(this.dir, "mcp.json");
    writeFileSync(
      config,
      JSON.stringify({
        mcpServers: {
          legion: {
            command: process.execPath,
            args: [probe, "mcp", this.signFile],
          },
        },
      })
    );
    // Keep Argv's two plugin slots without loading its Dispatch hooks or giving the run a live
    // listener. The only MCP server is the receiver above, launched by Claude Code itself.
    const plugins = join(this.dir, "plugins");
    for (const [path, name] of [
      [plugins, "bridge-proof"],
      [join(plugins, "legion"), "bridge-proof-legion"],
    ]) {
      mkdirSync(join(path, ".claude-plugin"), { recursive: true });
      writeFileSync(join(path, ".claude-plugin", "plugin.json"), JSON.stringify({ name }));
    }
    record(this.trace, "case", JSON.stringify({ arm, resume, session: session.id }));
    this.proc = spawn(
      join(work, "bin", `legion-${arm}`),
      [
        "claude-bridge",
        "--",
        process.execPath,
        probe,
        "tap",
        this.trace,
        keyFile,
        bunx,
        pin,
        "-p",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--verbose",
        "--replay-user-messages",
        "--thinking-display",
        "summarized",
        "--permission-mode",
        "bypassPermissions",
        "--strict-mcp-config",
        "--mcp-config",
        config,
        "--plugin-dir",
        plugins,
        "--plugin-dir",
        join(plugins, "legion"),
        "--model",
        model,
        resume ? "--resume" : "--session-id",
        session.id,
        "--append-system-prompt-file",
        join(session.dir, "prompt.txt"),
      ],
      {
        cwd: session.cwd,
        detached: true,
        stdio: ["pipe", "pipe", "pipe"],
        env: {
          PATH: process.env.PATH,
          HOME: session.home,
          TMPDIR: work,
          BUN_INSTALL_CACHE_DIR: process.env.BUN_INSTALL_CACHE_DIR,
          ANTHROPIC_BASE_URL: process.env.ANTHROPIC_BASE_URL,
          CLAUDE_CONFIG_DIR: session.config,
          CLAUDE_CODE_DISABLE_CRON: "1",
          LEGION_ROLE: "implementer",
          LEGION_ISSUE: "BRIDGE-PROOF",
        },
      }
    );
    readLines(this.proc.stdout, (line) => {
      record(this.trace, "rpc.out", line);
      this.rpc.push(JSON.parse(line) as Frame);
    });
    readLines(this.proc.stderr, (line) => {
      record(this.trace, "stderr", line);
      this.logs.push(line);
    });
    this.proc.stdin.on("error", (error) => this.rpc.close(error));
    this.proc.on("error", (error) => this.rpc.close(error));
    this.proc.once("close", (code, signal) => {
      record(this.trace, "bridge", JSON.stringify({ exit: code, signal, pid: this.proc.pid }));
      const error = new Error(`bridge exited (code ${code}, signal ${signal}); see ${this.trace}`);
      this.rpc.close(error);
      this.logs.close(error);
      this.closed.resolve();
    });
  }

  rows(): TraceRow[] {
    const bytes = statSync(this.trace).size;
    if (bytes !== this.#traceBytes) {
      this.#rows = parseRows<TraceRow>(readFileSync(this.trace, "utf8"));
      this.#traceBytes = bytes;
    }
    return this.#rows;
  }

  stream(from = 0): Observation[] {
    const rows = this.rows();
    const found: Observation[] = [];
    for (let index = from; index < rows.length; index++) {
      const row = rows[index];
      if (row.channel !== "claude.in" && row.channel !== "claude.out") continue;
      let observation = this.#observations[index];
      if (observation === undefined) {
        try {
          observation = { ...row, index, frame: JSON.parse(row.line) as Frame };
        } catch (error) {
          if (!(error instanceof SyntaxError)) throw error;
          observation = null;
        }
        this.#observations[index] = observation;
      }
      if (observation) found.push(observation);
    }
    return found;
  }

  async inbox(label: string): Promise<Inbox> {
    if (!this.path) {
      this.path = await until(
        () => {
          if (this.rpc.failure) throw this.rpc.failure;
          const row = this.rows().find((item) => item.channel === "tap");
          if (!row) return undefined;
          const frame: unknown = JSON.parse(row.line);
          return frame !== null &&
            typeof frame === "object" &&
            "inbox" in frame &&
            typeof frame.inbox === "string" &&
            frame.inbox
            ? frame.inbox
            : undefined;
        },
        startupMs,
        "tap's inbox path"
      );
    }
    const inbox = new Inbox(this.trace, label, this.path);
    this.sockets.push(inbox);
    const timer = setTimeout(
      () => inbox.connected.reject(new Error(`${label} inbox did not connect`)),
      stopAnswerMs
    );
    try {
      await inbox.connected.promise;
    } finally {
      clearTimeout(timer);
    }
    return inbox;
  }

  async turns(): Promise<Inbox> {
    const watch = await this.inbox("turns");
    watch.write({ id: randomUUID(), kind: "turns" });
    await watch.rows.wait((row) => row.running === false, startupMs, "initial idle turn watch");
    return watch;
  }

  async rpcRequest(type: string, fields: object = {}): Promise<Frame> {
    const id = randomUUID();
    const line = JSON.stringify({ type, id, ...fields });
    record(this.trace, "rpc.in", line);
    this.proc.stdin.write(`${line}\n`);
    const answer = await this.rpc.wait(
      (row) => row.type === "response" && row.id === id,
      startupMs,
      `${type} RPC response`
    );
    assert(answer.success && answer.command === type, `${type} RPC failed`);
    return answer;
  }

  async step(content: string, from: number): Promise<Step> {
    return until(
      () => {
        if (this.rpc.failure) throw this.rpc.failure;
        const stream = this.stream(from);
        const input = stream.find(
          (row) =>
            row.channel === "claude.in" && row.frame.type === "user" && text(row.frame) === content
        );
        const result =
          input &&
          stream.find(
            (row) =>
              row.index > input.index && row.channel === "claude.out" && row.frame.type === "result"
          );
        return input && result
          ? {
              input,
              result,
              stream: stream.filter((row) => row.index > input.index && row.index <= result.index),
            }
          : undefined;
      },
      modelMs,
      "Claude's result for the submitted step"
    );
  }

  async idle(watch: Inbox, from: number) {
    await watch.rows.wait((row) => row.running === false, modelMs, "end of watched turn", from);
    // This reply is ordered behind all earlier frames in the RPC pipe.
    assert(
      (await this.rpcRequest("get_state")).data?.isStreaming === false,
      "the shim does not see an idle turn"
    );
  }

  async cleanup() {
    this.#stop ??= this.finish();
    await this.#stop;
  }

  private async finish() {
    for (const socket of this.sockets) socket.socket.destroy();
    const pid = this.proc.pid;
    if (pid !== undefined) {
      this.proc.stdin.end();
      // After stdin EOF the bridge allows 7.1 s to end. Also kill its process group so a
      // native child of bunx, an MCP server or a tool cannot survive a failed measurement.
      const exited = this.closed.promise.then(() => true);
      const closed = await Promise.race([exited, Bun.sleep(8_000).then(() => false)]);
      try {
        process.kill(-pid, "SIGKILL");
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "ESRCH") throw error;
      }
      if (!closed) await Promise.race([exited, Bun.sleep(1_000)]);
    }
    const transcript = this.session.transcriptPath();
    if (transcript) copyFileSync(transcript, join(this.dir, "transcript.jsonl"));
  }
}

let live: Bridge | undefined;
for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, async () => {
    try {
      await live?.cleanup();
    } finally {
      process.exit(signal === "SIGINT" ? 130 : 143);
    }
  });
}

async function withBridge<T>(
  session: Session,
  name: string,
  run: (bridge: Bridge) => Promise<T>,
  arm: Arm = "head",
  resume = false
): Promise<T> {
  const bridge = new Bridge(session, arm, resume, name);
  live = bridge;
  try {
    return await run(bridge);
  } finally {
    await bridge.cleanup();
    live = undefined;
  }
}

function delivery(inbox: Inbox, content: string): Delivery {
  const row = { id: randomUUID(), content, message: randomUUID() };
  inbox.write(row);
  return row;
}

function press(inbox: Inbox, turn: string) {
  const id = randomUUID();
  inbox.write({ id, kind: "stop", turn });
  return id;
}

function isInit(row: Observation): boolean {
  return (
    row.channel === "claude.out" && row.frame.type === "system" && row.frame.subtype === "init"
  );
}

function isInterrupt(row: Observation): boolean {
  return (
    row.channel === "claude.in" &&
    row.frame.type === "control_request" &&
    row.frame.request?.subtype === "interrupt"
  );
}

// The state and start time (clock ticks after boot) in /proc/<pid>/stat: together they tell a
// running process from one that exited (Z, X) and from a later process given the same PID.
function procStat(pid: number): { state: string; started: string } | undefined {
  let stat: string;
  try {
    stat = readFileSync(`/proc/${pid}/stat`, "utf8");
  } catch (error) {
    const code = (error as NodeJS.ErrnoException).code;
    if (code === "ENOENT" || code === "ESRCH") return undefined;
    throw error;
  }
  const fields = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
  return { state: fields[0], started: fields[19] };
}

function processIdentity(step: Step, session: Session): Identity {
  const init = step.stream.find(isInit);
  const pid = init?.pid;
  assert(
    init && pid && step.result.pid === pid,
    "tap did not capture Claude's real PID for the init and result"
  );
  assert(
    init.frame.session_id === session.id && step.result.frame.session_id === session.id,
    "Claude changed session IDs"
  );
  const exe = claudeExecutable(pid);
  assert(exe, `Claude's reported PID ${pid} is not a live native Claude executable`);
  const started = procStat(pid)?.started;
  assert(started, `could not read the start time of Claude PID ${pid}`);
  return { pid, exe, started, session: session.id };
}

function timing(bridge: Bridge, stopId: string, step: Step): Timing {
  const rows = bridge.rows();
  const request = rows.findIndex((row) => hasId(row, "inbox.stop.in", stopId));
  const answer = rows.findIndex((row) => hasId(row, "inbox.stop.out", stopId));
  assert(request !== -1 && answer !== -1, "stop request and answer were not both captured");
  const init = step.stream.find(isInit);
  const interrupts = step.stream.filter(isInterrupt);
  const ms = step.result.ms - rows[request].ms;
  const answerMs = rows[answer].ms - rows[request].ms;
  const beforeInit = Boolean(init && interrupts[0] && interrupts[0].index < init.index);
  const retriedAtInit = Boolean(init && interrupts[1] && init.index < interrupts[1].index);
  const answerAfterResult = step.result.index < answer;
  const terminalReason = step.result.frame.terminal_reason;
  record(
    bridge.trace,
    "timing",
    JSON.stringify({
      stopId,
      ms,
      answerMs,
      beforeInit,
      retriedAtInit,
      answerAfterResult,
      terminalReason,
      toolFinished: existsSync(join(bridge.session.cwd, "slow-finished")),
    })
  );
  return { ms, answerMs, beforeInit, retriedAtInit, answerAfterResult, terminalReason };
}

function stopped(answer: Answer, measured: Timing) {
  assert(measured.answerAfterResult, "the stop answered before Claude's result");
  assert(
    measured.terminalReason && interrupted.includes(measured.terminalReason),
    `Claude ended ${measured.terminalReason ?? "without a terminal reason"}, not interrupted`
  );
  assert(
    answer.ok && answer.outcome === "stopped",
    `the inbox answered ${answer.outcome ?? "with an error"}, not stopped`
  );
  assert(
    measured.ms >= 0 && measured.ms <= stopLimitMs,
    `the interrupted result took ${measured.ms} ms (limit ${stopLimitMs} ms)`
  );
  assert(
    measured.answerMs >= measured.ms && measured.answerMs <= stopLimitMs,
    `the stopped answer took ${measured.answerMs} ms (limit ${stopLimitMs} ms)`
  );
}

async function interruptedTranscript(bridge: Bridge, before: string, step: Step) {
  // The pin may stop at prompt_check, before writing/echoing a user row. In that case the
  // result names the check that aborted and the transcript must not contain the prompt.
  const promptCheck = step.result.frame.errors?.some((error) =>
    error.startsWith("prompt_check: the turn was stopped")
  );
  const delta = await until(
    () => {
      const after = bridge.session.transcript();
      if (!after.startsWith(before)) return undefined;
      const added = after.slice(before.length);
      if (promptCheck) return added;
      if (added.includes("[Request interrupted by user")) return added;
    },
    stopAnswerMs,
    "interruption in Claude's transcript"
  );
  if (promptCheck)
    assert(!delta.includes(text(step.input.frame)), "the unchecked prompt reached the transcript");
  record(
    bridge.trace,
    "transcript.interrupted",
    JSON.stringify({ bytesAdded: Buffer.byteLength(delta), promptCheck: Boolean(promptCheck) })
  );
}

async function reply(bridge: Bridge, inbox: Inbox, word: string) {
  const from = bridge.rows().length;
  const content = `Reply with the single word ${word}, and nothing else.`;
  const { id } = delivery(inbox, content);
  const answer = await inbox.rows.wait((row) => row.id === id, modelMs, `delivery of ${word}`);
  assert(answer.ok, `the inbox did not deliver ${word}`);
  const step = await bridge.step(content, from);
  assert(
    step.result.frame.terminal_reason === "completed" &&
      !step.result.frame.is_error &&
      step.result.frame.result?.trim() === word,
    `Claude did not complete the reply ${word}`
  );
  assert(
    bridge
      .stream(from)
      .filter(
        (row) =>
          row.channel === "claude.in" && row.frame.type === "user" && text(row.frame) === content
      ).length === 1,
    `Claude did not receive exactly one delivery of ${word}`
  );
  assert(
    step.stream.filter(
      (row) => row.channel === "claude.out" && row.frame.isReplay && text(row.frame) === content
    ).length === 1,
    `Claude did not echo exactly one delivery of ${word}`
  );
  await until(
    () => {
      const rows = parseRows<Frame>(bridge.session.transcript());
      return rows.filter((row) => row.type === "user" && text(row) === content).length === 1 &&
        rows.some((row) => row.type === "assistant" && text(row).trim() === word)
        ? true
        : undefined;
    },
    stopAnswerMs,
    `user and assistant rows for ${word}`
  );
  return processIdentity(step, bridge.session);
}

async function nextSend(bridge: Bridge, inbox: Inbox, watch: Inbox, previous: Identity) {
  const from = watch.rows.values.length;
  const after = await reply(bridge, inbox, "CONTINUED");
  await bridge.idle(watch, from);
  assert.deepEqual(
    after,
    previous,
    "next Send changed the native PID, its process start time, or the session"
  );
  record(bridge.trace, "identity", JSON.stringify({ before: previous, after }));
}

async function early(mode: "fresh" | "resumed" | "later") {
  for (let attempt = 1; attempt <= 3; attempt++) {
    const session = new Session(join(work, `early-${mode}-${attempt}`));
    if (mode === "resumed") {
      await withBridge(session, "before-resume", async (bridge) => {
        await reply(bridge, await bridge.inbox("delivery"), "WARMED");
      });
    }
    const measured = await withBridge(
      session,
      "sample",
      async (bridge) => {
        const inbox = await bridge.inbox("delivery");
        const stop = await bridge.inbox("stop");
        const watch = await bridge.turns();
        if (mode === "later") {
          const from = watch.rows.values.length;
          await reply(bridge, inbox, "WARMED");
          await bridge.idle(watch, from);
        }
        const before = session.transcript();
        const from = bridge.rows().length;
        const rpcFrom = bridge.rpc.values.length;
        const turnFrom = watch.rows.values.length;
        const { id, message } = delivery(inbox, long);
        const turn = await watch.rows.wait(
          (row) => row.running === true,
          startupMs,
          "first running turns update",
          turnFrom
        );
        assert(turn.turn, "running update did not name a turn");
        const stopId = press(stop, turn.turn);
        const answer = await stop.rows.wait(
          (row) => row.id === stopId,
          stopAnswerMs,
          "early stop answer"
        );
        const step = await bridge.step(long, from);
        const measured = timing(bridge, stopId, step);
        if (mode !== "later") {
          const prior = bridge.stream().filter((row) => row.index < step.input.index);
          const startup =
            mode === "resumed"
              ? prior.find(
                  (row) =>
                    row.channel === "claude.in" && row.frame.request?.subtype === "initialize"
                )
              : prior.find(
                  (row) => row.channel === "claude.in" && text(row.frame).startsWith("/rename ")
                );
          const ready =
            mode === "resumed"
              ? prior.find(
                  (row) =>
                    row.channel === "claude.out" &&
                    row.frame.response?.request_id === startup?.frame.request_id &&
                    row.frame.type === "control_response" &&
                    row.frame.response?.subtype === "success"
                )
              : prior.find(
                  (row) =>
                    row.channel === "claude.out" &&
                    row.frame.type === "result" &&
                    !row.frame.is_error
                );
          assert(
            startup && ready && startup.index < ready.index,
            `${mode} did not hold input behind startup`
          );
          const sent = bridge.rows().findIndex((row) => hasId(row, "inbox.delivery.in", id));
          const held = sent >= 0 && sent < ready.index;
          record(
            bridge.trace,
            "startup",
            JSON.stringify({ mode, holdMs: ready.ms - startup.ms, held, releasedAtMs: ready.ms })
          );
          if (!held) return false;
          if (mode === "resumed") {
            assert(
              ready.frame.response?.response?.pid === step.result.pid,
              "resume initialize and the stopped turn named different Claude PIDs"
            );
          }
        }
        if (!measured.beforeInit) return false; // A late sample never counts, including on a control build.
        stopped(answer, measured);
        const accepted = await inbox.rows.wait(
          (row) => row.id === id,
          stopAnswerMs,
          "early delivery's answer"
        );
        assert(
          accepted.ok
            ? answer.withdrawn?.length === 0
            : accepted.code === "withdrawn" &&
                answer.withdrawn?.length === 1 &&
                answer.withdrawn[0] === message,
          "the early delivery was neither taken nor correctly withdrawn"
        );
        await interruptedTranscript(bridge, before, step);
        await bridge.idle(watch, turnFrom);
        const ends = bridge.rpc.values.slice(rpcFrom).filter((frame) => frame.type === "agent_end");
        assert(ends.length === 1, `shim saw ${ends.length} agent_end frames, expected one`);
        await nextSend(bridge, inbox, watch, processIdentity(step, session));
        return true;
      },
      "head",
      mode === "resumed"
    );
    if (measured) return;
    report(
      "c-bridge-stop",
      `${mode} attempt ${attempt}`,
      "not measured",
      "delivery missed the startup hold or the interrupt missed the pre-init window"
    );
  }
  throw new Error(
    "no interrupt before step init (and behind startup where applicable) in three attempts"
  );
}

async function toolStarted(bridge: Bridge, from: number): Promise<Shell> {
  const call = await until(
    () =>
      bridge
        .stream(from)
        .find(
          (row) =>
            row.channel === "claude.out" &&
            row.frame.type === "assistant" &&
            Array.isArray(row.frame.message?.content) &&
            row.frame.message.content.some(
              (block) =>
                block.type === "tool_use" &&
                block.name === "Bash" &&
                block.input?.command === "sh ./slow.sh"
            )
        ),
    modelMs,
    "Claude's foreground Bash call"
  );
  const marker = join(bridge.session.cwd, "slow-started");
  // The shell creates the file before printf writes its PID, so wait for the whole line.
  const line = await until(
    () => {
      if (!existsSync(marker)) return undefined;
      const written = readFileSync(marker, "utf8");
      return written.endsWith("\n") ? written : undefined;
    },
    stopAnswerMs,
    "the Bash script's start marker"
  );
  const seenAtMs = Date.now();
  assert(
    !existsSync(join(bridge.session.cwd, "slow-finished")),
    "the Bash script had already finished"
  );
  const pid = Number(line);
  const stat = Number.isSafeInteger(pid) && pid > 0 ? procStat(pid) : undefined;
  assert(
    stat && stat.state !== "Z" && stat.state !== "X",
    `slow-started holds ${JSON.stringify(line)}, not a running PID (${stat ? `state ${stat.state}` : "no such process"})`
  );
  record(
    bridge.trace,
    "tool.running",
    JSON.stringify({ toolUseAtMs: call.ms, shellPid: pid, shellStarted: stat.started })
  );
  return { pid, started: stat.started, seenAtMs };
}

// slow.sh writes slow-finished after its 30 sleeps of 1 s from slow-started. Look once that time,
// and quietMs more for the script's forks, has passed: a tool still running then, in the
// foreground or the background, has written slow-finished or still holds its PID.
async function toolStopped(bridge: Bridge, shell: Shell, terminalReason: string) {
  const finished = join(bridge.session.cwd, "slow-finished");
  const end = shell.seenAtMs + slowMs + quietMs;
  // null when the script's time passed without slow-finished. The read answers at `end`;
  // stopAnswerMs is only slack past it.
  const finishedAfterMs = await until(
    () => {
      if (existsSync(finished)) return Date.now() - shell.seenAtMs;
      if (Date.now() >= end) return null;
    },
    end - Date.now() + stopAnswerMs,
    `${slowMs + quietMs} ms after slow-started`
  );
  const afterMs = Date.now() - shell.seenAtMs;
  const stat = procStat(shell.pid);
  // null when no process, or a later one, holds the PID.
  const state = stat?.started === shell.started ? stat.state : null;
  const running = state !== null && state !== "Z" && state !== "X";
  record(
    bridge.trace,
    "tool.stopped",
    JSON.stringify({
      terminalReason,
      shellPid: shell.pid,
      shellState: state,
      shellRunning: running,
      finishedAfterMs,
      afterMs,
    })
  );
  assert(
    finishedAfterMs === null,
    `slow.sh wrote slow-finished ${finishedAfterMs} ms after slow-started: the tool was not stopped`
  );
  assert(
    !running,
    `slow.sh's PID ${shell.pid} was still running (state ${state}) ${afterMs} ms after slow-started`
  );
}

async function stopDuringTool(queue: boolean) {
  const session = new Session(join(work, queue ? "queue" : "mid-tool"));
  await withBridge(session, "sample", async (bridge) => {
    const watch = await bridge.turns();
    const inbox = await bridge.inbox("delivery");
    const stop = await bridge.inbox("stop");
    const turnFrom = watch.rows.values.length;
    const rpcFrom = bridge.rpc.values.length;
    const from = bridge.rows().length;
    const before = session.transcript();
    const person = queue ? delivery(inbox, long) : undefined;
    const prompt = person
      ? undefined
      : await bridge.rpcRequest("prompt", { deliveryId: randomUUID(), message: long });
    const turn = await watch.rows.wait(
      (row) => row.running === true,
      startupMs,
      "turn to stop mid-tool",
      turnFrom
    );
    assert(turn.turn, "tool turn did not have a bridge turn ID");
    const shell = await toolStarted(bridge, from);
    const pending: Delivery[] = [];
    if (person) {
      assert(
        (await inbox.rows.wait((row) => row.id === person.id, stopAnswerMs, "first delivery echo"))
          .ok,
        "first delivery was not taken"
      );
      pending.push(
        delivery(inbox, "Reply with the single word WITHDRAWSECOND, and nothing else."),
        delivery(inbox, "Reply with the single word WITHDRAWTHIRD, and nothing else.")
      );
      for (const item of pending) {
        await bridge.logs.wait(
          (line) => line.includes(`Envoy delivery ${item.id} waits for the next step`),
          stopAnswerMs,
          `queue admission of ${item.id}`
        );
      }
    }
    assert(
      !existsSync(join(session.cwd, "slow-finished")),
      "the tool ended before the stop was written"
    );
    const stopId = press(stop, turn.turn);
    const answer = await stop.rows.wait(
      (row) => row.id === stopId,
      stopAnswerMs,
      "mid-tool stop answer"
    );
    const step = await bridge.step(long, from);
    const measured = timing(bridge, stopId, step);
    if (person) {
      const replies = await Promise.all(
        pending.map((item) =>
          inbox.rows.wait((row) => row.id === item.id, modelMs, `answer for queued ${item.id}`)
        )
      );
      // In the no-withdrawal control the deliveries actually run. Let them finish so the
      // negative verdict has the same stream and transcript evidence as the positive one.
      for (let i = 0; i < replies.length; i++) {
        if (replies[i].ok) await bridge.step(pending[i].content, from);
      }
      const withdrew =
        pending.every(
          (item, i) =>
            !replies[i].ok &&
            replies[i].code === "withdrawn" &&
            answer.withdrawn?.[i] === item.message
        ) && answer.withdrawn?.length === pending.length;
      const input = bridge
        .stream(from)
        .filter((row) => row.channel === "claude.in" && row.frame.type === "user");
      const entered = pending.filter((item) =>
        input.some((row) => text(row.frame) === item.content)
      );
      record(
        bridge.trace,
        "queue",
        JSON.stringify({
          expected: pending.map((item) => item.message),
          answer,
          replies,
          entered: entered.map((item) => item.id),
        })
      );
      assert(
        withdrew && entered.length === 0,
        `queue failed: ${entered.length} held deliveries entered Claude; stop did not withdraw both in order`
      );
      const answerOrder = inbox.rows.values
        .filter((row) => pending.some((item) => item.id === row.id))
        .map((row) => row.id);
      assert.deepEqual(
        answerOrder,
        pending.map((item) => item.id),
        "queued deliveries were not answered in input order"
      );
    }
    stopped(answer, measured);
    // The pin can end a turn stopped after slow.sh started aborted_streaming as well as
    // aborted_tools, so the reason does not show that the tool stopped; toolStopped does.
    const reason = step.result.frame.terminal_reason;
    assert(
      reason === "aborted_streaming" || reason === "aborted_tools",
      `Claude ended ${reason}, not aborted_streaming or aborted_tools`
    );
    await toolStopped(bridge, shell, reason);
    await interruptedTranscript(bridge, before, step);
    await bridge.idle(watch, turnFrom);
    const frames = bridge.rpc.values.slice(rpcFrom);
    assert(
      frames.filter((frame) => frame.type === "agent_end").length === 1,
      "the shim did not receive exactly one agent_end"
    );
    if (prompt) {
      const results = frames.filter(
        (frame) => frame.type === "prompt_result" && frame.id === prompt.id
      );
      assert(
        results.length === 1 && results[0].agentInvoked && results[0].error === undefined,
        "the daemon prompt did not get one prompt_result without provider failure"
      );
    }
    await nextSend(bridge, inbox, watch, processIdentity(step, session));
    const input = bridge
      .stream(from)
      .filter((row) => row.channel === "claude.in" && row.frame.type === "user");
    const transcript = session.transcript();
    for (const item of pending) {
      assert(
        !input.some((row) => text(row.frame) === item.content) &&
          !transcript.includes(item.content),
        "a withdrawn delivery reached Claude's stdin or transcript"
      );
    }
  });
}

async function nothing() {
  const session = new Session(join(work, "nothing"));
  await withBridge(session, "sample", async (bridge) => {
    const watch = await bridge.turns();
    const inbox = await bridge.inbox("delivery");
    const stop = await bridge.inbox("stop");
    const warmFrom = watch.rows.values.length;
    await reply(bridge, inbox, "WARMED");
    const old = await watch.rows.wait(
      (row) => row.running === true,
      modelMs,
      "first turn ID",
      warmFrom
    );
    await bridge.idle(watch, warmFrom);
    assert(old.turn, "completed turn had no ID");
    // Claude writes its turn's transcript at the end. Establish quiet before snapshotting,
    // then keep observing for the full bridge stop bound after the idle request is answered.
    await Bun.sleep(quietMs);
    const snapshot = session.transcript();
    const from = bridge.rows().length;
    const idleId = press(stop, old.turn);
    const idleAnswer = await stop.rows.wait(
      (row) => row.id === idleId,
      stopAnswerMs,
      "idle stop answer"
    );
    await Bun.sleep(quietMs);
    const idleInterrupts = bridge.stream(from).filter(isInterrupt).length;
    const unchanged = session.transcript() === snapshot;
    record(
      bridge.trace,
      "nothing.idle",
      JSON.stringify({ idleInterrupts, unchanged, observedMs: quietMs })
    );
    assert(
      idleAnswer.ok && idleAnswer.outcome === "nothing" && idleAnswer.withdrawn === undefined,
      "idle stop did not answer nothing"
    );
    assert(
      unchanged && idleInterrupts === 0,
      "idle stop changed the transcript or wrote an interrupt"
    );

    const newTurnFrom = watch.rows.values.length;
    const newStepFrom = bridge.rows().length;
    const { id } = delivery(inbox, long);
    const fresh = await watch.rows.wait(
      (row) => row.running === true,
      startupMs,
      "new running turn",
      newTurnFrom
    );
    assert(fresh.turn && fresh.turn !== old.turn, "the bridge did not mint a new turn ID");
    assert(
      (await inbox.rows.wait((row) => row.id === id, modelMs, "new delivery echo")).ok,
      "the new delivery was not taken"
    );
    await toolStarted(bridge, newStepFrom);
    const staleId = press(stop, old.turn);
    const staleAnswer = await stop.rows.wait(
      (row) => row.id === staleId,
      stopAnswerMs,
      "stale stop answer"
    );
    const step = await bridge.step(long, newStepFrom);
    await bridge.idle(watch, newTurnFrom);
    const interrupts = step.stream.filter(isInterrupt).length;
    record(
      bridge.trace,
      "nothing.stale",
      JSON.stringify({
        endedTurn: old.turn,
        runningTurn: fresh.turn,
        terminalReason: step.result.frame.terminal_reason,
        interrupts,
      })
    );
    assert(
      staleAnswer.ok && staleAnswer.outcome === "nothing" && staleAnswer.withdrawn === undefined,
      "stale stop did not answer nothing"
    );
    assert(
      step.result.frame.terminal_reason === "completed" &&
        !step.result.frame.is_error &&
        existsSync(join(session.cwd, "slow-finished")),
      "stale stop changed the new turn"
    );
    assert(interrupts === 0, "stale stop wrote an interrupt");
  });
}

async function sign(arm: Arm) {
  const session = new Session(join(work, `sign-${arm}`));
  await withBridge(
    session,
    "sample",
    async (bridge) => {
      const inbox = await bridge.inbox("delivery");
      // reply writes a kind-less delivery including the new `message` field. The base must
      // ignore the field but still echo, answer and run that delivery exactly once.
      await reply(bridge, inbox, arm === "head" ? "HEADSIGNED" : "BASEACCEPTED");
      const init = bridge
        .stream()
        .find(
          (row) =>
            isInit(row) &&
            row.frame.mcp_servers?.some(
              (server) => server.name === "legion" && server.status === "connected"
            )
        );
      assert(
        init?.frame.claude_code_version === pin,
        "the pinned Claude Code did not connect to the probe MCP server"
      );
      const env = await Bun.file(bridge.signFile).json();
      assert(
        env.LEGION_CLAUDE_INBOX === bridge.path,
        "the MCP server did not inherit the bridge's inbox path"
      );
      assert(
        env.LEGION_CLAUDE_INBOX_STOP === (arm === "head" ? bridge.path : null),
        `${arm} advertised the wrong stop capability at the MCP server`
      );
    },
    arm
  );
}

function report(
  check: string,
  sample: string,
  verdict: "pass" | "fail" | "not measured",
  detail?: string
) {
  record(
    join(work, "verdicts.jsonl"),
    "verdict",
    JSON.stringify({ check, sample, verdict, detail })
  );
  console.log(`${check} ${sample}: ${verdict}${detail ? ` — ${detail}` : ""}`);
}

let failed = false;
const cases = [
  ["c-bridge-stop", "fresh startup", () => early("fresh")],
  ["c-bridge-stop", "resumed startup", () => early("resumed")],
  ["c-bridge-stop", "later turn", () => early("later")],
  ["c-bridge-stop", "mid-tool daemon prompt", () => stopDuringTool(false)],
  ["c-bridge-queue", "three deliveries", () => stopDuringTool(true)],
  ["c-bridge-nothing", "idle and stale ID", nothing],
  ["c-bridge-sign", "head MCP sign", () => sign("head")],
  ["c-bridge-sign", "base MCP sign and delivery", () => sign("base")],
] as const;
for (const [check, sample, run] of cases) {
  try {
    await run();
    report(check, sample, "pass");
  } catch (error) {
    failed = true;
    report(check, sample, "fail", error instanceof Error ? error.message : String(error));
  }
}
console.log(`claude-bridge-stop: ${failed ? "FAIL" : "PASS"}; evidence in ${work}`);
process.exit(failed ? 1 : 0);

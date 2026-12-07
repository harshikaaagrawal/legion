// Run by hand with a model key in ANTHROPIC_API_KEY (and ANTHROPIC_BASE_URL if using a gateway):
//   bun capture-interrupts.ts <scenario> <out-dir>
// Use an absolute output directory outside the checkout. This records raw stream-json, including
// local paths. Keep that output out of the repository; retain only the relevant protocol fields.
//
// Fixture                              Scenario in the measurement
// interrupt-tool.jsonl                 later_tool
// interrupt-at-init.jsonl              later_init
// interrupt-dropped-before-init.jsonl  later_early
// interrupt-again-at-init.jsonl         later_early_again_at_init
// interrupt-race-success.jsonl         late_race (outside Stop hook)
// interrupt-in-stop-hook.jsonl         late_race (inside Stop hook; repeat to catch the race)
// interrupt-self-started.jsonl          background_turn
// interrupt-idle.jsonl                 idle
// interrupt-command.jsonl              command_in_turn (requires the measurement's probe mod)
// resume-initialize.jsonl              resume_initialize
// interrupt-before-prompt-check.jsonl  resume_plain
//
// For a resume scenario, run seed_session first with MEASURE_CONFIG and the same working
// directory. Set MEASURE_RESUME to the session from the recording's meta line and keep
// MEASURE_CONFIG. For command_in_turn, run the measurement artifact's probe-server.ts and
// provide PROBE_PLUGIN_DIR, PROBE_SOCKET and PROBE_DIR. MEASURE_MCP_STUB may name a local
// mcp-stub.ts to include in the resume comparison. MEASURE_HOOKS=1 records hook times.
import { randomUUID } from "node:crypto";
import { appendFileSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { resolve } from "node:path";
import { sleep, spawn } from "bun";

const [name, output] = process.argv.slice(2);
if (!name || !output || !process.env.ANTHROPIC_API_KEY) {
  throw new Error(
    "usage: with ANTHROPIC_API_KEY set, bun capture-interrupts.ts <scenario> <out-dir>"
  );
}
if (
  name === "command_in_turn" &&
  (!process.env.PROBE_PLUGIN_DIR || !process.env.PROBE_SOCKET || !process.env.PROBE_DIR)
) {
  throw new Error("command_in_turn needs PROBE_PLUGIN_DIR, PROBE_SOCKET and PROBE_DIR");
}
const outDir = resolve(output);
mkdirSync(outDir, { recursive: true });
const logPath = `${outDir}/${name}.jsonl`;
writeFileSync(logPath, "");
const t0 = Date.now();
const rec = (dir: string, line: string) => {
  appendFileSync(logPath, JSON.stringify({ t: Date.now() - t0, dir, line }) + "\n");
};
const session = process.env.MEASURE_RESUME ?? randomUUID();
const configDir = resolve(process.env.MEASURE_CONFIG ?? `${outDir}/${name}-config`);
mkdirSync(configDir, { recursive: true });
if (process.env.MEASURE_HOOKS) {
  const hookLog = `${outDir}/${name}-hooks.log`;
  const quotedLog = `'${hookLog.replaceAll("'", "'\\''")}'`;
  const hook = (event: string) => [
    {
      hooks: [{ type: "command", command: `echo "$(date +%s%3N) ${event}" >> ${quotedLog}` }],
    },
  ];
  writeFileSync(
    `${configDir}/settings.json`,
    JSON.stringify({
      hooks: {
        Stop: hook("Stop"),
        StopFailure: hook("StopFailure"),
        UserPromptSubmit: hook("UserPromptSubmit"),
      },
    })
  );
}
const proc = spawn({
  cmd: [
    "bunx",
    "--package",
    "@anthropic-ai/claude-code@2.1.310",
    "claude",
    "-p",
    "--input-format",
    "stream-json",
    "--output-format",
    "stream-json",
    "--verbose",
    "--replay-user-messages",
    "--permission-mode",
    "bypassPermissions",
    "--strict-mcp-config",
    "--mcp-config",
    JSON.stringify({
      mcpServers: process.env.MEASURE_MCP_STUB
        ? { stub: { command: "bun", args: [resolve(process.env.MEASURE_MCP_STUB)] } }
        : {},
    }),
    "--model",
    process.env.MEASURE_MODEL ?? "claude-haiku-4-5",
    process.env.MEASURE_RESUME ? "--resume" : "--session-id",
    session,
    ...(process.env.MEASURE_HOOKS ? ["--settings", `${configDir}/settings.json`] : []),
    ...(process.env.PROBE_PLUGIN_DIR
      ? ["--plugin-dir", resolve(process.env.PROBE_PLUGIN_DIR)]
      : []),
  ],
  cwd: outDir,
  env: {
    PATH: process.env.PATH,
    HOME: process.env.HOME,
    ...(process.env.TMPDIR ? { TMPDIR: process.env.TMPDIR } : {}),
    ...(process.env.BUN_INSTALL_CACHE_DIR
      ? { BUN_INSTALL_CACHE_DIR: process.env.BUN_INSTALL_CACHE_DIR }
      : {}),
    ...(process.env.ANTHROPIC_BASE_URL
      ? { ANTHROPIC_BASE_URL: process.env.ANTHROPIC_BASE_URL }
      : {}),
    ANTHROPIC_API_KEY: process.env.ANTHROPIC_API_KEY,
    CLAUDE_CONFIG_DIR: configDir,
    CLAUDE_CODE_DISABLE_CRON: "1",
    ...(process.env.PROBE_SOCKET ? { PROBE_SOCKET: process.env.PROBE_SOCKET } : {}),
  },
  stdin: "pipe",
  stdout: "pipe",
  stderr: "pipe",
});
rec("meta", JSON.stringify({ session, pid: proc.pid }));

type StreamLine = {
  type: unknown;
  subtype: unknown;
  contentTypes: unknown[];
  parentToolUse: unknown;
  result: unknown;
  requestId: unknown;
};
function field(value: unknown, key: string): unknown {
  return value && typeof value === "object"
    ? Object.getOwnPropertyDescriptor(value, key)?.value
    : undefined;
}
const lines: StreamLine[] = [];
const waiters: (() => void)[] = [];
let captureError: Error | undefined;
function captureFailed(stream: "stdout" | "stderr", cause: unknown): void {
  captureError ??= new Error(`Failed to capture Claude ${stream}`, { cause });
  for (const wake of waiters.splice(0)) wake();
}
const stdoutTask = (async () => {
  const dec = new TextDecoder();
  let buf = "";
  for await (const chunk of proc.stdout) {
    buf += dec.decode(chunk, { stream: true });
    for (;;) {
      const i = buf.indexOf("\n");
      if (i < 0) break;
      const l = buf.slice(0, i);
      buf = buf.slice(i + 1);
      if (!l.trim()) continue;
      rec("out", l);
      let v: unknown;
      try {
        v = JSON.parse(l);
      } catch {
        continue;
      }
      const content = field(field(v, "message"), "content");
      lines.push({
        type: field(v, "type"),
        subtype: field(v, "subtype"),
        contentTypes: Array.isArray(content)
          ? content.map((block: unknown) => field(block, "type"))
          : [],
        parentToolUse: field(v, "parent_tool_use_id"),
        result: field(v, "result"),
        requestId: field(field(v, "response"), "request_id"),
      });
      for (const w of waiters.splice(0)) w();
    }
  }
  rec("meta", "stdout ended");
})().catch((cause: unknown) => captureFailed("stdout", cause));
const stderrTask = (async () => {
  const dec = new TextDecoder();
  for await (const chunk of proc.stderr) rec("err", dec.decode(chunk));
})().catch((cause: unknown) => captureFailed("stderr", cause));

const write = (v: object) => {
  if (captureError) throw captureError;
  const l = JSON.stringify(v);
  rec("in", l);
  proc.stdin.write(l + "\n");
  proc.stdin.flush();
};
const user = (text: string) =>
  write({ type: "user", message: { role: "user", content: [{ type: "text", text }] } });
let reqN = 0;
const interrupt = () => {
  const id = `int-${++reqN}`;
  write({ type: "control_request", request_id: id, request: { subtype: "interrupt" } });
  return id;
};
let cursor = 0;
// Wait for the next stdout line after the cursor matching pred, within ms.
const waitFor = async (pred: (v: StreamLine) => boolean, ms: number, label: string) => {
  const deadline = Date.now() + ms;
  for (;;) {
    if (captureError) throw captureError;
    for (; cursor < lines.length; cursor++) {
      if (pred(lines[cursor])) {
        cursor++;
        return lines[cursor - 1];
      }
    }
    const left = deadline - Date.now();
    if (left <= 0) {
      rec("meta", `timeout waiting for ${label}`);
      return undefined;
    }
    const { promise, resolve: wake } = Promise.withResolvers<void>();
    waiters.push(wake);
    const timer = setTimeout(wake, left);
    await promise;
    clearTimeout(timer);
    const index = waiters.indexOf(wake);
    if (index >= 0) waiters.splice(index, 1);
  }
};
const isInit = (v: StreamLine) => v.type === "system" && v.subtype === "init";
const isResult = (v: StreamLine) => v.type === "result";
const isToolUse = (v: StreamLine) => v.type === "assistant" && v.contentTypes.includes("tool_use");
writeFileSync(
  `${outDir}/slow.sh`,
  "#!/bin/sh\nfor i in $(seq 1 30); do sleep 1; done\necho slept\n"
);
const LONG =
  "Use the Bash tool to run exactly `sh ./slow.sh` in the foreground (do not run it in the background; it takes 30 seconds). After it finishes, reply with the single word DONE.";
const SHORT = "Reply with the single word HI.";
const SHORT2 = "Reply with the single word AGAIN.";

const scenarios: Record<string, () => Promise<void>> = {
  first_tool: async () => {
    user(LONG);
    await waitFor(isToolUse, 60_000, "tool_use");
    await sleep(2000);
    interrupt();
    await waitFor(isResult, 40_000, "result");
    await sleep(3000);
    user(SHORT);
    await waitFor(isResult, 60_000, "result2");
  },
  first_early: async () => {
    user(LONG);
    interrupt();
    await waitFor(isResult, 45_000, "result");
    await sleep(3000);
    user(SHORT);
    await waitFor(isResult, 60_000, "result2");
  },
  later_early: async () => {
    user(SHORT);
    await waitFor(isResult, 60_000, "result1");
    await sleep(1000);
    user(LONG);
    interrupt();
    await waitFor(isResult, 60_000, "result");
    await sleep(3000);
    user(SHORT2);
    await waitFor(isResult, 60_000, "result3");
  },
  later_init: async () => {
    user(SHORT);
    await waitFor(isResult, 60_000, "result1");
    await sleep(1000);
    user(LONG);
    await waitFor(isInit, 30_000, "init");
    interrupt();
    await waitFor(isResult, 60_000, "result");
    await sleep(3000);
    user(SHORT2);
    await waitFor(isResult, 60_000, "result3");
  },
  later_early_again_at_init: async () => {
    user(SHORT);
    await waitFor(isResult, 60_000, "result1");
    await sleep(1000);
    user(LONG);
    interrupt();
    const init = await waitFor(isInit, 30_000, "init");
    if (init) interrupt();
    await waitFor(isResult, 60_000, "result");
    await sleep(3000);
    user(SHORT2);
    await waitFor(isResult, 60_000, "result3");
  },
  later_tool: async () => {
    user(SHORT);
    await waitFor(isResult, 60_000, "result1");
    await sleep(1000);
    user(LONG);
    await waitFor(isToolUse, 60_000, "tool_use");
    await sleep(2000);
    interrupt();
    await waitFor(isResult, 40_000, "result");
    await sleep(3000);
    user(SHORT2);
    await waitFor(isResult, 60_000, "result3");
  },
  idle: async () => {
    interrupt();
    await sleep(4000);
    user(SHORT);
    await waitFor(isResult, 60_000, "result1");
    await sleep(2000);
    interrupt();
    await sleep(4000);
    user(SHORT2);
    await waitFor(isResult, 60_000, "result2");
  },
  queued_then_interrupt: async () => {
    user(LONG);
    await waitFor(isToolUse, 60_000, "tool_use");
    await sleep(1000);
    user(SHORT2);
    await sleep(1000);
    interrupt();
    await waitFor(isResult, 40_000, "result");
    await sleep(15000);
  },
  late_race: async () => {
    user(SHORT);
    await waitFor((v) => v.type === "assistant" && v.contentTypes.includes("text"), 60_000, "text");
    interrupt();
    await waitFor(isResult, 30_000, "result");
    await sleep(3000);
    user(SHORT2);
    await waitFor(isResult, 60_000, "result2");
  },
  background_turn: async () => {
    user(
      "Use the Bash tool with run_in_background set to true to run exactly `sh ./slow.sh`. Do not wait for it. Reply with the single word STARTED. When it finishes later, use the Bash tool to run `sh ./slow.sh` again in the foreground, then reply FINISHED."
    );
    await waitFor(isResult, 60_000, "result1");
    await waitFor(isInit, 60_000, "self-started init");
    await sleep(1500);
    interrupt();
    await waitFor(isResult, 40_000, "result");
    await sleep(3000);
    user(SHORT2);
    await waitFor(isResult, 60_000, "result3");
  },
  subagent: async () => {
    user(
      "Use the Task tool to start one general-purpose subagent whose prompt is: 'Use the Bash tool to run exactly `sh ./slow.sh` in the foreground and report its output.' Wait for it, then reply DONE."
    );
    await waitFor(
      (v) => v.type === "assistant" && typeof v.parentToolUse === "string",
      90_000,
      "subagent line"
    );
    await sleep(3000);
    interrupt();
    await waitFor(isResult, 40_000, "result");
    await sleep(3000);
    user(SHORT2);
    await waitFor(isResult, 60_000, "result3");
  },
  background_during_turn: async () => {
    user(
      "First use the Bash tool with run_in_background set to true to run exactly `sh ./slow.sh`. Then, without waiting for it, use the Bash tool to run `sh ./slow.sh` again in the foreground (not in the background). Then reply DONE."
    );
    await waitFor(
      (v) => v.type === "system" && v.subtype === "task_started",
      60_000,
      "background task"
    );
    await waitFor(isToolUse, 60_000, "foreground tool_use");
    await sleep(2500);
    interrupt();
    await waitFor(isResult, 40_000, "result");
    await sleep(35000);
  },
  command_in_turn: async () => {
    user(SHORT);
    await waitFor(isResult, 60_000, "result1");
    user(LONG);
    await waitFor(isToolUse, 60_000, "tool_use");
    writeFileSync(
      `${process.env.PROBE_DIR}/cmds/${Date.now()}`,
      JSON.stringify({ command: "compact" })
    );
    rec("meta", "asked the mod to run /compact");
    await waitFor((v) => v.type === "command_lifecycle", 30_000, "command started");
    await sleep(1500);
    interrupt();
    await waitFor(isResult, 40_000, "result after the interrupt");
    await sleep(30000);
    user(SHORT2);
    await waitFor((v) => v.type === "result" && v.result === "AGAIN", 60_000, "result of AGAIN");
  },
  seed_session: async () => {
    user(SHORT);
    await waitFor(isResult, 60_000, "result1");
    rec("meta", JSON.stringify({ transcriptLines: transcriptLines() }));
  },
  resume_plain: async () => {
    rec("meta", JSON.stringify({ transcriptLinesAtStart: transcriptLines() }));
    user(LONG);
    interrupt();
    const init = await waitFor(isInit, 30_000, "init");
    if (init) interrupt();
    await waitFor(isResult, 60_000, "result");
    await sleep(2000);
    user(SHORT2);
    await waitFor(isResult, 60_000, "result2");
    rec("meta", JSON.stringify({ transcriptLinesAtEnd: transcriptLines() }));
  },
  resume_initialize: async () => {
    const before = transcriptLines();
    rec("meta", JSON.stringify({ transcriptLinesAtStart: before }));
    write({ type: "control_request", request_id: "init-1", request: { subtype: "initialize" } });
    await waitFor(
      (v) => v.type === "control_response" && v.requestId === "init-1",
      30_000,
      "initialize answer"
    );
    await sleep(1500);
    rec("meta", JSON.stringify({ transcriptLinesAfterInitialize: transcriptLines() }));
    user(LONG);
    interrupt();
    const init = await waitFor(isInit, 30_000, "init");
    if (init) interrupt();
    await waitFor(isResult, 60_000, "result");
    await sleep(2000);
    user(SHORT2);
    await waitFor(isResult, 60_000, "result2");
    rec("meta", JSON.stringify({ transcriptLinesAtEnd: transcriptLines() }));
  },
};
function transcriptLines(): number {
  const found = Bun.spawnSync(["find", `${configDir}/projects`, "-name", `${session}.jsonl`])
    .stdout.toString()
    .trim()
    .split("\n")[0];
  if (!found) return -1;
  return readFileSync(found, "utf8")
    .split("\n")
    .filter((l) => l.trim() !== "").length;
}

const run = scenarios[name];
if (!run) {
  console.error("no scenario " + name);
  proc.kill();
  process.exit(2);
}
try {
  await run();
} finally {
  await sleep(2000);
  rec("meta", JSON.stringify({ pidAtEnd: proc.pid, exited: proc.exitCode }));
  proc.stdin.end();
  const code = await Promise.race([proc.exited, sleep(8000).then(() => "still running")]);
  if (code === "still running") proc.kill();
  rec("meta", `exit ${code}`);
  await Promise.all([stdoutTask, stderrTask]);
}
if (captureError) throw captureError;

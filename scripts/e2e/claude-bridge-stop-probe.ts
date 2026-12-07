import { spawn } from "node:child_process";
import { appendFileSync, readFileSync, readlinkSync, writeFileSync } from "node:fs";
import type { Readable } from "node:stream";

export function record(path: string, channel: string, line: string, pid?: number) {
  // A single O_APPEND write puts this row in the same timeline as the driver's socket/RPC rows.
  appendFileSync(path, `${JSON.stringify({ ms: Date.now(), channel, pid, line })}\n`);
}

export function readLines(stream: Readable, onLine: (text: string, newline: string) => void) {
  let pending = "";
  stream.setEncoding("utf8");
  stream.on("data", (chunk: string) => {
    pending += chunk;
    for (let end = pending.indexOf("\n"); end !== -1; end = pending.indexOf("\n")) {
      const line = pending.slice(0, end);
      pending = pending.slice(end + 1);
      onLine(line, "\n");
    }
  });
  stream.on("end", () => {
    if (pending !== "") onLine(pending, "");
  });
}

export function claudeExecutable(pid: number): string | undefined {
  try {
    const path = readlinkSync(`/proc/${pid}/exe`);
    if (/\/claude(?:\.exe)?$/.test(path)) return path;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
  }
}

async function tap() {
  const [trace, keyFile, bunx, pin, ...args] = process.argv.slice(3);
  const key = readFileSync(keyFile, "utf8").trim();
  if (!key) throw new Error("the model key file is empty");
  record(trace, "tap", JSON.stringify({ inbox: process.env.LEGION_CLAUDE_INBOX }));
  const child = spawn(bunx, ["--package", `@anthropic-ai/claude-code@${pin}`, "claude", ...args], {
    env: { ...process.env, ANTHROPIC_API_KEY: key },
    stdio: ["pipe", "pipe", "pipe"],
  });
  record(trace, "tap", JSON.stringify({ launcherPid: child.pid }));
  let pid: number | undefined;
  const redact = (line: string) => line.replaceAll(key, "[model key removed]");
  // bunx can fork rather than exec. The real native process identifies itself in initialize's
  // reply and in the per-process messaging socket named in each step's init. Keep its identity
  // with the following rows; any earlier rows belong to this same launch, not to bunx's PID.
  readLines(child.stdout, (line, newline) => {
    try {
      const row = JSON.parse(line);
      const socketPid = Number(/\/(\d+)\.sock$/.exec(row.messaging_socket_path ?? "")?.[1]);
      const reported =
        row.type === "system" && row.subtype === "init"
          ? socketPid
          : row.type === "control_response" && row.response?.request_id === "legion-initialize"
            ? row.response?.response?.pid
            : undefined;
      if (typeof reported === "number" && Number.isSafeInteger(reported) && reported > 0)
        pid = reported;
    } catch (error) {
      if (!(error instanceof SyntaxError)) throw error;
      // The bridge receives non-JSON output verbatim too.
    }
    const captured = redact(line);
    record(trace, "claude.out", captured, pid);
    if (!process.stdout.write(captured + newline)) child.stdout.pause();
  });
  process.stdout.on("drain", () => child.stdout.resume());
  readLines(child.stderr, (line, newline) => process.stderr.write(redact(line) + newline));
  readLines(process.stdin, (line, newline) => {
    record(trace, "claude.in", redact(line), pid);
    if (!child.stdin.write(line + newline)) process.stdin.pause();
  });
  child.stdin.on("drain", () => process.stdin.resume());
  child.stdin.on("error", (error: NodeJS.ErrnoException) => {
    if (error.code !== "EPIPE") throw error;
  });
  process.stdin.on("end", () => child.stdin.end());
  for (const signal of ["SIGINT", "SIGTERM", "SIGHUP"] as const) {
    process.on(signal, () => {
      // The native child shares the process group, but the bridge can signal this tap alone.
      if (pid !== undefined && pid !== child.pid && claudeExecutable(pid))
        process.kill(pid, signal);
      child.kill(signal);
    });
  }
  const { promise, resolve, reject } = Promise.withResolvers<void>();
  child.once("error", reject);
  child.once("close", (code) => {
    record(trace, "tap", JSON.stringify({ exit: code }), pid);
    process.exitCode = code ?? 1;
    process.stdin.destroy();
    resolve();
  });
  await promise;
}

function mcp() {
  const file = process.argv[3];
  readLines(process.stdin, (line) => {
    const { id, method, params } = JSON.parse(line);
    if (id === undefined) return;
    if (method === "initialize") {
      const sign = {
        LEGION_CLAUDE_INBOX: process.env.LEGION_CLAUDE_INBOX ?? null,
        LEGION_CLAUDE_INBOX_STOP: process.env.LEGION_CLAUDE_INBOX_STOP ?? null,
        parentPid: process.ppid,
      };
      writeFileSync(file, `${JSON.stringify(sign)}\n`);
      process.stdout.write(
        `${JSON.stringify({
          jsonrpc: "2.0",
          id,
          result: {
            protocolVersion: params.protocolVersion,
            capabilities: { tools: {} },
            serverInfo: { name: "bridge-proof", version: "1.0.0" },
          },
        })}\n`
      );
    } else {
      process.stdout.write(
        `${JSON.stringify({
          jsonrpc: "2.0",
          id,
          ...(method === "tools/list"
            ? { result: { tools: [] } }
            : { error: { code: -32601, message: "Method not found" } }),
        })}\n`
      );
    }
  });
}

if (import.meta.main) {
  if (process.argv[2] === "tap") await tap();
  else if (process.argv[2] === "mcp") mcp();
  else throw new Error("expected tap or mcp");
}

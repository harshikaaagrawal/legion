// Real Claude lifecycle, evidence taps and the delayed-Stop response barrier.
import { type ChildProcessWithoutNullStreams, spawn, spawnSync } from "node:child_process";
import {
  appendFileSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  readlinkSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import http, { type Server } from "node:http";
import https from "node:https";
import { join } from "node:path";
import { brotliDecompressSync, gunzipSync, inflateSync } from "node:zlib";
import { type ModEvent, modSocketPath } from "../../../packages/claude-envoy/hooks/mod-protocol";
import { claudeExecutable, readLines, record } from "../claude-bridge-stop-probe";
import { expect, fail, type Rig, until } from "./session-settings-common";
import type { Services } from "./session-settings-services";

export interface ClaudeInputs {
  tmpRoot: string;
  pin: string;
  bunx: string;
  tmux: string;
  model: string;
  gateway: string;
  keyFile: string;
  headBridge: string;
  baseBridge: string;
  plugin: string;
  basePlugin: string;
  releasedPlugin: string;
  noteControlPlugin: string;
}

export type ClaudeKind = "bridge" | "tmux" | "plain";
export interface ModelRequest {
  at: number;
  path: string;
  body: { messages?: unknown[]; [key: string]: unknown };
}
interface NativeRow {
  uuid?: string;
  sessionId?: string;
  type?: string;
  message?: { role?: string; content?: unknown };
}
interface SeenEvent {
  at: number;
  event: ModEvent;
}
type ClaudeRig = Pick<
  Rig,
  | "evidence"
  | "envoyUrl"
  | "natsUrl"
  | "dispatchUrl"
  | "envoyTokenFile"
  | "dispatchTokenFile"
  | "pidFile"
>;

export function contentText(value: unknown): string {
  if (typeof value === "string") return value;
  if (!Array.isArray(value)) return "";
  return value.map((block) => (block?.type === "text" ? block.text : "")).join("\n");
}

function textBlocks(value: unknown): string[] {
  if (typeof value === "string") return [value];
  if (!Array.isArray(value)) return [];
  return value.flatMap((block) =>
    block?.type === "text" && typeof block.text === "string" ? [block.text] : []
  );
}

/** Exact text blocks from the last user message, without joining or unwrapping them. */
export function modelRequestUserTexts(request: ModelRequest): string[] {
  const messages = request.body.messages;
  for (let index = (messages?.length ?? 0) - 1; index >= 0; index -= 1) {
    const message = messages?.[index];
    if (
      typeof message === "object" &&
      message !== null &&
      "role" in message &&
      message.role === "user"
    ) {
      return "content" in message ? textBlocks(message.content) : [];
    }
  }
  return [];
}

function startTime(pid: number): string {
  const stat = readFileSync(`/proc/${pid}/stat`, "utf8");
  return stat.slice(stat.lastIndexOf(")") + 2).split(" ")[19] ?? fail(`No start time for ${pid}`);
}

function processIdentity(pid: number) {
  const stat = readFileSync(`/proc/${pid}/stat`, "utf8");
  const fields = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
  return {
    pid,
    exe: readlinkSync(`/proc/${pid}/exe`),
    argv0: readFileSync(`/proc/${pid}/cmdline`, "utf8").split("\0", 1)[0],
    ppid: Number(fields[1]),
    pgrp: Number(fields[2]),
    sid: Number(fields[3]),
    tty: Number(fields[4]),
    tpgid: Number(fields[5]),
    started: fields[19],
  };
}

/** The file's text, or undefined where it is gone: the process or thread it belongs to ended. */
function readPresent(path: string): string | undefined {
  try {
    return readFileSync(path, "utf8");
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
  }
}

/** Each process's children, read from every process's parent in its /proc/<n>/stat. */
function childrenByParent(): Map<number, number[]> {
  const children = new Map<number, number[]>();
  for (const name of readdirSync("/proc")) {
    if (!/^\d+$/u.test(name)) continue;
    const stat = readPresent(`/proc/${name}/stat`);
    if (stat === undefined) continue;
    const parent = Number(stat.slice(stat.lastIndexOf(")") + 2).split(" ")[1]);
    const siblings = children.get(parent);
    if (siblings) siblings.push(Number(name));
    else children.set(parent, [Number(name)]);
  }
  return children;
}

/**
 * The children of `pid`, from each of its threads' /proc/<pid>/task/<tid>/children, since a
 * process forks from whichever thread runs the call. That file is absent on some sandbox kernels
 * and on a kernel built without CONFIG_PROC_CHILDREN: there alone every process's parent is read
 * (`everyParent`).
 */
function childrenOf(pid: number, everyParent: () => Map<number, number[]>): number[] {
  if (!existsSync(`/proc/${pid}`)) return [];
  if (!existsSync(`/proc/${pid}/task/${pid}/children`)) return everyParent().get(pid) ?? [];
  let threads: string[];
  try {
    threads = readdirSync(`/proc/${pid}/task`);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    return [];
  }
  const children = new Set<number>();
  for (const thread of threads) {
    for (const word of (readPresent(`/proc/${pid}/task/${thread}/children`) ?? "").split(/\s+/u)) {
      if (word === "") continue;
      // A gVisor children file names a child's threads beside the child, so only an id whose
      // Tgid is its own, a process rather than another thread of one, is kept.
      const tgid = /^Tgid:\s*(\d+)$/mu.exec(readPresent(`/proc/${word}/status`) ?? "")?.[1];
      if (tgid === word) children.add(Number(word));
    }
  }
  return [...children];
}

function nativeBelow(pid: number): number | undefined {
  let parents: Map<number, number[]> | undefined;
  const everyParent = () => (parents ??= childrenByParent());
  const pending = [pid];
  for (const candidate of pending) {
    if (claudeExecutable(candidate)) return candidate;
    pending.push(...childrenOf(candidate, everyParent));
  }
}

async function listening(server: Server, address: string | number): Promise<void> {
  const { promise, resolve, reject } = Promise.withResolvers<void>();
  server.once("error", reject);
  if (typeof address === "string") server.listen(address, resolve);
  else server.listen(address, "127.0.0.1", resolve);
  await promise;
}

function shellQuote(value: string): string {
  return `'${value.replaceAll("'", "'\\''")}'`;
}

export class ClaudeHost {
  readonly id = crypto.randomUUID();
  readonly root: string;
  readonly cwd: string;
  readonly config: string;
  readonly evidence: string;
  readonly events: SeenEvent[] = [];
  readonly requests: ModelRequest[] = [];
  readonly trace: string;
  readonly #servers: Server[] = [];
  #process?: ChildProcessWithoutNullStreams;
  #pid?: number;
  #started?: string;
  #closed = false;
  #tmuxStarted = false;
  #transcriptPath?: string;
  #transcriptBytes = -1;
  #rows: NativeRow[] = [];
  #answerGate?: {
    literal: string;
    receive(answer: http.IncomingMessage, response: http.ServerResponse): void;
    release(): void;
  };

  constructor(
    readonly rig: ClaudeRig,
    readonly inputs: ClaudeInputs,
    readonly kind: ClaudeKind,
    readonly label: string
  ) {
    // A long evidence path cannot be used for the mod's 100-byte socket path.
    this.root = mkdtempSync(join(inputs.tmpRoot, "c."));
    this.cwd = join(this.root, "cwd");
    this.config = join(this.root, "config");
    this.evidence = join(rig.evidence, "sessions", label);
    this.trace = join(this.evidence, "bridge.jsonl");
    for (const dir of ["cwd", "config", "home", "front", "back", "tmp"]) {
      mkdirSync(join(this.root, dir), { mode: 0o700 });
    }
    mkdirSync(this.evidence, { recursive: true, mode: 0o700 });
    writeFileSync(join(this.evidence, "run-root.txt"), `${this.root}\n`);
  }

  get pid(): number {
    return this.#pid ?? fail(`${this.label} has no native PID`);
  }

  transcriptPath(): string | undefined {
    if (this.#transcriptPath && existsSync(this.#transcriptPath)) return this.#transcriptPath;
    this.#transcriptPath = undefined;
    this.#transcriptBytes = -1;
    const projects = join(this.config, "projects");
    if (!existsSync(projects)) return undefined;
    for (const project of readdirSync(projects)) {
      const file = join(projects, project, `${this.id}.jsonl`);
      if (existsSync(file)) {
        this.#transcriptPath = file;
        return file;
      }
    }
  }

  rows(): NativeRow[] {
    const file = this.transcriptPath();
    if (!file) return [];
    const bytes = statSync(file).size;
    if (bytes !== this.#transcriptBytes) {
      // Do not parse an incomplete final write while Claude appends its JSONL.
      this.#rows = readFileSync(file, "utf8")
        .split("\n")
        .slice(0, -1)
        .filter(Boolean)
        .map((line) => JSON.parse(line) as NativeRow);
      this.#transcriptBytes = bytes;
    }
    return this.#rows;
  }

  firstConversationRequestIndex(from: number): number {
    const nativeUserTexts = new Set(
      this.rows()
        .filter((row) => row.type === "user" && row.sessionId === this.id)
        .flatMap((row) => textBlocks(row.message?.content))
    );
    return this.requests.findIndex(
      (request, index) =>
        index >= from && modelRequestUserTexts(request).some((text) => nativeUserTexts.has(text))
    );
  }

  identity(): object {
    const exe = claudeExecutable(this.pid);
    expect(
      Boolean(exe) && startTime(this.pid) === this.#started,
      "The native Claude process changed"
    );
    expect(
      this.rows().some((row) => row.sessionId === this.id),
      "The native session ID is missing"
    );
    const identity = { pid: this.pid, exe, started: this.#started, session: this.id };
    record(this.trace, "identity", JSON.stringify(identity));
    return identity;
  }

  tmux(...args: string[]): string {
    const result = spawnSync(this.inputs.tmux, ["-u", "-S", join(this.root, "tmux"), ...args], {
      encoding: "utf8",
      env: {
        // tmux replaces the pane's PATH with its client's, after new-session -e.
        PATH: `${join(this.root, "bin")}:${process.env.PATH ?? "/usr/bin:/bin"}`,
        HOME: join(this.root, "home"),
        TMPDIR: this.root,
        LEGION_E2E_RUN: process.env.LEGION_E2E_RUN,
      },
    });
    expect(result.status === 0, `tmux ${args[0]} failed: ${result.stderr}`);
    return result.stdout.trim();
  }

  /** Hold one real final answer, after the gateway finishes, until the browser Stop is held. */
  holdAnswer(literal: string, token: string): { wait(): Promise<void>; release(): void } {
    expect(this.#answerGate === undefined, "A completed-answer barrier is already armed");
    let held = false;
    let failure: Error | undefined;
    let flush: (() => void) | undefined;
    const gate = {
      literal,
      release: (): void => {
        if (this.#answerGate === gate) this.#answerGate = undefined;
        const send = flush;
        flush = undefined;
        send?.();
      },
      receive: (answer: http.IncomingMessage, response: http.ServerResponse): void => {
        const chunks: Buffer[] = [];
        const refuse = (message: string): void => {
          failure ??= new Error(message);
          gate.release();
        };
        answer.on("data", (chunk: Buffer) => chunks.push(chunk));
        answer.once("error", () => {
          refuse("The gated model response failed");
          response.destroy();
        });
        answer.once("aborted", () => {
          refuse("The gated model response was aborted");
          response.destroy();
        });
        response.once("close", () => {
          if (!response.writableEnded) refuse("Claude closed the gated model response");
        });
        answer.once("end", () => {
          const bytes = Buffer.concat(chunks);
          if (this.#answerGate !== gate) {
            if (!response.destroyed) response.end(bytes);
            return;
          }
          try {
            // Decode only the inspection copy. The forwarded bytes and headers never change.
            let decoded: Buffer = bytes;
            const encoding = answer.headers["content-encoding"];
            if (encoding === "gzip") decoded = gunzipSync(bytes);
            else if (encoding === "deflate") decoded = inflateSync(bytes);
            else if (encoding === "br") decoded = brotliDecompressSync(bytes);
            else if (encoding && encoding !== "identity") {
              throw new Error("The gated model response uses an unsupported content encoding");
            }
            const source = decoded.toString("utf8");
            const data = answer.headers["content-type"]?.includes("text/event-stream")
              ? source
                  .split(/\r?\n\r?\n/u)
                  .map((frame) =>
                    frame
                      .split(/\r?\n/u)
                      .filter((line) => line.startsWith("data:"))
                      .map((line) => line.slice(5).trimStart())
                      .join("\n")
                  )
                  .filter((line) => line && line !== "[DONE]")
              : [source];
            let text = "";
            let reason: string | undefined;
            let complete = false;
            for (const line of data) {
              const event = JSON.parse(line) as {
                type?: string;
                content?: unknown;
                stop_reason?: string;
                content_block?: { type?: string; text?: string };
                delta?: { type?: string; text?: string; stop_reason?: string };
              };
              if (event.type === "message") {
                text += contentText(event.content);
                reason = event.stop_reason;
                complete = true;
              } else if (
                event.type === "content_block_start" &&
                event.content_block?.type === "text"
              ) {
                text += event.content_block.text ?? "";
              } else if (
                event.type === "content_block_delta" &&
                event.delta?.type === "text_delta"
              ) {
                text += event.delta.text ?? "";
              } else if (event.type === "message_delta") reason = event.delta?.stop_reason;
              else if (event.type === "message_stop") complete = true;
            }
            if (
              answer.statusCode === 200 &&
              complete &&
              reason === "end_turn" &&
              text.includes(token)
            ) {
              expect(!held, "The completed-answer barrier received a second final answer");
              flush = () => {
                if (!response.destroyed) response.end(bytes);
              };
              held = true;
              record(
                this.trace,
                "model-answer-held",
                JSON.stringify({ token, bytes: bytes.length })
              );
              return;
            }
          } catch (error) {
            refuse(error instanceof Error ? error.message : String(error));
          }
          // Tool calls and other nonfinal responses still reach the real native operation.
          if (!response.destroyed) response.end(bytes);
        });
      },
    };
    this.#answerGate = gate;
    return {
      wait: async () => {
        await until("the real gateway's completed answer at the barrier", 120_000, () => {
          if (failure) throw failure;
          return held ? true : undefined;
        });
      },
      release: gate.release,
    };
  }

  async #modelProxy(): Promise<string> {
    const upstream = new URL(this.inputs.gateway);
    expect(
      ["http:", "https:"].includes(upstream.protocol) && !upstream.username && !upstream.password,
      "The Claude gateway must be an HTTP URL without credentials"
    );
    const server = http.createServer((request, response) => {
      const chunks: Buffer[] = [];
      request.on("data", (chunk: Buffer) => chunks.push(chunk));
      request.on("end", () => {
        const body = Buffer.concat(chunks);
        const key = readFileSync(this.inputs.keyFile, "utf8").trim();
        if (!key) {
          response.writeHead(502).end("The model key file is empty");
          return;
        }
        const gate = this.#answerGate;
        let gated = false;
        // Only bodies are evidence. No request or response header values are recorded.
        if (request.method === "POST" && request.url?.split("?")[0]?.endsWith("/messages")) {
          const seen: ModelRequest = {
            at: Date.now(),
            path: request.url,
            body: JSON.parse(body.toString("utf8").replaceAll(key, "[model key removed]")),
          };
          this.requests.push(seen);
          appendFileSync(join(this.evidence, "model-requests.jsonl"), `${JSON.stringify(seen)}\n`);
          gated = gate !== undefined && modelRequestUserTexts(seen).includes(gate.literal);
        }
        const headers: http.OutgoingHttpHeaders = { ...request.headers, host: upstream.host };
        if (headers["x-api-key"]) headers["x-api-key"] = key;
        if (headers.authorization) headers.authorization = `Bearer ${key}`;
        const forwarded = (upstream.protocol === "https:" ? https : http).request(
          {
            protocol: upstream.protocol,
            hostname: upstream.hostname,
            port: upstream.port,
            path: upstream.pathname.replace(/\/+$/u, "") + request.url,
            method: request.method,
            headers,
          },
          (answer) => {
            response.writeHead(answer.statusCode ?? 502, answer.headers);
            if (gated && gate && this.#answerGate === gate) gate.receive(answer, response);
            else answer.pipe(response);
          }
        );
        forwarded.on("error", () => {
          if (!response.headersSent) response.writeHead(502);
          response.end("The model gateway request failed");
        });
        response.on("close", () => forwarded.destroy());
        forwarded.end(body);
      });
    });
    this.#servers.push(server);
    await listening(server, 0);
    const address = server.address();
    if (address === null || typeof address === "string") fail("The model proxy has no TCP port");
    return `http://127.0.0.1:${address.port}`;
  }

  async #modProxy(): Promise<void> {
    const front = modSocketPath(this.id, { XDG_RUNTIME_DIR: join(this.root, "front") });
    const back = modSocketPath(this.id, { XDG_RUNTIME_DIR: join(this.root, "back") });
    if (!front || !back) fail("The short private runtime cannot hold the mod socket");
    mkdirSync(join(this.root, "front", "claude-envoy"), { mode: 0o700 });
    const server = http.createServer((request, response) => {
      const chunks: Buffer[] = [];
      request.on("data", (chunk: Buffer) => chunks.push(chunk));
      request.on("end", () => {
        const body = Buffer.concat(chunks);
        const at = Date.now();
        record(join(this.evidence, "mod.jsonl"), `request:${request.url}`, body.toString("utf8"));
        if (request.url === "/events") {
          const parsed = JSON.parse(body.toString("utf8")) as { events: ModEvent[] };
          for (const event of parsed.events) this.events.push({ at, event });
        }
        // This is a transparent tap, not a second ModLink.events consumer.
        const forwarded = http.request(
          { socketPath: back, path: request.url, method: request.method, headers: request.headers },
          (answer) => {
            const received: Buffer[] = [];
            answer.on("data", (chunk: Buffer) => received.push(chunk));
            answer.on("end", () => {
              record(
                join(this.evidence, "mod.jsonl"),
                `response:${request.url}`,
                Buffer.concat(received).toString("utf8")
              );
            });
            response.writeHead(answer.statusCode ?? 502, answer.headers);
            answer.pipe(response);
          }
        );
        forwarded.on("error", () => {
          if (!response.headersSent) response.writeHead(503);
          response.end("The real mod server is starting");
        });
        response.on("close", () => forwarded.destroy());
        forwarded.end(body);
      });
    });
    this.#servers.push(server);
    await listening(server, front);
  }

  async start(services: Services, plugin: string, bridge = this.inputs.headBridge): Promise<void> {
    await this.#modProxy();
    const modelUrl = await this.#modelProxy();
    const mcp = join(this.root, "mcp.json");
    writeFileSync(
      mcp,
      JSON.stringify({
        mcpServers: {
          legion: {
            command: process.execPath,
            args: [join(plugin, "dist", "envoy-channel.js")],
            env: {
              CLAUDE_PLUGIN_DATA: join(this.config, "envoy-plugin-data"),
              XDG_RUNTIME_DIR: join(this.root, "back"),
            },
          },
        },
      })
    );
    writeFileSync(
      join(this.config, "envoy.json"),
      JSON.stringify({
        envoy: { url: this.rig.envoyUrl, natsUrls: [this.rig.natsUrl] },
        dispatch: { enabled: true, serverUrl: this.rig.dispatchUrl },
      })
    );
    writeFileSync(
      join(this.config, "settings.json"),
      JSON.stringify({ skipDangerousModePermissionPrompt: true })
    );
    writeFileSync(
      join(this.root, "home", ".claude.json"),
      JSON.stringify({
        hasCompletedOnboarding: true,
        projects: { [this.cwd]: { hasTrustDialogAccepted: true } },
      })
    );
    writeFileSync(
      join(this.root, "prompt.txt"),
      "This is a local lifecycle proof. Follow the person's current request literally. Do not inspect credentials or configuration.\n"
    );
    writeFileSync(join(this.root, "proxy-key"), "not-a-secret\n");
    const argv = [
      "--permission-mode",
      "bypassPermissions",
      "--strict-mcp-config",
      "--mcp-config",
      mcp,
      "--plugin-dir",
      plugin,
      "--model",
      this.inputs.model,
      "--session-id",
      this.id,
      "--append-system-prompt-file",
      join(this.root, "prompt.txt"),
    ];
    if (this.kind === "bridge") argv.push("--plugin-dir", join(plugin, "legion"));
    const env: Record<string, string | undefined> = {
      PATH: `${join(this.root, "bin")}:${process.env.PATH ?? "/usr/bin:/bin"}`,
      HOME: join(this.root, "home"),
      TMPDIR: join(this.root, "tmp"),
      XDG_RUNTIME_DIR: join(this.root, "front"),
      XDG_CACHE_HOME: join(this.root, "cache"),
      BUN_INSTALL_CACHE_DIR: process.env.BUN_INSTALL_CACHE_DIR,
      CLAUDE_CONFIG_DIR: this.config,
      CLAUDE_PROJECT_DIR: this.cwd,
      CLAUDE_CODE_DISABLE_CRON: "1",
      ANTHROPIC_BASE_URL: modelUrl,
      ANTHROPIC_API_KEY: "not-a-secret",
      ENVOY_URL: this.rig.envoyUrl,
      ENVOY_TOKEN_FILE: this.rig.envoyTokenFile,
      ENVOY_NATS_URL: this.rig.natsUrl,
      ENVOY_HEARTBEAT_MS: "1000",
      DISPATCH_URL: this.rig.dispatchUrl,
      DISPATCH_TOKEN_FILE: this.rig.dispatchTokenFile,
      LEGION_E2E_RUN: process.env.LEGION_E2E_RUN,
      LEGION_ROLE: this.kind === "bridge" ? "implementer" : undefined,
      LEGION_ISSUE: this.kind === "bridge" ? "LIVE-STOP" : undefined,
    };
    mkdirSync(join(this.root, "bin"));
    // The plugin invokes `tmux` itself. Keep the exact 3.5a executable first on its PATH.
    writeFileSync(
      join(this.root, "bin", "tmux"),
      `#!/bin/sh\nexec ${shellQuote(this.inputs.tmux)} "$@"\n`,
      { mode: 0o700 }
    );
    if (this.kind === "tmux") {
      // A shell job, not a Bun pane leader, starts the pinned CLI.
      writeFileSync(
        join(this.root, "bin", "claude"),
        `#!/bin/sh\nexec ${shellQuote(this.inputs.bunx)} --package ${shellQuote(`@anthropic-ai/claude-code@${this.inputs.pin}`)} claude "$@"\n`,
        { mode: 0o700 }
      );
      this.tmux(
        "new-session",
        "-d",
        "-s",
        "proof",
        "-x",
        "220",
        "-y",
        "50",
        "-c",
        this.cwd,
        ...Object.entries(env).flatMap(([name, value]) =>
          value === undefined ? [] : ["-e", `${name}=${value}`]
        ),
        "/bin/bash",
        "--noprofile",
        "--norc",
        "-i"
      );
      this.#tmuxStarted = true;
      const serverPid = Number(this.tmux("display-message", "-p", "-t", "proof", "#{pid}"));
      appendFileSync(this.rig.pidFile, `${serverPid} ${startTime(serverPid)}\n`);
      this.tmux("set-option", "-t", "proof", "remain-on-exit", "on");
      this.tmux(
        "pipe-pane",
        "-o",
        "-t",
        "proof",
        `cat >> ${shellQuote(join(this.evidence, "terminal.log"))}`
      );
      // Only the initial command and startup dialogs receive harness terminal input.
      this.tmux(
        "send-keys",
        "-t",
        "proof",
        "-l",
        `claude ${["--setting-sources", "project,local", ...argv].map(shellQuote).join(" ")}`
      );
      this.tmux("send-keys", "-t", "proof", "Enter");
      await until("the real interactive Claude prompt", 120_000, () => {
        const pane = this.tmux("capture-pane", "-p", "-t", "proof");
        if (pane.includes("Yes, I trust this folder")) {
          this.tmux("send-keys", "-t", "proof", "Down", "Enter");
        } else if (pane.includes("New MCP server found")) {
          this.tmux("send-keys", "-t", "proof", "Enter");
        } else if (pane.includes("Do you want to use this API key?")) {
          this.tmux("send-keys", "-t", "proof", "Up", "Enter");
        } else if (pane.includes("Yes, I accept") && pane.includes("Bypass Permissions")) {
          this.tmux("send-keys", "-t", "proof", "Down", "Enter");
        } else if (pane.includes("Choose the text style")) {
          this.tmux("send-keys", "-t", "proof", "Enter");
        } else if (pane.includes("Security notes:") && pane.includes("Press Enter to continue")) {
          this.tmux("send-keys", "-t", "proof", "Enter");
        }
        return pane.includes("shift+tab to cycle") || pane.includes("? for shortcuts")
          ? true
          : undefined;
      });
    } else {
      const streamArgs = [
        "-p",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--verbose",
        "--replay-user-messages",
        "--thinking-display",
        "summarized",
        ...argv,
      ];
      const tap = [
        process.execPath,
        join(import.meta.dir, "..", "claude-bridge-stop-probe.ts"),
        "tap",
        this.trace,
        join(this.root, "proxy-key"),
        this.inputs.bunx,
        this.inputs.pin,
        ...streamArgs,
      ];
      const command = this.kind === "bridge" ? [bridge, "claude-bridge", "--", ...tap] : tap;
      this.#process = spawn(command[0], command.slice(1), {
        cwd: this.cwd,
        env,
        detached: true,
        stdio: ["pipe", "pipe", "pipe"],
      });
      if (this.#process.pid) {
        appendFileSync(this.rig.pidFile, `${this.#process.pid} ${startTime(this.#process.pid)}\n`);
      }
      readLines(this.#process.stdout, (line) => record(this.trace, "rpc.out", line));
      readLines(this.#process.stderr, (line) => record(this.trace, "stderr", line));
      this.#process.on("error", (error) => record(this.trace, "process.error", error.message));
      if (this.kind === "plain") {
        this.#process.stdin.write(
          `${JSON.stringify({
            type: "user",
            message: { role: "user", content: "Reply with READY and do not call tools." },
          })}\n`
        );
      }
    }
    await until(`${this.label}'s actual plugin registration`, 120_000, async () =>
      (await services.registered(this.id)) ? true : undefined
    );
    const ancestor =
      this.kind === "tmux"
        ? Number(this.tmux("display-message", "-p", "-t", "proof", "#{pane_pid}"))
        : this.#process?.pid;
    if (!ancestor) fail("The Claude launcher has no PID");
    this.#pid = await until("the pinned native Claude child", 30_000, () => nativeBelow(ancestor));
    this.#started = startTime(this.pid);
    appendFileSync(this.rig.pidFile, `${this.pid} ${this.#started}\n`);
    const native = processIdentity(this.pid);
    const parent = processIdentity(native.ppid);
    let tmux: object | undefined;
    if (this.kind === "tmux") {
      const fields = [
        "pid",
        "session_id",
        "window_id",
        "pane_id",
        "pane_pid",
        "pane_current_command",
        "pane_tty",
        "pane_dead",
        "pane_in_mode",
      ];
      const values = this.tmux(
        "display-message",
        "-p",
        "-t",
        "proof",
        fields.map((field) => `#{${field}}`).join("\t")
      ).split("\t");
      const pane = Object.fromEntries(fields.map((field, index) => [field, values[index]]));
      tmux = { ...pane, process: processIdentity(Number(pane.pane_pid)) };
    }
    record(
      this.trace,
      "launch",
      JSON.stringify({
        kind: this.kind,
        plugin,
        bridge,
        session: this.id,
        pid: this.pid,
        native,
        parent,
        group: native.pgrp === parent.pid ? parent : processIdentity(native.pgrp),
        tmux,
      })
    );
    if (plugin !== this.inputs.basePlugin && plugin !== this.inputs.releasedPlugin) {
      await until("the real mod hello", 60_000, () =>
        this.events.find(
          ({ event }) =>
            event.kind === "hello" &&
            event.sessionId === this.id &&
            event.claudeVersion === this.inputs.pin &&
            event.interactive === (this.kind === "tmux")
        )
      );
    }
  }

  slowPrompt(name: string): string {
    const script = join(this.cwd, `${name}.sh`);
    writeFileSync(
      script,
      `#!/bin/sh\nprintf started > ${shellQuote(`${script}.started`)}\nfor i in $(seq 1 35); do sleep 1; done\nprintf finished > ${shellQuote(`${script}.finished`)}\n`
    );
    return `Run Bash with command "sh ${shellQuote(script)}" in the foreground, timeout 60000, run_in_background false. Wait for it to finish. Then reply with ${name}.`;
  }

  async toolStarted(name: string): Promise<void> {
    await until("the actual foreground tool to start", 120_000, () =>
      existsSync(join(this.cwd, `${name}.sh.started`)) ? true : undefined
    );
  }

  async aborted(turn: string, from: number, since: number): Promise<number> {
    if (this.kind === "bridge") {
      return until("the native Claude aborted result behind the bridge", 5_000, () => {
        if (!existsSync(this.trace)) return undefined;
        for (const line of readFileSync(this.trace, "utf8").split("\n").filter(Boolean)) {
          const row = JSON.parse(line) as { ms: number; channel: string; line: string };
          if (row.ms < since || row.channel !== "claude.out") continue;
          const frame = JSON.parse(row.line) as {
            type?: string;
            terminal_reason?: string;
            session_id?: string;
          };
          if (
            frame.type === "result" &&
            frame.session_id === this.id &&
            ["aborted_streaming", "aborted_tools", "stop_hook_prevented"].includes(
              frame.terminal_reason ?? ""
            )
          ) {
            return row.ms;
          }
        }
      });
    }
    const seen = await until("the real mod's aborted turn end", 5_000, () =>
      this.events
        .slice(from)
        .find(
          ({ event }) =>
            event.kind === "turn-complete" &&
            event.turnId === turn &&
            event.stopReason === "aborted"
        )
    );
    return seen.at;
  }

  async attributed(id: string, literal: string): Promise<void> {
    const event = await until("the exact Dispatch-attributed native row", 60_000, () =>
      this.events
        .map(({ event }) => event)
        .find(
          (event): event is Extract<ModEvent, { kind: "append" }> =>
            event.kind === "append" &&
            event.dispatchMessageId === id &&
            contentText(event.message.content) === literal
        )
    );
    await until("the native UUID matching the attributed mod row", 30_000, () =>
      this.rows().find(
        (row) => row.uuid === event.uuid && contentText(row.message?.content) === literal
      )
    );
    record(this.trace, "attribution", JSON.stringify({ id, uuid: event.uuid, literal }));
  }

  async turnStarted(from: number): Promise<string> {
    const event = await until("the native Claude turn-start", 120_000, () =>
      this.events
        .slice(from)
        .map(({ event }) => event)
        .find(
          (event): event is Extract<ModEvent, { kind: "turn-start" }> => event.kind === "turn-start"
        )
    );
    return event.turnId;
  }

  turnComplete(
    turn: string,
    from: number
  ): Extract<ModEvent, { kind: "turn-complete" }> | undefined {
    return this.events
      .slice(from)
      .map(({ event }) => event)
      .find(
        (event): event is Extract<ModEvent, { kind: "turn-complete" }> =>
          event.kind === "turn-complete" && event.turnId === turn
      );
  }

  async turnCompleted(
    turn: string,
    from: number
  ): Promise<Extract<ModEvent, { kind: "turn-complete" }>> {
    return until("the native Claude turn to complete", 120_000, () =>
      this.turnComplete(turn, from)
    );
  }

  turnReply(
    completed: Extract<ModEvent, { kind: "turn-complete" }>,
    from: number
  ): string | undefined {
    const events = this.events.slice(from).map(({ event }) => event);
    const answer = events
      .slice(0, events.indexOf(completed))
      .reverse()
      .find(
        (event): event is Extract<ModEvent, { kind: "append" }> =>
          event.kind === "append" && event.door === "response" && event.message.type === "assistant"
      );
    return answer === undefined ? undefined : contentText(answer.message.content);
  }

  /**
   * The native answer to this exact Send that carries the token, in a turn that ends normally.
   * The token may be in any assistant row of that turn, since the model can write it before
   * its tool calls.
   */
  async answered(
    literal: string,
    token: string,
    rowsFrom: number,
    eventsFrom: number
  ): Promise<{
    reply: string;
    user: string;
    assistant: string;
    turn: string;
    completedAt: number;
  }> {
    return until("the completed native answer to this Send", 120_000, () => {
      const rows = this.rows().slice(rowsFrom);
      const userAt = rows.findIndex(
        (row) =>
          row.type === "user" &&
          row.sessionId === this.id &&
          contentText(row.message?.content) === literal
      );
      const user = rows[userAt];
      if (!user?.uuid) return undefined;
      const assistant = rows
        .slice(userAt + 1)
        .reverse()
        .find(
          (row) =>
            row.type === "assistant" &&
            row.sessionId === this.id &&
            contentText(row.message?.content).includes(token)
        );
      if (!assistant?.uuid) return undefined;
      const reply = contentText(assistant.message?.content);
      const events = this.events.slice(eventsFrom);
      const appendedAt = events.findIndex(
        ({ event }) => event.kind === "append" && event.uuid === assistant.uuid
      );
      if (appendedAt < 0) return undefined;
      const started = events
        .slice(0, appendedAt)
        .reverse()
        .find(({ event }) => event.kind === "turn-start")?.event;
      if (started?.kind !== "turn-start") return undefined;
      const completed = events
        .slice(appendedAt + 1)
        .find(
          ({ event }) =>
            event.kind === "turn-complete" &&
            event.turnId === started.turnId &&
            event.stopReason === "answer"
        );
      if (!completed) return undefined;
      return {
        reply,
        user: user.uuid,
        assistant: assistant.uuid,
        turn: started.turnId,
        completedAt: completed.at,
      };
    });
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    this.#answerGate?.release();
    try {
      if (this.#tmuxStarted) {
        try {
          writeFileSync(
            join(this.evidence, "pane.txt"),
            this.tmux("capture-pane", "-p", "-S", "-", "-t", "proof")
          );
        } finally {
          this.tmux("kill-server");
        }
      } else if (this.#process?.pid) {
        const child = this.#process;
        const { promise, resolve } = Promise.withResolvers<void>();
        const timer = setTimeout(() => {
          if (child.pid) {
            try {
              process.kill(-child.pid, "SIGKILL");
            } catch {
              // Already exited.
            }
          }
          resolve();
        }, 5_000);
        child.once("close", () => {
          clearTimeout(timer);
          resolve();
        });
        if (child.exitCode !== null || child.signalCode !== null) {
          clearTimeout(timer);
          resolve();
        } else {
          try {
            process.kill(-this.#process.pid, "SIGTERM");
          } catch (error) {
            if ((error as NodeJS.ErrnoException).code !== "ESRCH") throw error;
            clearTimeout(timer);
            resolve();
          }
        }
        await promise;
      }
    } finally {
      const transcript = this.transcriptPath();
      if (transcript) {
        writeFileSync(join(this.evidence, "transcript.jsonl"), readFileSync(transcript));
      }
      for (const server of this.#servers) {
        server.closeAllConnections();
        server.close();
      }
      rmSync(this.root, { recursive: true, force: true });
    }
  }
}

if (import.meta.main) {
  const [mode, file] = process.argv.slice(2);
  if (mode === "remove-note") {
    const source = readFileSync(file, "utf8");
    const before =
      'const answer = await engine.append({\n        message: { type: "user", content: [{ type: "text", text }] },\n      })';
    expect(source.split(before).length === 2, "The note-only mutation target changed");
    writeFileSync(file, source.replace(before, "const answer: { deny?: string } = {}"));
  } else fail("Expected remove-note mode");
}

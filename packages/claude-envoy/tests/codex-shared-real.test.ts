import { afterAll, beforeAll, describe, expect, test } from "bun:test"
import {
  appendFileSync,
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  statSync,
  writeFileSync,
} from "node:fs"
import { type Server as ControlBridge, createServer } from "node:http"
import { connect as connectSocket } from "node:net"
import { basename, dirname, join, resolve } from "node:path"
import { EnvelopeSchema, legacyAgentSubject } from "@legion/contracts"
import { createConsumerDelivery } from "@legion/envoy-client/consumer-delivery"
import { createDeliveryLedger } from "@legion/envoy-client/delivery-ledger"
import {
  type EnvoyStack,
  startEnvoyStack,
  useEnvoyStackDirectory,
} from "@legion/envoy-client/test/envoy-stack"
import { createEnvoyClient } from "@legion/envoy-client/transport"
import { temporaryDirectory } from "@legion/test-fixtures/temporary-directories"
import type { Server, Subprocess } from "bun"
import { connect, type NatsConnection, StringCodec } from "nats"
import {
  type DispatchStack,
  startDispatchStack,
  useDispatchStackDirectory,
} from "../../envoy-client/test/dispatch-stack"
import { codexServersDirectory, currentOwner } from "../src/codex/codex-owner"
import {
  codexSessionRecordFile,
  readCodexSessionRecord,
  sharedCodexRecordFile,
} from "../src/codex/codex-session-record"
import { NO_TRANSPILER_CACHE } from "./transpiler-cache"

const {
  LEGION_TEST_CODEX_SHARED_CASE: activeCase,
  LEGION_TEST_CODEX_SHARED_BINARY: codex,
  LEGION_TEST_CODEX_SHARED_OLD_BINARY: oldCodex,
  LEGION_TEST_CODEX_SHARED_SOURCE: source,
  LEGION_TEST_CODEX_SHARED_NO_TRUST: noTrust,
  DISPATCH_TEST_DATABASE_URL: database,
  PATH = "",
} = process.env
const packageRoot = source ?? resolve(import.meta.dir, "..")
const work = temporaryDirectory("codex-shared")
const envoyWork = useEnvoyStackDirectory()
const dispatchWork = useDispatchStackDirectory()
const enabled = activeCase !== undefined && codex !== undefined && database !== undefined
/** A Held run: each separate standby (`--codex-standby`) waits until the app server has exited. */
const held = activeCase?.endsWith("-held") === true
const bound = 10_000
const setupBound = 480_000
const peer = `codex-shared-peer-${process.pid}`

type Item = Record<string, unknown>
interface ModelRequest {
  readonly number: number
  readonly at: number
  readonly thread: string | null
  readonly turn: string | null
  readonly metadata: Readonly<Item>
  readonly input: readonly Item[]
  readonly whole: string
  readonly liveMcp?: readonly ServerStart[]
}
interface ModelPlan {
  readonly tool?: string
  readonly args?: Item
  readonly holdMs?: number
  readonly waitForRegistration?: boolean
}
interface ServerStart {
  readonly pid: number
  readonly parent: number
  readonly standby: boolean
  /** The executable of the process that started it, read when it started; null if unreadable. */
  readonly parentExe: string | null
}
interface SessionRow {
  readonly session_id: string
  readonly title: string
  readonly plugin?: string
}

const requests: ModelRequest[] = []
const titleRequests: ModelRequest[] = []
const caseThreads = new Set<string>()
const ephemeralThreads = new Set<string>()
const pendingModelRequests = new Set<Promise<Response>>()
let requestNumber = 0
let modelFailure: Error | undefined
const plans = new Map<string, ModelPlan>()
const received: { message: string; source: string | undefined }[] = []
const children = new Set<Subprocess>()
const homes: Home[] = []
const controls = new Map<Home, { server: ControlBridge; url: string }>()
const sockets = new Set<WebSocket>()
let model: Server<undefined> | undefined
let envoy: EnvoyStack | undefined
let dispatch: DispatchStack | undefined
let bus: NatsConnection | undefined
let client: ReturnType<typeof createEnvoyClient>
let market = ""
let sharedMcp = false
let legacyCli = false
/** What `--version` prints for the binary under test, and for the old binary when one is set. */
let codexVersion = ""
let oldCodexVersion: string | undefined
const launchLog = join(work, "mcp.jsonl")
const serverLog = join(work, "mcp.stderr")
/** Each DELETE of a session that a plugin process sends to the listener. */
const deleteLog = join(work, "deletes.jsonl")
const hookLog = join(work, "hooks.jsonl")
const hookErrors = join(work, "hook.stderr")
const titleLog = join(work, "title-requests.jsonl")

async function until<T>(
  what: string,
  deadline: number,
  read: () => T | undefined | Promise<T | undefined>,
): Promise<T> {
  while (true) {
    if (modelFailure !== undefined) throw modelFailure
    const found = await read()
    if (modelFailure !== undefined) throw modelFailure
    if (found !== undefined) return found
    if (Date.now() >= deadline) throw new Error(`timed out waiting for ${what}`)
    await Bun.sleep(75)
  }
}

const elapsed = (start: number, finish = Date.now()) => ((finish - start) / 1000).toFixed(2)
const marker = (label: string) => `codex-shared-${label}-${crypto.randomUUID()}`

function listTools(items: unknown, namespace?: string): { name: string; namespace?: string }[] {
  if (!Array.isArray(items)) return []
  return (items as Item[]).flatMap((item) => {
    if (typeof item["name"] !== "string") return []
    if (item["type"] === "namespace") return listTools(item["tools"], item["name"])
    const prefix = item["namespace"] ?? namespace
    return [{ name: item["name"], ...(typeof prefix === "string" ? { namespace: prefix } : {}) }]
  })
}

function modelAnswer(input: readonly Item[], tools: unknown, number: number): Item {
  const userInputs = input.filter((item) => item["role"] === "user")
  const latest = JSON.stringify(userInputs.at(-1)?.["content"] ?? "")
  const active = [...plans].find(([key]) => latest.includes(key))
  const plan = active?.[1]
  const step = active?.[0]
  if (plan?.tool !== undefined && step !== undefined) {
    const callID = `call_${step}`
    const searchID = `search_${step}`
    if (!input.some((item) => item["call_id"] === callID)) {
      const tool = [
        ...listTools(tools),
        ...input.flatMap((item) =>
          item["type"] === "tool_search_output" ? listTools(item["tools"]) : [],
        ),
      ].find(({ name }) => name === plan.tool || name.endsWith(`__${plan.tool}`))
      if (tool !== undefined) {
        return {
          type: "function_call",
          ...tool,
          id: `fc_${number}`,
          call_id: callID,
          arguments: JSON.stringify(plan.args ?? {}),
        }
      }
      if (
        Array.isArray(tools) &&
        tools.some((item: Item) => item["type"] === "tool_search") &&
        !input.some((item) => item["call_id"] === searchID)
      ) {
        return {
          type: "tool_search_call",
          id: `ts_${number}`,
          call_id: searchID,
          execution: "client",
          status: "completed",
          arguments: { query: `envoy ${plan.tool}`, limit: 20 },
        }
      }
    }
  }
  return modelMessage(number, "Ready.")
}

function modelMessage(number: number, text: string): Item {
  return {
    type: "message",
    role: "assistant",
    id: `msg_${number}`,
    status: "completed",
    content: [{ type: "output_text", annotations: [], text }],
  }
}

function responseEvents(number: number, item: Item): Response {
  const id = `resp_${number}`
  return new Response(
    [
      { type: "response.created", response: { id } },
      { type: "response.output_item.done", item },
      {
        type: "response.completed",
        response: {
          id,
          usage: {
            input_tokens: 1,
            input_tokens_details: { cached_tokens: 0 },
            output_tokens: 1,
            output_tokens_details: { reasoning_tokens: 0 },
            total_tokens: 2,
          },
        },
      },
    ]
      .map((event) => `event: ${event.type}\ndata: ${JSON.stringify(event)}\n\n`)
      .join(""),
    { headers: { "content-type": "text/event-stream" } },
  )
}

async function modelResponse(request: Request, number: number): Promise<Response> {
  const {
    tools,
    input = [],
    text,
  } = (await request.json()) as {
    tools?: unknown
    input?: Item[]
    text?: {
      format?: {
        type?: string
        schema?: { properties?: { title?: { type?: string } } }
      }
    }
  }
  const at = Date.now()
  const thread = request.headers.get("thread-id")
  const metadata = JSON.parse(request.headers.get("x-codex-turn-metadata") ?? "{}") as Item
  const row: ModelRequest = {
    number,
    at,
    thread,
    turn:
      typeof metadata["turn_id"] === "string"
        ? metadata["turn_id"]
        : request.headers.get("turn-id"),
    metadata,
    input,
    whole: JSON.stringify(input),
    // Observe MCP liveness when the request arrives, not after carrying() polls it.
    ...(activeCase === "single-mcp" ? { liveMcp: livePluginLaunches() } : {}),
  }
  if (ephemeralThreads.has(thread ?? "")) await roster()
  if (await auxiliaryTitleRequest(row)) {
    titleRequests.push(row)
    appendFileSync(
      titleLog,
      `${JSON.stringify({ number, at, thread, turn: row.turn, metadata, input, text })}\n`,
    )
    console.log(
      `title request ${number}, thread ${thread}, thread_source ${metadata["thread_source"]}, log ${titleLog}`,
    )
    return responseEvents(
      number,
      modelMessage(number, JSON.stringify({ title: "Check shared Codex delivery" })),
    )
  }
  requests.push(row)
  const latestUser = JSON.stringify(
    input.filter((item) => item["role"] === "user").at(-1)?.["content"] ?? "",
  )
  const plan = [...plans].find(([key]) => latestUser.includes(key))?.[1]
  if (plan?.holdMs !== undefined) await Bun.sleep(plan.holdMs)
  const answer = modelAnswer(input, tools, number)
  // A structured title prompt can copy a tool marker without exposing the tool.
  if (plan?.waitForRegistration === true && thread !== null && answer["type"] === "function_call") {
    await listenerRegistration(thread, at + bound, "the standalone tool turn")
  }
  if (
    answer["type"] === "message" &&
    text?.format?.type === "json_schema" &&
    text.format.schema?.properties?.title?.type === "string"
  ) {
    return responseEvents(
      number,
      modelMessage(number, JSON.stringify({ title: "Check shared Codex delivery" })),
    )
  }
  return responseEvents(number, answer)
}

function spawn(argv: string[], home: Home | undefined, piping: "pipe" | "ignore" = "ignore") {
  const child = Bun.spawn(argv, {
    cwd: home?.cwd ?? work,
    env: home?.env ?? { ...NO_TRANSPILER_CACHE, PATH },
    stdin: piping,
    stdout: "pipe",
    stderr: "pipe",
  })
  children.add(child)
  void child.exited.then(() => children.delete(child))
  return child
}

async function command(argv: string[], home?: Home) {
  const child = spawn(argv, home)
  const [code, stdout, stderr] = await Promise.all([
    child.exited,
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
  ])
  return { code, stdout, stderr }
}

async function checked(argv: string[], home?: Home) {
  const result = await command(argv, home)
  if (result.code !== 0)
    throw new Error(`${argv.join(" ")} exited ${result.code}: ${result.stderr}`)
  return result.stdout
}

interface Home {
  readonly codex: string
  mcp?: ServerStart
  readonly cwd: string
  readonly codexHome: string
  readonly pluginData: string
  readonly env: Record<string, string>
  readonly tmux: string
}

async function makeHome(label: string, binary: string, trustProject: boolean): Promise<Home> {
  if (envoy === undefined || dispatch === undefined || model === undefined) {
    throw new Error("verification stacks have not started")
  }
  const base = join(work, label)
  const home = join(base, "home")
  const codexHome = join(base, "c")
  const cwd = join(base, "work")
  const temp = join(base, "tmp")
  const config = join(home, ".config", "legion")
  const daemonState = join(codexHome, "app-server-daemon")
  for (const directory of [codexHome, daemonState, cwd, temp, config])
    mkdirSync(directory, { recursive: true })
  // Codex's managed updater would replace the shared app server with Codex's newest release about
  // 5 minutes after it starts, so the case would go on against a version other than the one under
  // test. With automatic updates off, a daemon start launches no updater.
  writeFileSync(
    join(daemonState, "settings.json"),
    JSON.stringify({ updater: { autoUpdateEnabled: false } }),
  )
  writeFileSync(
    join(codexHome, "config.toml"),
    [
      'model = "standin-model"',
      'model_provider = "standin"',
      'approval_policy = "never"',
      'sandbox_mode = "danger-full-access"',
      "thread_unload_delay_secs = 5",
      "[analytics]",
      "enabled = false",
      "[model_providers.standin]",
      'name = "standin"',
      `base_url = "http://127.0.0.1:${model.port}/v1"`,
      'wire_api = "responses"',
      "requires_openai_auth = false",
      ...(trustProject ? [`[projects.${JSON.stringify(cwd)}]`, 'trust_level = "trusted"'] : []),
      "",
    ].join("\n"),
  )
  writeFileSync(
    join(config, "envoy.json"),
    JSON.stringify({
      envoy: { enabled: true, url: envoy.envoyUrl, natsUrls: [envoy.natsUrl] },
      dispatch: { enabled: true, serverUrl: dispatch.url, token: dispatch.token },
    }),
    { mode: 0o600 },
  )
  const fixtures: Home = {
    codex: binary,
    cwd,
    codexHome,
    pluginData: join(codexHome, "plugins", "data", "codex-envoy-legion-test"),
    tmux: join(base, "t"),
    env: {
      ...NO_TRANSPILER_CACHE,
      PATH: `${dirname(process.execPath)}:${PATH}`,
      HOME: home,
      CODEX_HOME: codexHome,
      XDG_CONFIG_HOME: join(home, ".config"),
      XDG_STATE_HOME: join(home, ".local", "state"),
      TMPDIR: temp,
      TERM: "xterm-256color",
      LANG: "C.UTF-8",
    },
  }
  homes.push(fixtures)
  if (!trustProject) await checked(["git", "init", "-q", "--template=", cwd], fixtures)
  await checked([binary, "plugin", "marketplace", "add", market], fixtures)
  await checked([binary, "plugin", "add", "codex-envoy@legion-test"], fixtures)
  return fixtures
}

interface RpcMessage {
  readonly id?: number
  readonly error?: { readonly message: string }
  readonly result?: unknown
  readonly method?: string
  readonly params?: unknown
}

class ControlClient {
  private nextID = 0
  private readonly replies = new Map<number, RpcMessage>()
  readonly notifications: RpcMessage[] = []
  private readonly socket: WebSocket
  private failure: Error | undefined

  constructor(home: Home) {
    const control = controls.get(home)
    if (control === undefined) throw new Error("the Codex control socket has not started")
    this.socket = new WebSocket(control.url)
    sockets.add(this.socket)
    this.socket.addEventListener("close", () => sockets.delete(this.socket))
    this.socket.addEventListener("error", () => {
      this.failure = new Error("the Codex control WebSocket reported an error")
    })
    this.socket.addEventListener("message", ({ data }) => {
      try {
        const packet = JSON.parse(String(data)) as RpcMessage
        if (packet.id === undefined) this.notifications.push(packet)
        else this.replies.set(packet.id, packet)
      } catch (cause) {
        this.failure = new Error("Codex sent an invalid RPC reply", { cause })
      }
    })
  }

  private write(packet: Item) {
    this.socket.send(JSON.stringify({ jsonrpc: "2.0", ...packet }))
  }

  async open() {
    await until("the Codex control WebSocket to open", Date.now() + bound, () => {
      if (this.failure !== undefined) throw this.failure
      return this.socket.readyState === WebSocket.OPEN || undefined
    })
    await this.call("initialize", {
      clientInfo: { name: "codex-envoy-verification", version: "1" },
      capabilities: { experimentalApi: true },
    })
    this.write({ method: "initialized" })
    return this
  }

  async call<T = unknown>(method: string, params: Item): Promise<T> {
    const id = ++this.nextID
    this.write({ id, method, params })
    const reply = await until(method, Date.now() + bound, () => {
      if (this.failure !== undefined) throw this.failure
      return this.replies.get(id)
    })
    this.replies.delete(id)
    if (reply.error !== undefined) throw new Error(`${method}: ${reply.error.message}`)
    if (method === "thread/start" || method === "thread/resume") {
      const result = reply.result as { thread: { id: string } }
      caseThreads.add(result.thread.id)
      if (method === "thread/start" && params["ephemeral"] === true)
        ephemeralThreads.add(result.thread.id)
    }
    return reply.result as T
  }

  close() {
    this.socket.close()
  }
}

interface Hook {
  readonly key: string
  readonly currentHash: string
  readonly pluginId: string | null
  readonly trustStatus: string
}

async function hooks(control: ControlClient, home: Home) {
  const listed = await control.call<{ data: { hooks: Hook[] }[] }>("hooks/list", {
    cwds: [home.cwd],
  })
  return listed.data
    .flatMap((entry) => entry.hooks)
    .filter((hook) => hook.pluginId?.includes("codex-envoy"))
}

/** A title the shared app server's environment carries and no thread may show. A thread's title is
 *  its own (its directory and id), so a build that took the title from the environment of the
 *  process that runs every thread fails `listed`'s title check. */
const SHARED_SERVER_TITLE_DECOY = "title of the shared app server, which no thread takes"

async function daemon(home: Home) {
  // The daemon and the plugin servers it starts inherit this command's environment.
  await checked([home.codex, "app-server", "daemon", "start"], {
    ...home,
    env: { ...home.env, ENVOY_SESSION_TITLE: SHARED_SERVER_TITLE_DECOY },
  })
  // Codex's local daemon speaks WebSocket on a Unix socket. The loopback bridge lets Bun's
  // WebSocket client make one independent Unix connection per test client.
  const path = join(home.codexHome, "app-server-control", "app-server-control.sock")
  const route = `/${crypto.randomUUID()}`
  const server = createServer((_request, response) => response.writeHead(404).end())
  server.on("upgrade", (request, downstream, head) => {
    // Keep access to the Unix socket private just as Codex does.
    if (request.url !== route) {
      downstream.destroy()
      return
    }
    const upstream = connectSocket(path)
    const headers = []
    for (let index = 0; index < request.rawHeaders.length; index += 2) {
      headers.push(`${request.rawHeaders[index]}: ${request.rawHeaders[index + 1]}`)
    }
    upstream.write(`GET / HTTP/1.1\r\n${headers.join("\r\n")}\r\n\r\n`)
    upstream.write(head)
    downstream.pipe(upstream).pipe(downstream)
    downstream.on("error", () => upstream.destroy())
    upstream.on("error", () => downstream.destroy())
  })
  const listening = Promise.withResolvers<void>()
  server.once("error", listening.reject)
  server.listen(0, "127.0.0.1", listening.resolve)
  await listening.promise
  const address = server.address()
  if (address === null || typeof address === "string")
    throw new Error("missing loopback bridge port")
  controls.set(home, { server, url: `ws://127.0.0.1:${address.port}${route}` })
  const control = await new ControlClient(home).open()
  try {
    const pluginHooks = await hooks(control, home)
    expect(pluginHooks.length, "Codex discovered the plugin's hooks").toBeGreaterThanOrEqual(3)
    if (noTrust === "1") {
      expect(pluginHooks.every((hook) => hook.trustStatus !== "trusted")).toBe(true)
    } else {
      await control.call("config/batchWrite", {
        edits: pluginHooks.map((hook) => ({
          keyPath: `hooks.state.${JSON.stringify(hook.key)}.trusted_hash`,
          value: hook.currentHash,
          mergeStrategy: "upsert",
        })),
      })
      expect((await hooks(control, home)).every((hook) => hook.trustStatus === "trusted")).toBe(
        true,
      )
    }
  } finally {
    control.close()
  }
}

function launchRows() {
  if (!existsSync(launchLog)) return []
  return readFileSync(launchLog, "utf8")
    .trimEnd()
    .split("\n")
    .map((line) => JSON.parse(line) as ServerStart)
}

function launches(standby = false) {
  return launchRows().filter((row) => row.standby === standby)
}

/** A DELETE of session `session` that plugin process `pid` sent to the listener at `at`. */
interface SessionDelete {
  readonly pid: number
  readonly standby: boolean
  readonly session: string
  readonly at: number
}

function deleteRows() {
  if (!existsSync(deleteLog)) return []
  return readFileSync(deleteLog, "utf8")
    .trimEnd()
    .split("\n")
    .map((line) => JSON.parse(line) as SessionDelete)
}

async function mcpLaunch(home: Home, before: number, deadline: number, what: string) {
  const launched = await until(
    what,
    deadline,
    () => launches()[before] ?? (sharedMcp ? home.mcp : undefined),
  )
  home.mcp = launched
  return launched
}

function processCommand(pid: number) {
  return readFileSync(`/proc/${pid}/cmdline`, "utf8").replaceAll("\0", " ")
}

function livePluginLaunches(standby = false) {
  return launches(standby).filter(({ pid }) => {
    try {
      return processCommand(pid).includes("envoy-channel.js")
    } catch {
      return false
    }
  })
}

/** What `--version` printed for each executable a plugin process's parent ran, by path. */
const exeVersions = new Map<string, string>()

/** The version executable `path` prints (`codex-cli <version>`), run once per path; `unreadable`
 *  for a path the launch log could not read, a run that fails, or any other output. */
function exeVersion(path: string | null): string {
  if (path === null) return "unreadable"
  const known = exeVersions.get(path)
  if (known !== undefined) return known
  let version = "unreadable"
  try {
    const run = Bun.spawnSync([path, "--version"], {
      cwd: work,
      env: { ...NO_TRANSPILER_CACHE, PATH },
      stdout: "pipe",
      stderr: "pipe",
      timeout: bound,
    })
    const printed = run.stdout.toString().trim()
    if (run.exitCode === 0 && /^codex-cli \S+$/.test(printed)) version = printed
  } catch (error) {
    // A path that no longer runs, such as a binary since removed, names no version.
    console.error(`${path} --version: ${String(error)}`)
  }
  exeVersions.set(path, version)
  return version
}

/** Prints one `CODEX_SHARED_SERVED_BY` line for each version of the process that served the case's
 *  plugin servers, and returns why the run counts for no version, if another version served it: a
 *  version other than the binary's (in `own-process`, other than either binary's), or a version
 *  that could not be read. Either reason makes a passing and a failing run alike UNKNOWN. */
function printServedBy(started: readonly ServerStart[] = launches()): string | undefined {
  const served = new Map<string, ServerStart[]>()
  for (const launch of started) {
    const version = exeVersion(launch.parentExe)
    const group = served.get(version)
    if (group === undefined) served.set(version, [launch])
    else group.push(launch)
  }
  for (const [version, servers] of served) {
    const parents = [...new Set(servers.map(({ parent }) => parent))]
    console.log(
      `CODEX_SHARED_SERVED_BY ${version}: plugin servers ${servers.map(({ pid }) => pid).join(", ")} under ${parents.join(", ")}`,
    )
  }
  const allowed = [codexVersion]
  if (activeCase === "own-process" && oldCodexVersion !== undefined) allowed.push(oldCodexVersion)
  const others = [...served.keys()].filter((version) => !allowed.includes(version))
  if (others.length > 0) {
    return `plugin servers were served by ${others.join(" and ")}, not by ${allowed.join(" or ")}`
  }
  return undefined
}

/** Why a passing run counts for no version when no plugin server started in a case other than
 *  `own-process`: no process of the version under test is known to have served it. A failing run
 *  with no plugin server stays a failure, since no other version is in evidence. */
function noPluginServer(started: readonly ServerStart[]): string | undefined {
  if (activeCase === "own-process" || started.length > 0) return undefined
  return `no plugin server started, so no process of ${codexVersion} is known to have served the case`
}

interface TeardownProcess {
  readonly pid: number
  readonly started: string
  readonly argv: readonly string[]
  readonly command: string
  readonly codexHome: string | undefined
}

// Cleanup cannot use until(): a failed model request must not prevent stopping owned processes.
function teardownProcess(pid: number): TeardownProcess | undefined {
  if (!Number.isInteger(pid) || pid <= 0) throw new Error(`invalid cleanup PID ${pid}`)
  try {
    const stat = readFileSync(`/proc/${pid}/stat`, "utf8")
    const fields = stat.slice(stat.lastIndexOf(")") + 2).split(" ")
    if (fields[0] === "Z" || fields[0] === "X") return undefined
    const started = fields[19]
    if (!started) throw new Error(`missing start time for cleanup PID ${pid}`)
    const argv = readFileSync(`/proc/${pid}/cmdline`, "utf8").split("\0")
    return {
      pid,
      started,
      argv,
      command: argv.join(" ").trimEnd(),
      codexHome: readFileSync(`/proc/${pid}/environ`, "utf8")
        .split("\0")
        .find((entry) => entry.startsWith("CODEX_HOME="))
        ?.slice("CODEX_HOME=".length),
    }
  } catch (error) {
    const code = (error as NodeJS.ErrnoException).code
    if (code === "ENOENT" || code === "ESRCH") return undefined
    throw error
  }
}

// These are real native processes. Fake timers cannot bound their exit or schedule their reap.
async function teardownFinished(promise: Promise<unknown>, milliseconds: number) {
  const expired = Promise.withResolvers<false>()
  const timer = setTimeout(() => expired.resolve(false), milliseconds)
  try {
    return await Promise.race([promise.then(() => true), expired.promise])
  } finally {
    clearTimeout(timer)
  }
}

async function stopTeardownProcess(known: TeardownProcess) {
  if (teardownProcess(known.pid)?.started !== known.started) return
  console.error(`native cleanup: SIGKILL PID ${known.pid}: ${known.command}`)
  try {
    process.kill(known.pid, "SIGKILL")
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ESRCH") throw error
  }
  const deadline = Date.now() + 5_000
  while (teardownProcess(known.pid)?.started === known.started) {
    if (Date.now() >= deadline)
      throw new Error(`cleanup PID ${known.pid} did not exit after SIGKILL`)
    await Bun.sleep(20)
  }
}

async function stopDaemon(home: Home) {
  const argv = [home.codex, "app-server", "daemon", "stop"]
  const stdout = join(home.codexHome, "test-daemon-stop.stdout")
  const stderr = join(home.codexHome, "test-daemon-stop.stderr")
  const failures: unknown[] = []
  let managed: TeardownProcess | undefined
  try {
    // A native resume can replace home.mcp. Its earlier managed parent remains in the launch log.
    const parents = new Set(launches().map((launch) => launch.parent))
    const managedParents = [...parents].flatMap((pid) => {
      const running = teardownProcess(pid)
      return running?.codexHome === home.codexHome &&
        basename(running.argv[0] ?? "") === "codex" &&
        running.argv[1] === "app-server" &&
        running.argv.includes("--managed-daemon")
        ? [running]
        : []
    })
    if (managedParents.length > 1)
      throw new Error("multiple test-owned managed app servers for one home")
    managed = managedParents[0]
  } catch (error) {
    failures.push(error)
  }
  const startedAt = Date.now()
  // Files, not pipes: an inherited writer cannot keep an output reader waiting after exit.
  const child = Bun.spawn(argv, {
    cwd: home.cwd,
    env: home.env,
    stdin: "ignore",
    stdout: Bun.file(stdout),
    stderr: Bun.file(stderr),
  })
  let fallback = false
  try {
    const deadline = startedAt + 10_000
    const pid = managed?.pid
    const commandFinished = await teardownFinished(child.exited, Math.max(0, deadline - Date.now()))
    // A successful stop command is not proof that its managed server has exited.
    while (
      managed !== undefined &&
      teardownProcess(managed.pid)?.started === managed.started &&
      Date.now() < deadline
    ) {
      await Bun.sleep(20)
    }
    const managedRunning =
      managed !== undefined && teardownProcess(managed.pid)?.started === managed.started
    if (!commandFinished || managedRunning) {
      fallback = true
      const plugins = [...launches(), ...launches(true)].flatMap((launch) => {
        const running = teardownProcess(launch.pid)
        return running?.command.includes("envoy-channel.js")
          ? [{ ...running, standby: launch.standby }]
          : []
      })
      console.error(
        `native cleanup: daemon shutdown incomplete after ${elapsed(startedAt)}s; ` +
          `managed-app-server PID ${pid ?? "unknown"} (${managedRunning ? "running" : "not running"}); ` +
          `plugin processes: ${JSON.stringify(plugins)}`,
      )
      if (managed === undefined)
        throw new Error("no observed live managed app-server PID for cleanup")
      const owned: TeardownProcess[] = []
      if (managedRunning) {
        // The native Codex hang also occurs without Envoy. This is test cleanup, not product shutdown.
        owned.push(managed)
      }
      for (const plugin of plugins) {
        if (plugin.codexHome === home.codexHome) owned.push(plugin)
      }
      await Promise.all(
        owned.map(async (running) => {
          try {
            await stopTeardownProcess(running)
          } catch (error) {
            failures.push(error)
          }
        }),
      )
    }
  } catch (error) {
    failures.push(error)
  }
  try {
    if (child.exitCode === null && child.signalCode === null) {
      console.error(`native cleanup: SIGKILL daemon-stop subprocess PID ${child.pid}`)
      child.kill("SIGKILL")
    }
    if (!(await teardownFinished(child.exited, 5_000))) {
      throw new Error(`daemon-stop subprocess PID ${child.pid} did not exit after SIGKILL`)
    }
    const code = await child.exited
    const output = `${readFileSync(stdout, "utf8")}${readFileSync(stderr, "utf8")}`
    if (fallback || code !== 0) {
      console.error(
        `native cleanup: daemon-stop subprocess PID ${child.pid} exited ${code}, ` +
          `signal ${child.signalCode ?? "none"} after ${elapsed(startedAt)}s\n${output}`,
      )
    }
  } catch (error) {
    failures.push(error)
  }
  if (failures.length > 0) throw new AggregateError(failures, "native daemon cleanup failed")
}

// The `stopped` case's stop measures when the shared app server exits, and reads both rosters the
// moment it reads that exit. A server still running at the bound is Codex's own hang, which the
// check reads as UNKNOWN.
async function stopAppServer(home: Home, appServer: number) {
  const known = teardownProcess(appServer)
  if (known === undefined) throw new Error(`shared app server ${appServer} is not running`)
  const startedAt = Date.now()
  const child = Bun.spawn([home.codex, "app-server", "daemon", "stop"], {
    cwd: home.cwd,
    env: home.env,
    stdin: "ignore",
    stdout: "ignore",
    stderr: "ignore",
  })
  children.add(child)
  void child.exited.then(() => children.delete(child))
  // The managed server is no child of this process: /proc is its only exit signal.
  while (teardownProcess(appServer)?.started === known.started) {
    if (Date.now() >= startedAt + bound) {
      console.error(
        `CODEX_SHARED_STOP_HANG: shared app server ${appServer} still running ` +
          `${elapsed(startedAt)} s after daemon stop, daemon stop subprocess ` +
          `${child.exitCode === null ? "still running" : `exited ${child.exitCode}`}; ` +
          "Codex's own daemon stop hang; this run is UNKNOWN",
      )
      await stopTeardownProcess(known)
      throw new Error(`Codex's own daemon stop hang: shared app server ${appServer}`)
    }
    await Bun.sleep(20)
  }
  const exitedAt = Date.now()
  const atExit = await roster()
  console.log(
    `shared app server ${appServer} exited ${elapsed(startedAt, exitedAt)} s after daemon stop, at ${exitedAt}`,
  )
  return { startedAt, exitedAt, atExit }
}

async function jsonRows(url: string, token?: string): Promise<SessionRow[]> {
  const response = await fetch(url, {
    ...(token === undefined ? {} : { headers: { Authorization: `Bearer ${token}` } }),
    signal: AbortSignal.timeout(2_000),
  })
  if (!response.ok) throw new Error(`${new URL(url).pathname} returned ${response.status}`)
  return (await response.json()) as SessionRow[]
}

async function roster() {
  if (envoy === undefined || dispatch === undefined)
    throw new Error("verification stacks have not started")
  const [listener, agents] = await Promise.all([
    jsonRows(`${envoy.envoyUrl}/v1/sessions`),
    jsonRows(`${dispatch.url}/api/v1/agents`, dispatch.token),
  ])
  for (const id of ephemeralThreads) {
    expect(
      listener.some((row) => row.session_id === id),
      `ephemeral thread ${id} is in GET /v1/sessions`,
    ).toBe(false)
    expect(
      agents.some((row) => row.session_id === id),
      `ephemeral thread ${id} is in GET /api/v1/agents`,
    ).toBe(false)
  }
  for (const request of titleRequests) {
    const evidence = `title request ${request.number}, thread ${request.thread}, thread_source ${request.metadata["thread_source"]}`
    expect(caseThreads.has(request.thread ?? ""), `${evidence} is a case thread`).toBe(false)
    expect(
      listener.some((row) => row.session_id === request.thread),
      `${evidence} is in GET /v1/sessions`,
    ).toBe(false)
    expect(
      agents.some((row) => row.session_id === request.thread),
      `${evidence} is in GET /api/v1/agents`,
    ).toBe(false)
  }
  return { listener, agents }
}

async function observeCaseThreads() {
  for (const home of homes) {
    if (!existsSync(home.pluginData)) continue
    for (const file of new Bun.Glob("codex-sessions/**/*.json").scanSync(home.pluginData)) {
      const record = await readCodexSessionRecord(join(home.pluginData, file))
      if (record !== undefined) caseThreads.add(record.session_id)
    }
  }
}

async function auxiliaryTitleRequest(request: ModelRequest) {
  if (request.metadata["thread_source"] !== "thread_title" || request.thread === null) return false
  // SessionStart writes the TUI's real conversation id before its first model request.
  await observeCaseThreads()
  if (caseThreads.has(request.thread)) return false
  const { listener, agents } = await roster()
  expect(
    listener.some((row) => row.session_id === request.thread),
    `title thread ${request.thread} is in GET /v1/sessions`,
  ).toBe(false)
  expect(
    agents.some((row) => row.session_id === request.thread),
    `title thread ${request.thread} is in GET /api/v1/agents`,
  ).toBe(false)
  return true
}

async function listed(id: string, promptAt: number, sharedDirectory?: string) {
  const rows = await until(
    `${id} on the listener and Agents page within 10 s`,
    promptAt + bound,
    async () => {
      const { listener, agents } = await roster()
      const envoyRows = listener.filter((row) => row.session_id === id)
      const dispatchRows = agents.filter((row) => row.session_id === id)
      expect(envoyRows.length, `${id} rows in GET /v1/sessions`).toBeLessThanOrEqual(1)
      expect(dispatchRows.length, `${id} rows in GET /api/v1/agents`).toBeLessThanOrEqual(1)
      const envoyRow = envoyRows[0]
      const dispatchRow = dispatchRows[0]
      return envoyRow === undefined || dispatchRow === undefined
        ? undefined
        : { envoyRow, dispatchRow }
    },
  )
  expect(Date.now() - promptAt, `${id} listing delay in ms`).toBeLessThanOrEqual(bound)
  const expected = {
    session_id: id,
    ...(sharedDirectory === undefined
      ? {}
      : { title: `${basename(sharedDirectory)} ${id.slice(0, 8)}` }),
  }
  expect(rows.envoyRow).toMatchObject({ ...expected, plugin: "@sjawhar/codex-envoy" })
  expect(rows.dispatchRow).toMatchObject(expected)
  expect(JSON.stringify(rows)).not.toContain(SHARED_SERVER_TITLE_DECOY)
  console.log(`${id} listed after ${elapsed(promptAt)} s ${JSON.stringify(rows)}`)
}

async function absent(id: string, endedAt: number, other?: string) {
  await until(`${id} to leave both rosters within 10 s`, endedAt + bound, async () => {
    const { listener, agents } = await roster()
    return (
      [listener, agents].every(
        (rows) =>
          !rows.some((row) => row.session_id === id) &&
          (other === undefined || rows.filter((row) => row.session_id === other).length === 1),
      ) || undefined
    )
  })
  expect(Date.now() - endedAt, `${id} deregistration delay in ms`).toBeLessThanOrEqual(bound)
  console.log(`${id} left both rosters after ${elapsed(endedAt)} s`)
}

interface Thread {
  readonly id: string
  readonly control: ControlClient
  server(deadline?: number): Promise<ServerStart>
}

async function startThread(home: Home): Promise<Thread> {
  const control = await new ControlClient(home).open()
  const before = launches().length
  const { thread } = await control.call<{ thread: { id: string } }>("thread/start", {
    cwd: home.cwd,
  })
  let observed: ServerStart | undefined
  const server = async (deadline = Date.now() + bound): Promise<ServerStart> => {
    if (observed !== undefined) return observed
    const launched = await mcpLaunch(home, before, deadline, `MCP parent for ${thread.id}`)
    expect(processCommand(launched.parent)).toContain("app-server")
    expect(processCommand(launched.parent)).toContain("--managed-daemon")
    observed = launched
    return launched
  }
  // Codex 0.172.0, 0.173.0 and 0.174.0 share MCP connections and may not start one until the
  // first prompt.
  if (!sharedMcp) await server()
  return { id: thread.id, control, server }
}

async function turn(thread: Thread, prompt: string) {
  const at = Date.now()
  const { turn } = await thread.control.call<{ turn: { id: string } }>("turn/start", {
    threadId: thread.id,
    input: [{ type: "text", text: prompt, text_elements: [] }],
  })
  await thread.server(at + bound)
  return { at, id: turn.id }
}

function completed(thread: Thread, turnID: string) {
  return thread.control.notifications.some(({ method, params }) => {
    if (method !== "turn/completed") return false
    const data = params as { threadId: string; turn: { id: string; status: string } }
    if (data.threadId !== thread.id || data.turn.id !== turnID) return false
    expect(data.turn.status).toBe("completed")
    return true
  })
}

async function idle(thread: Thread, prompt = marker("ready")) {
  const started = await turn(thread, prompt)
  await until(
    `turn ${started.id} to complete`,
    started.at + bound,
    () => completed(thread, started.id) || undefined,
  )
  if (ephemeralThreads.has(thread.id)) await roster()
  return started
}

async function send(id: string, message: string) {
  let result: Awaited<ReturnType<typeof client.send>>
  try {
    result = await client.send({
      source: "agent",
      sourceSessionID: peer,
      targetSessionID: id,
      message,
    })
  } catch (cause) {
    throw new Error(`the listener did not accept ${message} for ${id}`, { cause })
  }
  if (result.keyTaken !== undefined) throw new Error(`the listener did not store ${message}`)
  const at = result.envelope.issued_at
  console.log(`${message} accepted for ${id} at ${at}`)
  return at
}

async function carrying(id: string, message: string, sentAt: number, timeout = bound) {
  const row = await until(`${id} to read ${message}`, sentAt + timeout, () => {
    let first: ModelRequest | undefined
    for (const request of requests) {
      if (!request.whole.includes(message)) continue
      expect(request.thread, `${message} in model request ${request.number}`).toBe(id)
      first ??= request
    }
    return first
  }).catch((cause: unknown) => {
    console.error(
      `${message} observation for thread ${id} failed after ${elapsed(sentAt)} s since acceptance`,
    )
    for (const { whole, ...request } of requests) {
      if (!whole.includes(message)) continue
      console.error(`model request carrying ${message}: ${JSON.stringify(request)}`)
    }
    throw cause
  })
  expect(row.at - sentAt).toBeLessThanOrEqual(timeout)
  expect(row.turn).not.toBeNull()
  console.log(
    `${message} in request ${row.number}, thread ${id}, turn ${row.turn}, ${elapsed(sentAt, row.at)} s`,
  )
  return row
}

async function listenerRegistration(id: string, deadline: number, what: string) {
  if (envoy === undefined) throw new Error("Envoy verification stack has not started")
  const url = `${envoy.envoyUrl}/v1/sessions`
  return until(`listener registration of ${id} for ${what}`, deadline, async () =>
    (await jsonRows(url)).find((row) => row.session_id === id),
  )
}

async function delivery(id: string, label: string, registrationDeadline?: number) {
  const message = marker(label)
  if (registrationDeadline !== undefined)
    await listenerRegistration(id, registrationDeadline, message)
  const at = await send(id, message)
  return carrying(id, message, at)
}

function toolOutput(request: ModelRequest, prompt: string) {
  return request.input.find(
    (item) => item["type"] === "function_call_output" && item["call_id"] === `call_${prompt}`,
  )
}

function toolStarted(
  home: Home,
  prompt: string,
  sleepSeconds: number,
  waitForRegistration = false,
) {
  const flag = join(home.cwd, prompt)
  plans.set(prompt, {
    tool: "exec_command",
    waitForRegistration,
    // Leave the transcript follower time to observe the running turn before the check sends.
    args: { cmd: `sleep 1; touch '${flag}'; sleep ${sleepSeconds - 1}; echo finished-${prompt}` },
  })
  return () =>
    until(`shell for ${prompt} to start`, Date.now() + bound, () =>
      existsSync(flag) ? true : undefined,
    )
}

async function ended(home: Home, thread: Thread) {
  const server = await thread.server()
  const record = sharedCodexRecordFile(home.pluginData, server.parent, thread.id)
  const generation = (await readCodexSessionRecord(record))?.generation
  if (generation === undefined) throw new Error(`no shared load record for ${thread.id}`)
  const before = hookCalls().length
  thread.control.close()
  return until(
    `SessionEnd hook for ${thread.id}`,
    Date.now() + 15_000,
    () =>
      hookCalls()
        .slice(before)
        .find((hook) => hook.event === "session-end")?.at,
  )
}

async function resumeFromCli(home: Home, id: string, prompt: string) {
  const at = Date.now()
  if (legacyCli) {
    const opened = await terminal(home, "resume", ["resume", id], prompt)
    expect(opened.id).toBe(id)
  } else {
    await checked([home.codex, "queue", "--resume", "--thread", id, "--message", prompt], home)
  }
  await carrying(id, prompt, at)
  return at
}

async function viaDaemon<T>(body: (home: Home) => Promise<T>) {
  if (codex === undefined) throw new Error("set LEGION_TEST_CODEX_SHARED_BINARY")
  const home = await makeHome("daemon", codex, true)
  await daemon(home)
  return body(home)
}

async function setup() {
  if (codex === undefined) throw new Error("set LEGION_TEST_CODEX_SHARED_BINARY")
  codexVersion = (await checked([codex, "--version"])).trim()
  // The check names the old binary as the empty string in every case but `own-process`.
  if (oldCodex) oldCodexVersion = (await checked([oldCodex, "--version"])).trim()
  sharedMcp = ["codex-cli 0.172.0", "codex-cli 0.173.0", "codex-cli 0.174.0"].includes(codexVersion)
  legacyCli = codexVersion === "codex-cli 0.164.0"
  try {
    envoy = await startEnvoyStack({ work: envoyWork })
    dispatch = await startDispatchStack({ work: dispatchWork, env: { ENVOY_URL: envoy.envoyUrl } })
  } catch (error) {
    console.error("CODEX_SHARED_SETUP_FAILED")
    throw error
  }
  client = createEnvoyClient({ baseUrl: envoy.envoyUrl, fetch })
  const nats = await connect({ servers: [envoy.natsUrl], name: peer })
  bus = nats
  const subject = legacyAgentSubject(peer)
  const ledger = createDeliveryLedger({
    host: {
      sessionID: () => peer,
      followedSubjects: () => [subject],
      showFailureNotice: async () => undefined,
      failureNoticeFailed: (_notice, error) => console.error(error),
      log: (message, error) => console.error(message, error),
      write: () => undefined,
    },
  })
  const codec = StringCodec()
  const delivery = createConsumerDelivery({
    sessionID: peer,
    ledger,
    host: {
      deliver: (frame) => {
        const message = EnvelopeSchema.parse(JSON.parse(frame.data))
        received.push({ message: message.payload_summary, source: message.source_session })
        frame.done()
      },
      gap: (notice) => {
        throw new Error(notice.message)
      },
      log: (message, error) => console.error(message, error),
      // This verification peer serves no Legion claim, so it drops task frames.
      onTaskValue: () => undefined,
    },
    publish: (reply, body) => nats.publish(reply, codec.encode(body)),
    persist: () => true,
  })
  nats.subscribe(delivery.subject, {
    callback: (error, message) => {
      if (error) throw error
      delivery.receive(message)
    },
  })
  await nats.flush()
  const answer = await client.subscribe({
    sessionID: peer,
    directory: work,
    topics: [subject],
    port: 0,
    title: "Codex verification peer",
    driving: false,
    selfSubscribed: true,
    plugin: { name: "@legion/envoy-client", version: "codex-shared-verification" },
    delivery: delivery.registration(),
  })
  delivery.answered(answer.delivery)

  writeFileSync(titleLog, "")
  model = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    fetch(request) {
      if (!request.url.endsWith("/responses") || request.method !== "POST")
        return Response.json({ data: [] })
      const number = ++requestNumber
      const pending: Promise<Response> = modelResponse(request, number)
        .catch((cause: unknown) => {
          modelFailure ??= new Error(`model request ${number} failed`, { cause })
          return new Response("model request failed", { status: 500 })
        })
        .finally(() => pendingModelRequests.delete(pending))
      pendingModelRequests.add(pending)
      return pending
    },
  })
  market = join(work, "market")
  const plugin = join(market, "plugins", "codex-envoy")
  mkdirSync(join(market, ".agents", "plugins"), { recursive: true })
  const build = Bun.spawnSync([process.execPath, "scripts/build.ts", "--codex-out", plugin], {
    cwd: packageRoot,
    env: { ...NO_TRANSPILER_CACHE, PATH },
    stderr: "pipe",
    stdout: "pipe",
  })
  if (build.exitCode !== 0) throw new Error(`plugin build failed: ${build.stderr.toString()}`)
  writeFileSync(
    join(market, ".agents", "plugins", "marketplace.json"),
    JSON.stringify({
      name: "legion-test",
      plugins: [
        {
          name: "codex-envoy",
          policy: { authentication: "ON_INSTALL", installation: "AVAILABLE" },
          source: { source: "local", path: "./plugins/codex-envoy" },
        },
      ],
    }),
  )
  wrapBundle(
    plugin,
    "envoy-channel",
    `
// The executable of the process that started this one, whose version served it. The read never
// changes what the plugin does: an error in it logs null.
let parentExe = null;
try {
  parentExe = readlinkSync("/proc/" + process.ppid + "/exe");
} catch {}
appendFileSync(${JSON.stringify(launchLog)}, JSON.stringify({ pid: process.pid, parent: process.ppid, standby: process.argv[2] === "--codex-standby", parentExe }) + "\\n");
const stderr = process.stderr.write.bind(process.stderr);
process.stderr.write = (data, ...args) => {
  appendFileSync(${JSON.stringify(serverLog)}, data);
  return stderr(data, ...args);
};
// Each DELETE of a session sent to the listener, with the plugin process that sent it. The log
// never changes the request: any error in it is ignored.
const fetchOnce = globalThis.fetch;
globalThis.fetch = Object.assign((input, init) => {
  try {
    const url = new URL(input instanceof Request ? input.url : String(input));
    const session = /[/]v1[/]sessions[/]([^/]+)$/.exec(url.pathname)?.[1];
    if ((init?.method ?? (input instanceof Request ? input.method : "GET")) === "DELETE" && session !== undefined) {
      appendFileSync(${JSON.stringify(deleteLog)}, JSON.stringify({ pid: process.pid, standby: process.argv[2] === "--codex-standby", session: decodeURIComponent(session), at: Date.now() }) + "\\n");
    }
  } catch {}
  return fetchOnce(input, init);
}, fetchOnce);
${held ? HELD_STANDBY : ""}
`,
  )
  wrapBundle(
    plugin,
    "codex-hook",
    `
appendFileSync(${JSON.stringify(hookLog)}, JSON.stringify({ event: process.argv[2], at: Date.now() }) + "\\n");
const stderr = process.stderr.write.bind(process.stderr);
process.stderr.write = (data, ...args) => {
  appendFileSync(${JSON.stringify(hookErrors)}, data);
  return stderr(data, ...args);
};
`,
  )
  if (held) {
    console.log(
      "Held: each separate standby (--codex-standby) waits until the shared app server has exited before it does anything else",
    )
  }
}

/** The Held change to the built plugin: a separate standby (`--codex-standby <app server pid>
 *  <app server start>`) waits until that app server has exited before it does anything else. The
 *  app server has exited when its stat cannot be read, names another start (field 22, as
 *  `processStarted` reads it), or its command line is empty (a zombie). It is no child of the
 *  standby, so /proc, read every 50 ms, is its only exit signal. */
const HELD_STANDBY = `
if (process.argv[2] === "--codex-standby") {
  const appServer = "/proc/" + process.argv[3];
  const running = () => {
    try {
      const stat = readFileSync(appServer + "/stat", "utf8");
      return stat.slice(stat.lastIndexOf(")") + 2).split(" ")[19] === process.argv[4] &&
        readFileSync(appServer + "/cmdline", "utf8") !== "";
    } catch {
      return false;
    }
  };
  while (running()) await new Promise((resolve) => setTimeout(resolve, 50));
}
`

function wrapBundle(plugin: string, name: string, observe: string) {
  const entry = join(plugin, "dist", `${name}.js`)
  const bundle = readFileSync(entry, "utf8")
  // Keep the script as Bun's entry point so the hook's import.meta.main test remains true.
  writeFileSync(
    entry,
    `import { appendFileSync as fixtureAppendFileSync, readFileSync as fixtureReadFileSync, readlinkSync as fixtureReadlinkSync } from "node:fs";
{
const appendFileSync = fixtureAppendFileSync;
const readFileSync = fixtureReadFileSync;
const readlinkSync = fixtureReadlinkSync;
${observe}
}
${bundle}`,
  )
}

function hookCalls(): { event: string; at: number }[] {
  if (!existsSync(hookLog)) return []
  return readFileSync(hookLog, "utf8")
    .trimEnd()
    .split("\n")
    .map((line) => JSON.parse(line))
}

/** Why a run counts for no result: a run that passed every check did not drive the path it exists
 *  for, or the Codex version under test is not known to have served a run: another or an
 *  unreadable version served it, passed or failed, or it passed with no plugin server. The check
 *  reads its marker as UNKNOWN, and attempts a `stopped` run again for the first reason, never for
 *  the second. */
interface Unknown {
  readonly marker:
    | "CODEX_SHARED_ORDER_UNKNOWN"
    | "CODEX_SHARED_HELD_UNKNOWN"
    | "CODEX_SHARED_VERSION_UNKNOWN"
  readonly reason: string
}

// Written out only here and in `Unknown`, away from any throw: Bun prints the five source lines
// above the line that failed, and the check reads this marker anywhere in the log as UNKNOWN.
const VERSION_UNKNOWN = "CODEX_SHARED_VERSION_UNKNOWN"

// biome-ignore lint/suspicious/noConfusingVoidType: a scenario that can read no UNKNOWN returns nothing.
type Run = () => Promise<void | readonly Unknown[]>

const scenarios: { name: string; run: Run }[] = []

function scenario(name: string, run: Run) {
  scenarios.push({ name, run })
}

scenario("listed", () =>
  viaDaemon(async (home) => {
    const a = await startThread(home)
    const b = await startThread(home)
    expect(a.id).not.toBe(b.id)
    const turns = await Promise.all([idle(a), idle(b)])
    const [aServer, bServer] = await Promise.all([a.server(), b.server()])
    expect(aServer.parent).toBe(bServer.parent)
    console.log(`threads ${a.id} and ${b.id} share app server PID ${aServer.parent}`)
    const outcomes = await Promise.allSettled([
      listed(a.id, turns[0].at, home.cwd),
      listed(b.id, turns[1].at, home.cwd),
    ])
    const failures = outcomes.flatMap((outcome) =>
      outcome.status === "rejected" ? [String(outcome.reason)] : [],
    )
    if (failures.length > 0) throw new Error(failures.join("\n"))
  }),
)

scenario("delivered", () =>
  viaDaemon(async (home) => {
    const a = await startThread(home)
    const ready = await idle(a)
    const first = await delivery(a.id, "idle", ready.at + bound)
    expect(first.turn).not.toBe(ready.id)
    const idleTurn = first.turn
    if (idleTurn === null) throw new Error("idle delivery had no turn ID")
    await until(
      `delivery turn ${idleTurn} to finish`,
      Date.now() + bound,
      () => completed(a, idleTurn) || undefined,
    )

    const shell = marker("sleep")
    const started = toolStarted(home, shell, 3)
    const running = await turn(a, shell)
    await started()
    const duringTool = await delivery(a.id, "running-tool")
    expect(duringTool.turn).toBe(running.id)
    expect(JSON.stringify(toolOutput(duringTool, shell))).toContain(`finished-${shell}`)
    await until(
      `tool turn ${running.id} to finish`,
      Date.now() + bound,
      () => completed(a, running.id) || undefined,
    )

    const hold = marker("no-tool")
    plans.set(hold, { holdMs: 8_000 })
    const waiting = await turn(a, hold)
    await until(`the held request for ${waiting.id}`, Date.now() + bound, () =>
      requests.find(
        (row) => row.thread === a.id && row.turn === waiting.id && row.whole.includes(hold),
      ),
    )
    const message = marker("running-model")
    const sent = await send(a.id, message)
    const last = await carrying(a.id, message, sent, 8_000 + bound)
    const next = requests.find(
      (row) => row.thread === a.id && row.at >= sent && row.turn !== waiting.id,
    )
    expect(next?.number).toBe(last.number)
  }),
)

scenario("isolated", () =>
  viaDaemon(async (home) => {
    const a = await startThread(home)
    const b = await startThread(home)
    if (!sharedMcp) {
      const aServer = await a.server()
      const bServer = await b.server()
      const owner = await currentOwner(codexServersDirectory(home.pluginData, aServer.parent))
      expect(owner?.pid).toBe(aServer.pid)
      expect(owner?.pid).not.toBe(bServer.pid)
    }
    const ready = await Promise.all([idle(a), idle(b)])
    await Promise.all(
      [a, b].map((thread, index) =>
        listenerRegistration(
          thread.id,
          (ready[index]?.at ?? Date.now()) + bound,
          "the isolation checks",
        ),
      ),
    )

    const sent: { id: string; message: string }[] = []
    async function sendPair(label: string) {
      const pair = [a, b].map(({ id }) => ({ id, message: marker(label) }))
      sent.push(...pair)
      return Promise.all(
        pair.map(async ({ id, message }) => carrying(id, message, await send(id, message))),
      )
    }
    const idleRows = await sendPair("isolation-idle")
    await Promise.all(
      [a, b].map((thread, index) => {
        const turnID = idleRows[index]?.turn
        if (turnID === undefined || turnID === null)
          throw new Error(`no idle delivery turn for ${thread.id}`)
        return until(
          `${thread.id} to finish delivery`,
          Date.now() + bound,
          () => completed(thread, turnID) || undefined,
        )
      }),
    )

    const tools = await Promise.all(
      [a, b].map(async (thread, index) => {
        const prompt = marker(`isolation-tool-${index}`)
        const started = toolStarted(home, prompt, 3)
        const running = await turn(thread, prompt)
        await started()
        return running.id
      }),
    )
    const runningRows = await sendPair("isolation-running")
    expect(runningRows.map((row) => row.turn)).toEqual(tools)
    await Promise.all(
      [a, b].map((thread, index) => {
        const turnID = tools[index]
        if (turnID === undefined) throw new Error(`missing tool turn of ${thread.id}`)
        return until(
          `${thread.id} to finish its tool turn`,
          Date.now() + bound,
          () => completed(thread, turnID) || undefined,
        )
      }),
    )

    const call = marker("send")
    const outbound = marker("from-standby")
    plans.set(call, { tool: "envoy_send", args: { session_id: peer, message: outbound } })
    await idle(b, call)
    const envelope = await until(`the peer to receive ${outbound}`, Date.now() + bound, () =>
      received.find((row) => row.message.includes(outbound)),
    )
    expect(envelope.source).toBe(b.id)
    console.log(`peer got ${outbound} from standby thread ${envelope.source}`)

    const who = marker("whoami")
    plans.set(who, { tool: "dispatch", args: { args: ["whoami"] } })
    const response = await idle(a, who)
    const whoami = requests
      .filter((row) => row.turn === response.id)
      .map((row) => toolOutput(row, who))
      .find(Boolean)
    expect(JSON.stringify(whoami)).toContain(a.id)
    expect(JSON.stringify(whoami)).toContain("[exit 0]")

    for (const { id, message } of sent) {
      const observing = [
        ...new Set(requests.filter((row) => row.whole.includes(message)).map((row) => row.thread)),
      ]
      console.log(`${message} in threads ${observing.join(", ")}`)
      expect(observing, message).toEqual([id])
    }
  }),
)

// Thread A's first turn ends and its plugin server publishes an owner entry before B starts, so the
// owner is A's server on every version; both threads are then listed.
async function ownerThenSecondThread(home: Home) {
  const a = await startThread(home)
  const aTurn = await idle(a)
  const aServer = await a.server()
  const directory = codexServersDirectory(home.pluginData, aServer.parent)
  const owner = await until(`an owner entry for thread ${a.id}`, aTurn.at + bound, () =>
    currentOwner(directory),
  )
  console.log(
    `thread A ${a.id}: observed server ${JSON.stringify(aServer)}, observed owner ${JSON.stringify(owner)}`,
  )
  const b = await startThread(home)
  const bTurn = await idle(b)
  await Promise.all([listed(a.id, aTurn.at), listed(b.id, bTurn.at)])
  return { a, aServer, b, directory }
}

scenario("ended", () =>
  viaDaemon(async (home) => {
    const { a, aServer, b, directory } = await ownerThenSecondThread(home)
    expect((await currentOwner(directory))?.pid).toBe(aServer.pid)
    const endedAt = await ended(home, a)
    console.log(`SessionEnd observed for thread ${a.id} at ${endedAt}`)
    await absent(a.id, endedAt, b.id)
    await delivery(b.id, "surviving-owner-takeover")
    const successor = await currentOwner(directory)
    const successorCommand = successor === undefined ? undefined : processCommand(successor.pid)
    console.log(
      `thread B ${b.id}: observed successor PID ${successor?.pid}, command ${successorCommand}`,
    )

    const late = marker("unloaded")
    try {
      await send(a.id, late)
    } catch (error) {
      // A deregistered session can be refused by the listener. Either way, the thread must stay unloaded.
      console.log(String(error))
    }
    const observationEnd = Date.now() + 30_000
    while (Date.now() < observationEnd) {
      expect(
        requests.some((row) => row.whole.includes(late)),
        late,
      ).toBe(false)
      await Bun.sleep(Math.min(100, observationEnd - Date.now()))
    }
    const positive = marker("resume-positive-control")
    await resumeFromCli(home, a.id, positive)
  }),
)

async function checkResume(home: Home, previous: Thread, startedAt: number, other: string) {
  const server = await previous.server()
  const file = sharedCodexRecordFile(home.pluginData, server.parent, previous.id)
  const record = await until(
    `${previous.id} to write a resume record`,
    startedAt + bound,
    async () => {
      const found = await readCodexSessionRecord(file)
      return found?.source === "resume" && Bun.file(file).lastModified >= startedAt
        ? found
        : undefined
    },
  )
  expect(record.session_id).toBe(previous.id)
  console.log(`SessionStart resumed ${record.session_id}, source ${record.source}`)
  await listed(previous.id, startedAt)
  const [a, b] = await Promise.all([
    delivery(previous.id, "resumed-thread"),
    delivery(other, "other-thread"),
  ])
  expect(a.thread).toBe(previous.id)
  expect(b.thread).toBe(other)
  const fromB = [...b.input].reverse().find((item) => item["role"] === "user")
  expect(fromB).toBeDefined()
  const bMessage = /codex-shared-other-thread-[a-f0-9-]+/.exec(JSON.stringify(fromB))?.[0]
  expect(bMessage).toBeDefined()
  expect(
    requests.some((row) => row.thread === previous.id && row.whole.includes(bMessage ?? "")),
  ).toBe(false)
}

scenario("resumed", () =>
  viaDaemon(async (home) => {
    const a = await startThread(home)
    const b = await startThread(home)
    const [firstA, firstB] = await Promise.all([idle(a), idle(b)])
    await Promise.all([listed(a.id, firstA.at), listed(b.id, firstB.at)])
    await absent(a.id, await ended(home, a), b.id)

    const control = await new ControlClient(home).open()
    await until(`thread/resume of ${a.id}`, Date.now() + bound, async () => {
      try {
        const { thread } = await control.call<{ thread: { id: string } }>("thread/resume", {
          threadId: a.id,
        })
        expect(thread.id).toBe(a.id)
        return true
      } catch (error) {
        if (!String(error).includes("is closing")) throw error
        return undefined
      }
    })
    const resumed = { ...a, control }
    const turnA = await idle(resumed)
    await checkResume(home, resumed, turnA.at, b.id)

    await absent(a.id, await ended(home, resumed), b.id)
    const positive = marker("cli-resume")
    const at = await resumeFromCli(home, a.id, positive)
    await checkResume(home, a, at, b.id)
  }),
)

scenario("single-mcp", () =>
  viaDaemon(async (home) => {
    const a = await startThread(home)
    const firstA = await idle(a)
    await listed(a.id, firstA.at)
    const b = await startThread(home)
    const firstB = await idle(b)
    await listed(b.id, firstB.at)
    const appServer = (await a.server()).parent
    expect(launches().filter(({ parent }) => parent === appServer)).toHaveLength(1)

    const endedAt = await ended(home, a)
    await absent(a.id, endedAt, b.id)
    const standbys = launches(true)
    expect(standbys.length, "a standby process started before B's delivery").toBeGreaterThan(0)
    console.log(`standby processes ${standbys.map(({ pid }) => pid).join(", ")} started`)
    const received = await delivery(b.id, "sibling-without-mcp")
    expect(
      received.liveMcp?.filter(({ parent }) => parent === appServer),
      `live plugin MCP children of shared app server ${appServer} at request ${received.number}`,
    ).toEqual([])
    await absent(b.id, await ended(home, b))
    await until(
      "the standby process to exit",
      Date.now() + bound,
      () =>
        launches(true).every(({ pid }) => {
          try {
            return !processCommand(pid).includes("--codex-standby")
          } catch {
            return true
          }
        }) || undefined,
    )
  }),
)

scenario("concurrent-start", () =>
  viaDaemon(async (home) => {
    const a = await startThread(home)
    const b = await startThread(home)
    expect(a.id).not.toBe(b.id)
    const promptAt = Date.now()
    await Promise.all([
      idle(a),
      idle(b),
      listed(a.id, promptAt, home.cwd),
      listed(b.id, promptAt, home.cwd),
    ])
    const [aServer, bServer] = await Promise.all([a.server(), b.server()])
    expect(aServer.parent).toBe(bServer.parent)
    const count = launches().filter(({ parent }) => parent === aServer.parent).length
    console.log(`shared app server ${aServer.parent} started ${count} plugin MCP servers`)

    const sent = [a, b].map(({ id }) => ({ id, message: marker("concurrent-start") }))
    await Promise.all(
      sent.map(async ({ id, message }) => carrying(id, message, await send(id, message))),
    )

    await absent(a.id, await ended(home, a), b.id)
    const surviving = { id: b.id, message: marker("concurrent-start-surviving") }
    sent.push(surviving)
    await carrying(b.id, surviving.message, await send(b.id, surviving.message))
    for (const { id, message } of sent) {
      const observing = [
        ...new Set(requests.filter((row) => row.whole.includes(message)).map((row) => row.thread)),
      ]
      console.log(`${message} in threads ${observing.join(", ")}`)
      expect(observing, message).toEqual([id])
    }
  }),
)

scenario("first-prompt", () =>
  viaDaemon(async (home) => {
    const a = await startThread(home)
    const b = await startThread(home)
    const firstA = await idle(a)
    await listed(a.id, firstA.at)
    const aServer = await a.server()
    const endedAt = await ended(home, a)
    await absent(a.id, endedAt)
    // B's first prompt must not reuse A's MCP server or an earlier standby.
    await until(
      "A's MCP server and all earlier standby processes to exit",
      endedAt + bound,
      () =>
        [aServer, ...launches(true)].every(({ pid }) => {
          try {
            return !processCommand(pid).includes("envoy-channel.js")
          } catch {
            return true
          }
        }) || undefined,
    )
    expect(Date.now() - endedAt, "plugin process shutdown delay in ms").toBeLessThanOrEqual(bound)
    console.log(`A's MCP server and all earlier standbys stopped after ${elapsed(endedAt)} s`)
    expect((await roster()).listener.some(({ session_id }) => session_id === b.id)).toBe(false)

    const firstB = await idle(b)
    await listed(b.id, firstB.at)
    await delivery(b.id, "first-prompt-after-mcp-exit")
    await absent(b.id, await ended(home, b))
  }),
)

// The thread whose first prompt starts the plugin's MCP server may keep no transcript (an ephemeral
// thread or a fork), so it is never recorded or listed. When Codex unloads it and stops that server,
// a recorded thread that is still loaded stays listed and keeps getting its messages.
scenario("ephemeral-first", () =>
  viaDaemon(async (home) => {
    const control = await new ControlClient(home).open()
    const before = launches().length
    const { thread } = await control.call<{ thread: { id: string } }>("thread/start", {
      cwd: home.cwd,
      ephemeral: true,
    })
    const ephemeral: Thread = {
      id: thread.id,
      control,
      server: (deadline = Date.now() + bound) =>
        mcpLaunch(home, before, deadline, `MCP parent for ${thread.id}`),
    }
    await idle(ephemeral)
    const ephemeralServer = await ephemeral.server()
    const a = await startThread(home)
    const firstA = await idle(a)
    await listed(a.id, firstA.at)

    control.close()
    const closedAt = Date.now()
    await until(
      `plugin server ${ephemeralServer.pid} of ephemeral thread ${thread.id} to exit`,
      closedAt + 15_000,
      () => {
        try {
          return processCommand(ephemeralServer.pid).trim() === "" || undefined
        } catch {
          return true
        }
      },
    )
    console.log(
      `plugin server ${ephemeralServer.pid} of ephemeral thread ${thread.id} exited after ${elapsed(closedAt)} s`,
    )
    // A is still loaded, so its rows stay through the bound a deregistration would take. Absence
    // over a window of the real binary has no event to await: the roster is read until it ends.
    const watchEnd = Date.now() + bound
    while (Date.now() < watchEnd) {
      const { listener, agents } = await roster()
      expect(
        listener.filter(({ session_id }) => session_id === a.id),
        `${a.id} rows in GET /v1/sessions ${elapsed(closedAt)} s after the ephemeral thread closed`,
      ).toHaveLength(1)
      expect(
        agents.filter(({ session_id }) => session_id === a.id),
        `${a.id} rows in GET /api/v1/agents ${elapsed(closedAt)} s after the ephemeral thread closed`,
      ).toHaveLength(1)
      await Bun.sleep(Math.min(250, Math.max(0, watchEnd - Date.now())))
    }
    await delivery(a.id, "after-ephemeral-unload")
    const endedAt = await ended(home, a)
    await absent(a.id, endedAt)
    await until(
      "all MCP and standby processes to exit",
      endedAt + bound,
      () =>
        [...launches(), ...launches(true)].every(({ pid }) => {
          try {
            return !processCommand(pid).includes("envoy-channel.js")
          } catch {
            return true
          }
        }) || undefined,
    )
    expect(Date.now() - endedAt, "plugin process shutdown delay in ms").toBeLessThanOrEqual(bound)
    console.log(
      `all MCP and standby processes stopped after ${elapsed(endedAt)} s, before teardown`,
    )
  }),
)

// `codex app-server daemon stop` ends every thread of the shared app server at once. Each thread
// must leave both rosters, and every plugin process, standbys included, must exit before teardown.
// `entries` are the server entries read before the stop. The result says whether any thread was
// still in the listener's GET /v1/sessions when the app server's exit was read.
async function stopAndCheck(
  home: Home,
  appServer: number,
  threads: readonly string[],
  entries: readonly ServerEntryRead[],
) {
  const livePlugins = () => [...livePluginLaunches(), ...livePluginLaunches(true)]
  const named = livePlugins().map((row) => {
    try {
      return { ...row, command: processCommand(row.pid) }
    } catch {
      return { ...row, command: "exited" }
    }
  })
  console.log(`live plugin processes before daemon stop: ${JSON.stringify(named)}`)
  const before = hookCalls().length
  const stop = await stopAppServer(home, appServer)
  // A thread counts as listed at the exit by the listener's GET /v1/sessions alone: Dispatch's
  // GET /api/v1/agents serves a stored copy of it, up to 5 s old, that lags it.
  let listedAtExit = false
  for (const id of threads) {
    const inListener = stop.atExit.listener.some((row) => row.session_id === id)
    const lists = [
      ...(inListener ? ["GET /v1/sessions"] : []),
      ...(stop.atExit.agents.some((row) => row.session_id === id) ? ["GET /api/v1/agents"] : []),
    ]
    if (inListener) listedAtExit = true
    console.log(
      `${id} at the app server's exit: ${lists.length === 0 ? "listed in neither list" : `still listed in ${lists.join(" and ")}`}`,
    )
  }
  try {
    await Promise.all(threads.map((id) => absent(id, stop.exitedAt)))
    await until(
      "every plugin process of the case to exit",
      stop.exitedAt + bound,
      () => livePlugins().length === 0 || undefined,
    )
    expect(Date.now() - stop.exitedAt, "plugin process exit delay in ms").toBeLessThanOrEqual(bound)
    console.log(
      `every plugin process exited ${elapsed(stop.exitedAt)} s after the app server, before teardown`,
    )
  } finally {
    // Which plugin process sent each thread's DELETE, and when, relative to the stop and the exit.
    // A standby with a live entry among those read before the stop is the waiting standby; any
    // other standby had not published by then, and is the late standby.
    const deletes = deleteRows()
    for (const id of threads) {
      const sent = deletes.filter((row) => row.session === id)
      if (sent.length === 0) console.log(`${id}: no plugin process sent a DELETE of its session`)
      for (const { pid, standby, at } of sent) {
        const by = standby
          ? entries.some((entry) => entry.pid === pid && entry.live && entry.standby)
            ? `the waiting standby ${pid} (--codex-standby)`
            : `the late standby ${pid} (--codex-standby)`
          : `plugin server ${pid}`
        const when =
          at < stop.startedAt
            ? `${elapsed(at, stop.startedAt)} s before the stop`
            : at < stop.exitedAt
              ? `an ordinary unload, ${elapsed(at, stop.exitedAt)} s before the exit`
              : `${elapsed(stop.exitedAt, at)} s after the exit`
        console.log(`${id}: DELETE by ${by}, ${when}`)
      }
    }
  }
  const sessionEnds = hookCalls()
    .slice(before)
    .filter(({ event }) => event === "session-end")
  if (sessionEnds.length === 0) console.log("SessionEnd hooks after daemon stop: none")
  for (const { at } of sessionEnds) {
    console.log(
      `SessionEnd hook started at ${at}, ${elapsed(stop.startedAt, at)} s after daemon stop`,
    )
  }
  return { listedAtExit }
}

/** A plugin server's entry in `codex-servers/<app server pid>/`, as the case read it. */
interface ServerEntryRead {
  readonly seq: number
  readonly pid: number
  readonly started: string | null
  /** Its process runs now with the start the entry names; with any start when it names none. */
  readonly live: boolean
  /** The launch log names its pid as a standby. */
  readonly standby: boolean
  /** The launch log names its pid as a plugin server this app server started. */
  readonly pluginServer: boolean
  /** An upper bound of when the entry was in place: `link` and the unlink of the temporary file
   *  it was linked from both set it. */
  readonly ctimeNs: bigint
  readonly mtimeNs: bigint
}

/** A thread's record in `codex-sessions/<app server pid>/`. Its mtime is a lower bound of when it
 *  could be read: the record is written to a temporary file, which is then renamed into place. */
interface ThreadRecordRead {
  readonly thread: string
  readonly mtimeNs: bigint
}

interface ServerRecords {
  readonly entries: readonly ServerEntryRead[]
  /** The mtime of the first thread record; undefined when no thread has a record. */
  readonly firstRecordNs: bigint | undefined
}

const SERVER_ENTRY = /^(\d+)\.json$/

/** A file time in ISO 8601, to the millisecond, followed by the nanoseconds below it. */
function isoNs(ns: bigint) {
  const milliseconds = new Date(Number(ns / 1_000_000n)).toISOString().slice(0, -1)
  return `${milliseconds}${String(ns % 1_000_000n).padStart(6, "0")}Z`
}

const offsetMs = (ns: bigint, from: bigint) => (Number(ns - from) / 1e6).toFixed(3)

/** The entries in `codex-servers/<appServer>/` now, and each numbered file that names no server. */
function serverEntries(
  home: Home,
  appServer: number,
): { entries: ServerEntryRead[]; unreadable: string[] } {
  const directory = codexServersDirectory(home.pluginData, appServer)
  let names: string[]
  try {
    names = readdirSync(directory)
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return { entries: [], unreadable: [] }
    throw error
  }
  const launched = launchRows()
  const entries: ServerEntryRead[] = []
  const unreadable: string[] = []
  for (const name of names) {
    const seq = SERVER_ENTRY.exec(name)?.[1]
    if (seq === undefined) continue
    const path = join(directory, name)
    let text: string
    let times: { ctimeNs: bigint; mtimeNs: bigint }
    try {
      const { ctimeNs, mtimeNs } = statSync(path, { bigint: true })
      times = { ctimeNs, mtimeNs }
      text = readFileSync(path, "utf8")
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") continue // Removed meanwhile.
      throw error
    }
    let fields: { pid?: unknown; started?: unknown }
    try {
      fields = (JSON.parse(text) as typeof fields | null) ?? {}
    } catch {
      fields = {}
    }
    const { pid } = fields
    if (typeof pid !== "number" || !Number.isInteger(pid) || pid <= 0) {
      unreadable.push(`${name} ${JSON.stringify(text)}`)
      continue
    }
    const started = typeof fields.started === "string" ? fields.started : null
    const running = teardownProcess(pid)
    entries.push({
      seq: Number(seq),
      pid,
      started,
      live: started === null ? running !== undefined : running?.started === started,
      standby: launched.some((launch) => launch.standby && launch.pid === pid),
      pluginServer: launched.some(
        (launch) => !launch.standby && launch.pid === pid && launch.parent === appServer,
      ),
      ...times,
    })
  }
  entries.sort((a, b) => a.seq - b.seq)
  return { entries, unreadable }
}

/** Reads, before the stop, the server entries of app server `appServer` and the records of
 *  `threads`, each with the time it was written, and prints one line for each. */
function serverRecords(home: Home, appServer: number, threads: readonly string[]): ServerRecords {
  const { entries, unreadable } = serverEntries(home, appServer)
  const records: ThreadRecordRead[] = []
  const missing: string[] = []
  let firstRecordNs: bigint | undefined
  for (const thread of threads) {
    const file = sharedCodexRecordFile(home.pluginData, appServer, thread)
    let mtimeNs: bigint
    try {
      mtimeNs = statSync(file, { bigint: true }).mtimeNs
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error
      missing.push(thread)
      continue
    }
    records.push({ thread, mtimeNs })
    if (firstRecordNs === undefined || mtimeNs < firstRecordNs) firstRecordNs = mtimeNs
  }
  const first = firstRecordNs
  const from = (ns: bigint) =>
    first === undefined
      ? "no thread record to measure from"
      : `${offsetMs(ns, first)} ms from the first thread record`
  console.log(
    `before daemon stop: ${entries.length} server entries in codex-servers/${appServer}/, ` +
      `${records.length} thread records in codex-sessions/${appServer}/`,
  )
  for (const entry of entries) {
    const launch = entry.standby
      ? "a standby"
      : entry.pluginServer
        ? `a plugin server of app server ${appServer}`
        : "no launch of this app server"
    console.log(
      `server entry ${entry.seq}.json: pid ${entry.pid}, started ${entry.started}, ` +
        `${entry.live ? "live" : "not live"}, ${launch}, mtime ${isoNs(entry.mtimeNs)}, ` +
        `placed by ctime ${isoNs(entry.ctimeNs)}, ${from(entry.ctimeNs)}`,
    )
  }
  for (const name of unreadable) console.log(`server entry ${name}: names no server`)
  for (const { thread, mtimeNs } of records) {
    console.log(
      `thread record ${thread}.json: written by mtime ${isoNs(mtimeNs)}, ${from(mtimeNs)}`,
    )
  }
  for (const thread of missing) console.log(`thread record ${thread}.json: none`)
  return { entries, firstRecordNs }
}

// The Together order is confirmed from the published entries, not from which processes run: the
// owner first looks for a standby when it reads the first thread record, and that look
// (`hasSeparateStandby`) reads the entries in `codex-servers/<app server pid>/`. So the order
// holds when two live plugin servers of this app server had their entries in place before the
// first thread record was written: each entry's ctime is before that record's mtime.
// A standby is never one of the two; a plugin may start a separate standby after that boundary.
// On 0.164.0 to 0.171.0 the two must be each thread's own plugin server, which `threadServers`
// names; on 0.172.0, 0.173.0 and 0.174.0 the case cannot tie a server to a thread.
function togetherConfirmed(
  read: ServerRecords,
  appServer: number,
  threadServers?: readonly [number, number],
): { readonly confirmed: boolean; readonly reason: string } {
  const { firstRecordNs } = read
  if (firstRecordNs === undefined) {
    return {
      confirmed: false,
      reason: `no thread record of the case in codex-sessions/${appServer}/`,
    }
  }
  const inPlace = read.entries.filter(
    (entry) => entry.pluginServer && !entry.standby && entry.live && entry.ctimeNs < firstRecordNs,
  )
  const pids = [...new Set(inPlace.map(({ pid }) => pid))]
  const entries = inPlace.map(({ seq, pid }) => `${seq}.json of pid ${pid}`).join(", ")
  const before = `before the first thread record, written at ${isoNs(firstRecordNs)}`
  if (threadServers !== undefined) {
    const [aPid, bPid] = threadServers
    if (aPid === bPid) {
      return { confirmed: false, reason: `threads A and B name one plugin server, pid ${aPid}` }
    }
    const missing = threadServers.filter((pid) => !pids.includes(pid)).join(" and ")
    if (missing !== "") {
      return { confirmed: false, reason: `thread server ${missing} had no live entry ${before}` }
    }
    return {
      confirmed: true,
      reason: `thread servers ${aPid} (A) and ${bPid} (B) had live entries ${before}: ${entries}`,
    }
  }
  if (pids.length < 2) {
    return {
      confirmed: false,
      reason: `only ${pids.length} plugin servers had live entries ${before}`,
    }
  }
  return {
    confirmed: true,
    reason: `plugin servers of app server ${appServer} had live entries ${before}: ${entries}`,
  }
}

// The Together order: B starts before A's first prompt, and both first prompts go at the same
// moment. On 0.164.0 to 0.171.0 each thread starts its own plugin server at `thread/start`, and the
// case waits for both servers' entries before the prompts; on 0.172.0, 0.173.0 and 0.174.0 no
// plugin server need start before a first prompt.
async function togetherThreads(home: Home) {
  const a = await startThread(home)
  const b = await startThread(home)
  let threadServers: readonly [number, number] | undefined
  if (!sharedMcp) {
    const aServer = await a.server()
    const servers = [aServer.pid, (await b.server()).pid] as const
    threadServers = servers
    const published = () => {
      const { entries } = serverEntries(home, aServer.parent)
      return servers.every((pid) => entries.some((entry) => entry.pid === pid && entry.live))
    }
    // Real plugin servers write these files, so the wait polls them. Past the bound the prompts go
    // all the same: the order check reads what was in place.
    const waitedAt = Date.now()
    let both = published()
    while (!both && Date.now() < waitedAt + bound) {
      await Bun.sleep(75)
      both = published()
    }
    const which = `thread servers ${servers.join(" and ")}`
    console.log(
      both
        ? `live entries of ${which} after ${elapsed(waitedAt)} s`
        : `no live entries of both ${which} after ${elapsed(waitedAt)} s; prompting all the same`,
    )
  }
  const [aTurn, bTurn] = await Promise.all([idle(a), idle(b)])
  await Promise.all([listed(a.id, aTurn.at), listed(b.id, bTurn.at)])
  const appServer = (await a.server()).parent
  expect((await b.server()).parent, `the shared app server of thread B ${b.id}`).toBe(appServer)
  return { a, b, appServer, threadServers }
}

// A Held run drives the late standby's cleanup only when a row was still listed at the exit, in
// the listener's GET /v1/sessions (Dispatch's list is a copy that lags it). On every version one
// with no row listed then reads UNKNOWN: a SessionEnd hook starts before the app server exits, so
// the ordinary unload may remove every row first.
function heldUnknown(listedAtExit: boolean): Unknown[] {
  if (!held || listedAtExit) return []
  return [
    {
      marker: "CODEX_SHARED_HELD_UNKNOWN",
      reason: "every row had left before the app server's exit, so no late standby deleted one",
    },
  ]
}

// After the owner: B starts only after A's first turn has ended and an owner entry is published.
async function stoppedAfterOwner(home: Home) {
  const { a, aServer, b } = await ownerThenSecondThread(home)
  const { entries } = serverRecords(home, aServer.parent, [a.id, b.id])
  const { listedAtExit } = await stopAndCheck(home, aServer.parent, [a.id, b.id], entries)
  return heldUnknown(listedAtExit)
}

// Together: the order is read before the stop, but the stop and its check always run, so a row
// left after the stop fails the run whatever the order. A run that passed but could not confirm
// its order reads UNKNOWN (CODEX_SHARED_ORDER_UNKNOWN), and the check attempts it again.
async function stoppedTogether(home: Home) {
  const { a, b, appServer, threadServers } = await togetherThreads(home)
  const read = serverRecords(home, appServer, [a.id, b.id])
  const order = togetherConfirmed(read, appServer, threadServers)
  console.log(`Together order ${order.confirmed ? "confirmed" : "not confirmed"}: ${order.reason}`)
  const { listedAtExit } = await stopAndCheck(home, appServer, [a.id, b.id], read.entries)
  const unknown: Unknown[] = order.confirmed
    ? []
    : [
        {
          marker: "CODEX_SHARED_ORDER_UNKNOWN",
          reason: `the Together order was not confirmed: ${order.reason}`,
        },
      ]
  return [...unknown, ...heldUnknown(listedAtExit)]
}

scenario("stopped", () => viaDaemon(stoppedAfterOwner))
scenario("stopped-together", () => viaDaemon(stoppedTogether))
scenario("stopped-held", () => viaDaemon(stoppedAfterOwner))
scenario("stopped-together-held", () => viaDaemon(stoppedTogether))

async function screen(home: Home, target: string) {
  const result = await command(
    ["tmux", "-S", home.tmux, "capture-pane", "-p", "-J", "-t", target],
    home,
  )
  if (result.code !== 0) throw new Error(`Codex terminal ${target} closed: ${result.stderr}`)
  return result.stdout
}

async function keys(home: Home, target: string, ...key: string[]) {
  await checked(["tmux", "-S", home.tmux, "send-keys", "-t", target, ...key], home)
}

async function composer(home: Home, target: string) {
  const [cursor, row] = (
    await checked(
      [
        "tmux",
        "-S",
        home.tmux,
        "display-message",
        "-p",
        "-t",
        target,
        "#{cursor_flag} #{cursor_y}",
      ],
      home,
    )
  )
    .trim()
    .split(" ")
  if (cursor !== "1" || row === undefined) return undefined
  const line = await checked(
    ["tmux", "-S", home.tmux, "capture-pane", "-p", "-t", target, "-S", row, "-E", row],
    home,
  )
  // The split Command Center of 0.174.0 draws the composer right of a `│` divider.
  const match = /^(?:.*│)?[ \t]*›(?:[ \t](.*))?$/.exec(line.trimEnd())
  return match === null ? undefined : (match[1] ?? "")
}

async function choose(
  home: Home,
  target: string,
  caption: string,
  choice: string,
  deadline: number,
) {
  let sent: { current: string; at: number } | undefined
  await until(`${caption} to accept "${choice}"`, deadline, async () => {
    const pane = await screen(home, target)
    if (!pane.includes(caption)) return true
    const entries = pane.split("\n").map((line) => /([› ]?)\s+(\d+)\. (.+)/.exec(line))
    const current = entries.find((entry) => entry?.[1] === "›")?.[2]
    const goal = entries.find((entry) => entry?.[3]?.includes(choice))?.[2]
    if (current === undefined || goal === undefined) return undefined
    if (sent?.current === current && Date.now() - sent.at < 750) return undefined
    await keys(
      home,
      target,
      current === goal ? "Enter" : Number(current) < Number(goal) ? "Down" : "Up",
    )
    sent = { current, at: Date.now() }
    return undefined
  })
}

async function terminal(home: Home, label: string, args: string[], prompt: string, agents = false) {
  const before = launches().length
  const beforeHooks = hookCalls().length
  const target = `codex:${label}`
  const newServer =
    (await command(["tmux", "-S", home.tmux, "has-session", "-t", "codex"], home)).code !== 0
  await checked(
    [
      "tmux",
      "-S",
      home.tmux,
      "-f",
      "/dev/null",
      ...(newServer
        ? ["new-session", "-d", "-s", "codex", "-x", "200", "-y", "50"]
        : ["new-window", "-d", "-t", "codex"]),
      "-n",
      label,
      "-c",
      home.cwd,
      home.codex,
      ...args,
      ...(agents ? [] : [prompt]),
    ],
    home,
  )

  const deadline = Date.now() + 40_000
  let screenText = ""
  let newAgentAt = 0
  let pasted = false
  let typedAt: number | undefined
  const row = await until(`first model request of ${label}`, deadline, async () => {
    const observed = requests.find(
      (request) => request.whole.includes(prompt) && request.thread !== null,
    )
    if (observed !== undefined) return observed
    screenText = await screen(home, target)
    const menu = [
      ["Trust this folder?", "Trust and continue"],
      ["Hooks need review", "Trust all and continue"],
      ["Meet GPT-6 Sol", "Use existing model"],
    ].find(([caption]) => caption !== undefined && screenText.includes(caption))
    if (menu?.[0] && menu[1]) {
      await choose(home, target, menu[0], menu[1], deadline)
    } else if (
      agents &&
      !pasted &&
      (/\bn\s+new\b/i.test(screenText) || (newAgentAt === 0 && /Command Center/.test(screenText)))
    ) {
      // Press `n` while the overview's footer shows `n new`, and once on the Command Center of
      // 0.174.0, whose wide split view cuts its footer before that hint.
      if (Date.now() - newAgentAt > 750) {
        await keys(home, target, "n")
        newAgentAt = Date.now()
      }
    } else if (
      agents &&
      typedAt === undefined &&
      !/model:\s+loading/.test(screenText) &&
      screenText.includes("standin-model")
    ) {
      const text = await composer(home, target)
      if (!pasted && (text === "" || text?.startsWith("Ask Codex"))) {
        // Paste one input event only after the conversation composer owns the visible cursor.
        await checked(
          [
            "tmux",
            "-S",
            home.tmux,
            "set-buffer",
            "-b",
            target,
            prompt,
            ";",
            "paste-buffer",
            "-d",
            "-p",
            "-b",
            target,
            "-t",
            target,
          ],
          home,
        )
        pasted = true
      } else if (pasted && text === prompt) {
        // A complete composer echo, not a delay, proves that Enter can submit the whole prompt.
        typedAt = Date.now()
        await keys(home, target, "Enter")
      }
    }
    return undefined
  }).catch((cause: unknown) => {
    const visible = screenText
      .split("\n")
      .map((line) => line.trimEnd())
      .filter(Boolean)
    throw new Error(`Codex ${label} did not start a turn. Screen:\n${visible.join("\n")}`, {
      cause,
    })
  })
  const at =
    typedAt ??
    hookCalls()
      .slice(beforeHooks)
      .find((hook) => hook.event === "session-start")?.at
  if (at === undefined) throw new Error(`Codex did not run SessionStart for ${label}`)
  const launched = await mcpLaunch(home, before, at + bound, `MCP process for ${label}`)
  if (row.thread === null) throw new Error(`Codex did not name the thread for ${label}`)
  return { target, launched, at, id: row.thread }
}

scenario("terminals", async () => {
  if (codex === undefined) throw new Error("set LEGION_TEST_CODEX_SHARED_BINARY")
  const shared = await makeHome("terminal", codex, false)
  const embedded = await makeHome("embedded", codex, false)
  const embeddedArgs = ["agents", "--no-daemon"]
  if (legacyCli) {
    const result = await command([embedded.codex, ...embeddedArgs], embedded)
    console.log(
      `agents-embedded: codex ${embeddedArgs.join(" ")} exited ${result.code}\n${result.stdout}${result.stderr}`,
    )
    expect(result.code).toBe(1)
    expect(result.stderr).toContain(
      "ERROR: --no-daemon cannot be used with codex agents. The agents overview requires a shared server. Use codex --no-daemon to work without it.",
    )
  }
  const rows = [
    { home: shared, label: "plain-a", args: [], agents: false, parent: "--managed-daemon" },
    { home: shared, label: "plain-b", args: [], agents: false, parent: "--managed-daemon" },
    { home: shared, label: "agents", args: ["agents"], agents: true, parent: "--managed-daemon" },
    {
      home: embedded,
      label: "agents-embedded",
      args: embeddedArgs,
      agents: true,
      parent: "agents --no-daemon",
    },
  ]
  const ids = new Set()
  const sharedParents = new Set()
  for (const { home, label, args, agents, parent } of rows) {
    if (legacyCli && home === embedded) continue
    const opened = await terminal(home, label, args, marker(label), agents)
    const commandLine = processCommand(opened.launched.parent)
    expect(commandLine).toContain(parent)
    await listed(opened.id, opened.at)
    await delivery(opened.id, label)
    ids.add(opened.id)
    if (home === shared) sharedParents.add(opened.launched.parent)
    console.log(`${label} ran under "${commandLine}" as thread ${opened.id}`)
    console.log(`${label} served by ${exeVersion(opened.launched.parentExe)}`)
  }
  expect(ids.size).toBe(rows.length - (legacyCli ? 1 : 0))
  expect(sharedParents.size).toBe(1)
})

scenario("own-process", async () => {
  if (codex === undefined || oldCodex === undefined || oldCodexVersion === undefined)
    throw new Error("set both Codex binaries")
  const rows = [
    {
      label: "exec",
      args: ["exec", "--skip-git-repo-check", "--dangerously-bypass-hook-trust"],
      binary: codex,
      version: codexVersion,
    },
    { label: "own-daemon", args: ["--no-daemon"], binary: codex, version: codexVersion },
    {
      label: "own-bypass",
      args: ["--dangerously-bypass-hook-trust"],
      binary: codex,
      version: codexVersion,
    },
    { label: "own-old", args: [], binary: oldCodex, version: oldCodexVersion },
  ]
  // A row that a version other than its own binary's served counts for no version. Its marker is
  // printed as soon as the row finds its plugin server, so a later failure cannot lose it.
  const unknown: Unknown[] = []
  for (const { label, args, binary, version } of rows) {
    console.log(`${label} runs ${version}`)
    const exec = label === "exec"
    const home = await makeHome(label, binary, true)
    const prompt = marker(label)
    const started = toolStarted(home, prompt, 4, true)
    const before = launches().length
    const at = Date.now()
    const process = exec ? spawn([binary, ...args, prompt], home) : undefined
    const opened = process === undefined ? await terminal(home, label, args, prompt) : undefined
    const launched = await until(`MCP process for ${label}`, at + bound, () => launches()[before])
    const served = exeVersion(launched.parentExe)
    console.log(`${label} served by ${served}`)
    if (served !== version) {
      const reason = `row ${label} was served by ${served}, not by its own binary's ${version}`
      console.error(`${VERSION_UNKNOWN}: ${reason}`)
      unknown.push({ marker: VERSION_UNKNOWN, reason })
    }
    const commandLine = processCommand(launched.parent)
    expect(commandLine).not.toContain("app-server")
    const record = await until(`SessionStart record for ${label}`, at + bound, () =>
      readCodexSessionRecord(codexSessionRecordFile(home.pluginData, launched.parent)),
    )
    if (opened !== undefined) expect(opened.id).toBe(record.session_id)
    await started()
    const running = requests.find(
      (request) => request.thread === record.session_id && request.whole.includes(prompt),
    )
    if (running === undefined || running.turn === null)
      throw new Error(`Codex did not name the tool turn for ${label}`)
    const listing = listed(record.session_id, opened?.at ?? at)
    const row = await delivery(record.session_id, label)
    await listing
    expect(row.turn, `${label} delivery turn after request ${running.number}`).toBe(running.turn)
    const next = requests.find(
      (request) =>
        request.thread === record.session_id &&
        request.turn === running.turn &&
        toolOutput(request, prompt) !== undefined,
    )
    expect(next?.number, `${label} next request after the sleep-4 tool call`).toBe(row.number)
    expect(JSON.stringify(toolOutput(row, prompt))).toContain(`finished-${prompt}`)
    if (process !== undefined) {
      expect(await process.exited).toBe(0)
    } else if (opened !== undefined) {
      await checked(["tmux", "-S", home.tmux, "kill-window", "-t", opened.target], home)
    }
    await absent(record.session_id, Date.now())
    console.log(`${label} ran under "${commandLine}" as thread ${record.session_id}`)
  }
  return unknown
})

describe("the Envoy plugin on the real Codex binary", () => {
  if (enabled) {
    beforeAll(setup, setupBound)
    afterAll(async () => {
      for (const socket of sockets) socket.close()
      for (const { server } of controls.values()) server.close()
      const failures: unknown[] = []
      const spawned = [...children]
      for (const child of spawned) {
        try {
          child.kill("SIGTERM")
        } catch (error) {
          failures.push(error)
        }
      }
      for (const home of homes) {
        try {
          if (existsSync(home.tmux)) await command(["tmux", "-S", home.tmux, "kill-server"], home)
          if (existsSync(join(home.codexHome, "app-server-control"))) await stopDaemon(home)
        } catch (error) {
          failures.push(error)
        }
        try {
          // Native daemon stop leaves its updater running. Its PID record belongs to this home. A
          // missing record, or one whose process has ended, reads `none`; a record that cannot be
          // read or parsed fails cleanup.
          const recordFile = join(home.codexHome, "app-server-daemon", "daemon-updater.pid")
          let record: { pid: number } | undefined
          try {
            record = JSON.parse(readFileSync(recordFile, "utf8")) as { pid: number }
          } catch (error) {
            if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error
          }
          const updater = record === undefined ? undefined : teardownProcess(record.pid)
          if (updater === undefined) {
            console.log(`CODEX_SHARED_UPDATER none in CODEX_HOME ${home.codexHome}`)
          } else {
            if (
              updater.codexHome !== home.codexHome ||
              basename(updater.argv[0] ?? "") !== "codex" ||
              updater.argv[1] !== "app-server" ||
              updater.argv[2] !== "daemon" ||
              updater.argv[3] !== "pid-update-loop"
            ) {
              throw new Error(`unrecognized native updater PID ${updater.pid}`)
            }
            await stopTeardownProcess(updater)
            console.log(`CODEX_SHARED_UPDATER ${updater.pid} in CODEX_HOME ${home.codexHome}`)
          }
        } catch (error) {
          failures.push(error)
        }
      }
      await Promise.all(
        spawned.map(async (child) => {
          try {
            if (child.exitCode === null && child.signalCode === null) {
              console.error(`native cleanup: SIGKILL test-owned subprocess PID ${child.pid}`)
              child.kill("SIGKILL")
            }
            if (!(await teardownFinished(child.exited, 5_000))) {
              throw new Error(`test-owned subprocess PID ${child.pid} did not exit after SIGKILL`)
            }
          } catch (error) {
            failures.push(error)
          }
        }),
      )
      for (const stop of [
        () => model?.stop(true),
        () => bus?.close(),
        () => dispatch?.stop(),
        () => envoy?.stop(),
      ]) {
        try {
          await stop()
        } catch (error) {
          failures.push(error)
        }
      }
      if (failures.length > 0) throw new AggregateError(failures, "native process cleanup failed")
    }, 60_000)
  }
  for (const { name, run } of scenarios) {
    test.skipIf(!enabled || activeCase !== name)(
      name,
      async () => {
        // Set once the run's served-by lines are printed, so its failure path never prints them a
        // second time.
        let servedPrinted = false
        try {
          const unknown: Unknown[] = [...((await run()) ?? [])]
          // Close model intake and join every callback before the case can pass.
          await model?.stop()
          await Promise.all(pendingModelRequests)
          if (modelFailure !== undefined) throw modelFailure
          if (titleRequests.length > 0 || ephemeralThreads.size > 0) {
            await observeCaseThreads()
            await roster()
          }
          // One read of the launch log for both, so a pass with no served-by line cannot escape.
          const started = launches()
          const why = printServedBy(started) ?? noPluginServer(started)
          servedPrinted = true
          if (why !== undefined) unknown.push({ marker: VERSION_UNKNOWN, reason: why })
          // Only a run that passed every check reads UNKNOWN by these, no plugin server among them:
          // a failure stands, unless another or an unreadable version served it (below).
          for (const { marker, reason } of unknown) console.error(`${marker}: ${reason}`)
          if (unknown.length > 0) {
            throw new Error(
              `this run is UNKNOWN: ${unknown.map(({ reason }) => reason).join("; ")}`,
            )
          }
        } catch (error) {
          if (!servedPrinted) {
            // A failure that another or an unreadable version served counts for no version, as a
            // pass does: the check reads it as UNKNOWN. A failure with no plugin server stands,
            // since no other version is in evidence, so this asks printServedBy alone.
            try {
              const why = printServedBy()
              if (why !== undefined) console.error(`${VERSION_UNKNOWN}: ${why}`)
            } catch (cause) {
              console.error(
                `${VERSION_UNKNOWN}: which versions served the plugin servers is unknown: ${String(cause)}`,
              )
            }
          }
          const rows = await roster().catch((cause: unknown) => ({ error: String(cause) }))
          console.error(`rosters: ${JSON.stringify(rows)}`)
          for (const log of [serverLog, hookErrors]) {
            if (existsSync(log)) {
              console.error(readFileSync(log, "utf8").split("\n").slice(-15).join("\n"))
            }
          }
          for (const home of homes) {
            if (existsSync(home.pluginData)) {
              const state = [...new Bun.Glob("codex-sessions/**/*").scanSync(home.pluginData)]
              console.error(`Codex hook records in ${home.codexHome}: ${state.join(", ")}`)
            }
            const log = join(home.codexHome, "app-server-daemon", "daemon.stderr.log")
            if (!existsSync(log)) continue
            const lines = readFileSync(log, "utf8").trim().split("\n")
            for (const line of lines
              .filter((text) => /envoy-channel|hook|ERROR/.test(text))
              .slice(-12)) {
              console.error(line)
            }
          }
          const observed = requests.map(({ number, thread, turn }) => ({ number, thread, turn }))
          console.error(`model requests: ${JSON.stringify(observed)}`)
          throw error
        }
      },
      180_000,
    )
  }
})

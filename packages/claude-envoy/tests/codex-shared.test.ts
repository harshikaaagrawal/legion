// The Codex plugin under Codex's shared app server, which runs one session per thread in a single
// `codex app-server` process (plain `codex` on Codex 0.170.0 and 0.171.0, and `codex agents`).
//
// A shell whose arguments name `app-server` stands in for that process: the plugin tells it apart
// by its command line (`sharedAppServer`). The plugin's hook and its MCP servers run as that
// shell's children, as Codex runs them as the app server's, with a stand-in listener, a stand-in
// NATS hub and a stand-in `codex` binary that writes each `codex queue` it is asked for to a file.
// The thread records are written where the hook writes them, `codex-sessions/<app server pid>/
// <thread id>.json`, and the hook's own rows run the hook itself.
import { afterEach, describe, expect, setDefaultTimeout, test } from "bun:test"
import {
  appendFileSync,
  chmodSync,
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  writeFileSync,
} from "node:fs"
import { join, resolve } from "node:path"
import { legacyAgentSubject } from "@legion/contracts"
import { deliverSubject } from "@legion/envoy-client/consumer-delivery"
import { consumerDelivery } from "@legion/envoy-client/test/subscribe-answer"
import { temporaryDirectories } from "@legion/test-fixtures/temporary-directories"
import type { Subprocess } from "bun"
import { z } from "zod"
import { codexInboxDirectory } from "../src/codex/codex-inbox"
import {
  acceptingCodexOwner,
  codexServersDirectory,
  registerServer,
  unregisterServer,
} from "../src/codex/codex-owner"
import {
  markSharedCodexThreadEnded,
  readSharedCodexState,
  recordSharedCodexRegistration,
  sharedCodexMutationDirectory,
  sharedCodexRecordFile,
  writeSharedCodexRecord,
} from "../src/codex/codex-session-record"
import { codexStandbyLogFile } from "../src/codex/codex-standby"
import { callSharedCodexTool } from "../src/codex/codex-tool-link"
import { processStarted } from "../src/session-identity"
import { waitFor } from "./channel-session-harness"
import { FakeNatsServer } from "./fake-nats-server"
import { PROCESS_WAIT_MS, ROW_TIMEOUT_MS } from "./reopen-server"
import { NO_TRANSPILER_CACHE } from "./transpiler-cache"

// Each row runs whole server processes, which a loaded machine starts and runs slowly; every wait
// ends the moment its fact holds, and its bound only names a step that is stuck.
setDefaultTimeout(ROW_TIMEOUT_MS)

const channelEntry = resolve(import.meta.dir, "..", "bin", "envoy-channel.ts")
const hookEntry = resolve(import.meta.dir, "..", "hooks", "codex-hook.ts")
const makeDirectory = temporaryDirectories("codex-shared")

/** Two Codex thread ids, in the shape Codex gives one, whose short ids differ. */
const A = "019a0f3c-5b1e-7d2a-9c4f-0b1d2e3f4a5b"
const B = "019b7e21-6c2f-7e3b-8d5a-1c2e3f4a5b6c"

/** A plugin server's entry among the app server's servers (`../src/codex/codex-owner`). */
const ServerEntry = z.object({ pid: z.number() })

const stops: (() => Promise<void>)[] = []
afterEach(async () => {
  for (const stop of stops.splice(0).reverse()) await stop()
}, 60_000)

/** One registration the listener was sent. */
interface Registration {
  readonly session: string
  readonly title: string
  readonly dir: string
  readonly plugin: string
  readonly instance: string | undefined
}

/** One deregistration the listener was sent. */
interface Deregistration {
  readonly session: string
  readonly instance: string | null
}

/** The pids of the processes whose parent is `parent`, from /proc. */
function childrenOf(parent: number): number[] {
  return readdirSync("/proc").flatMap((name) => {
    if (!/^\d+$/.test(name)) return []
    try {
      const stat = readFileSync(`/proc/${name}/stat`, "utf8")
      const ppid = Number(stat.slice(stat.lastIndexOf(")") + 2).split(" ")[1])
      return ppid === parent ? [Number(name)] : []
    } catch {
      return []
    }
  })
}

/** Whether process `pid` is a separate standby (`--codex-standby`), from its command line. */
function isSeparateStandby(pid: number): boolean {
  try {
    return readFileSync(`/proc/${pid}/cmdline`, "utf8").split("\0").includes("--codex-standby")
  } catch {
    return false
  }
}

/**
 * The stand-in shared app server, running `servers` plugin MCP servers as its children, each
 * reading the shell's standard input as Codex keeps each server's MCP pipe open, against a stand-in
 * listener and NATS hub.
 */
async function startSharedAppServer(
  servers: number,
  options: {
    readonly standby?: boolean
    readonly beforeDeregister?: (session: string) => Promise<void>
    /** A module each plugin server preloads (`bun --preload`). */
    readonly preload?: string
  } = {},
) {
  const root = makeDirectory()
  const state = join(root, "state")
  mkdirSync(state, { recursive: true })
  const hub = new FakeNatsServer()
  const registrations: Registration[] = []
  const deregistrations: Deregistration[] = []
  const listener = Bun.serve({
    port: 0,
    fetch: async (request) => {
      const url = new URL(request.url)
      if (request.method === "POST" && url.pathname === "/v1/interests/subscribe") {
        const body = (await request.json()) as {
          session_id: string
          topics: string[]
          title: string
          dir: string
          plugin: string
          client_instance_id?: string
        }
        registrations.push({
          dir: body.dir,
          instance: body.client_instance_id,
          plugin: body.plugin,
          session: body.session_id,
          title: body.title,
        })
        return Response.json({
          session_id: body.session_id,
          machine_id: "test",
          dir: body.dir,
          topics: body.topics,
          delivery: consumerDelivery(body.session_id),
        })
      }
      if (request.method === "DELETE" && url.pathname.startsWith("/v1/sessions/")) {
        const session = decodeURIComponent(url.pathname.slice("/v1/sessions/".length))
        deregistrations.push({
          instance: url.searchParams.get("client_instance_id"),
          session,
        })
        await options.beforeDeregister?.(session)
        return new Response(null, { status: 200 })
      }
      return Response.json({ error: "not found" }, { status: 404 })
    },
  })
  // The stand-in `codex`: each call's arguments, NUL-separated, then an end line.
  const queuedLog = join(root, "queued.log")
  const codex = join(root, "codex")
  writeFileSync(
    codex,
    `#!/bin/sh\n{ for arg in "$@"; do printf '%s\\0' "$arg"; done; printf '\\n--end--\\n'; } >> '${queuedLog}'\n`,
  )
  chmodSync(codex, 0o755)
  const env = {
    PATH: process.env["PATH"] ?? "",
    HOME: root,
    ENVOY_NATS_URL: hub.url,
    ENVOY_URL: `http://127.0.0.1:${listener.port}`,
    PLUGIN_DATA: state,
    XDG_RUNTIME_DIR: root,
    // One process serves every thread, so its environment's title names none of them.
    ENVOY_SESSION_TITLE: "the shared app server's own title",
    TMUX: "/tmp/tmux-test/default,1,0",
    TMUX_PANE: "%999",
    ...NO_TRANSPILER_CACHE,
  }
  // `sh -c <script> app-server …`: the arguments after the script start with `app-server`, which
  // is what names Codex's shared app server. `exec 3<&0` keeps the shell's standard input for the
  // servers, since a background job's own is /dev/null. `$4` names a module each server preloads.
  const app = Bun.spawn(
    [
      "sh",
      "-c",
      options.standby === true
        ? 'read -r started; "$2" "$3" --codex-standby "$$" "$started" & read -r _; wait'
        : // biome-ignore lint/suspicious/noTemplateCurlyInString: `${4:+…}` is the shell's parameter expansion, not a template.
          'exec 3<&0; i=0; while [ "$i" -lt "$1" ]; do "$2" ${4:+--preload "$4"} "$3" --host codex <&3 & i=$((i + 1)); done; wait',
      "app-server",
      String(servers),
      process.execPath,
      channelEntry,
      options.preload ?? "",
    ],
    {
      cwd: state,
      env,
      stdin: "pipe",
      stdout: "ignore",
      stderr: "pipe",
    },
  )
  let stderr = ""
  void (async () => {
    for await (const chunk of app.stderr.pipeThrough(new TextDecoderStream())) stderr += chunk
  })()
  const started = processStarted(app.pid)
  if (started === undefined) throw new Error("the stand-in app server's start cannot be read")
  const threads = join(state, "codex-sessions", String(app.pid))
  const serversDirectory = join(state, "codex-servers", String(app.pid))
  stops.push(async () => {
    app.stdin.end()
    const exited = await Promise.race([app.exited.then(() => true), Bun.sleep(10_000)])
    if (exited !== true) {
      for (const child of childrenOf(app.pid)) process.kill(child, "SIGKILL")
      app.kill("SIGKILL")
      await app.exited
    }
    listener.stop(true)
    await hub.stop()
  })

  /** Records thread `thread`, working in a directory named `directory`, as `SessionStart` does. */
  const generations = new Map<string, string>()
  const record = async (
    thread: string,
    directory: string,
    source = "startup",
    transcriptPath: string | null = null,
  ): Promise<void> => {
    const cwd = join(root, directory)
    mkdirSync(cwd, { recursive: true })
    const generation = crypto.randomUUID()
    generations.set(thread, generation)
    await writeSharedCodexRecord(join(threads, `${thread}.json`), {
      generation,
      codex_executable: codex,
      codex_home: join(root, "codex-home"),
      codex_started: started,
      cwd,
      session_id: thread,
      source,
      transcript_path: transcriptPath,
    })
  }
  /** Leaves thread `thread`'s ended marker for its load, as `SessionEnd` does when Codex unloads it. */
  const end = (thread: string): Promise<void> =>
    markSharedCodexThreadEnded(join(threads, `${thread}.json`), generations.get(thread) ?? "")
  /** Loads thread `thread` again, as `SessionStart` with `source: "resume"` does: a new load. */
  const load = (thread: string, directory: string): Promise<void> =>
    record(thread, directory, "resume")
  /** A registration a previous owner left, for the successor's client-instance guarded cleanup. */
  const leaveRegistration = (thread: string, instance: string): Promise<void> =>
    recordSharedCodexRegistration(
      join(threads, `${thread}.json`),
      generations.get(thread) ?? "",
      instance,
    )
  /** Each `codex queue` call's arguments. */
  const queued = (): string[][] => {
    let text = ""
    try {
      text = readFileSync(queuedLog, "utf8")
    } catch {
      return []
    }
    return text
      .split("\n--end--\n")
      .filter((call) => call !== "")
      .map((call) => call.split("\0").slice(0, -1))
  }
  /** The pids of the plugin servers in their order of publication: the first is the owner. */
  const serversInOrder = (): number[] => {
    let names: string[] = []
    try {
      names = readdirSync(serversDirectory).filter((name) => /^\d+\.json$/.test(name))
    } catch {
      return []
    }
    return names
      .sort((a, b) => Number.parseInt(a, 10) - Number.parseInt(b, 10))
      .flatMap((name) => {
        try {
          return [
            ServerEntry.parse(JSON.parse(readFileSync(join(serversDirectory, name), "utf8"))).pid,
          ]
        } catch {
          return []
        }
      })
  }
  const describeState = (): string =>
    `registrations ${JSON.stringify(registrations)}; deregistrations ${JSON.stringify(deregistrations)}; queued ${JSON.stringify(queued())}; stderr:\n${stderr}`
  /** Relays one message to thread `thread`'s session, as the listener relays its consumer. */
  const send = (thread: string, seq: number, text: string, reply: string): void => {
    hub.deliverRelay(thread, {
      subject: legacyAgentSubject(thread),
      seq,
      payload: JSON.stringify({
        event_id: `evt-${reply}`,
        source: "agent",
        source_session: "ses_peer",
        topic: legacyAgentSubject(thread),
        dedupe_key: `delivery-${reply}`,
        issued_at: 1_760_000_000_000,
        payload_summary: text,
      }),
      reply,
    })
  }
  const relaySubscribed = (thread: string): boolean =>
    hub.subscribed.includes(deliverSubject(thread))
  /** Thread `thread`'s session is registered and its relay subject subscribed. */
  const live = (thread: string): boolean =>
    relaySubscribed(thread) && registrations.some((each) => each.session === thread)
  /** Starts a separate standby for this app server outside it, with the command and environment
   *  the shell's `--codex-standby` uses, preloading module `preload` if one is named. */
  const spawnStandby = (preload?: string) => {
    const standby = Bun.spawn(
      [
        process.execPath,
        ...(preload === undefined ? [] : ["--preload", preload]),
        channelEntry,
        "--codex-standby",
        String(app.pid),
        started,
      ],
      // `env` already turns the cache off; naming it here lets the transpiler-cache guard see so.
      {
        cwd: state,
        env: { ...env, ...NO_TRANSPILER_CACHE },
        stdin: "ignore",
        stdout: "ignore",
        stderr: "pipe",
      },
    )
    void (async () => {
      for await (const chunk of standby.stderr.pipeThrough(new TextDecoderStream())) stderr += chunk
    })()
    stops.push(async () => {
      if (standby.exitCode === null && standby.signalCode === null) standby.kill("SIGKILL")
      await standby.exited
    })
    return standby
  }
  return {
    app,
    deregistrations,
    describeState,
    end,
    hub,
    live,
    leaveRegistration,
    load,
    queued,
    record,
    registrations,
    relaySubscribed,
    root,
    send,
    serversDirectory,
    serversInOrder,
    spawnStandby,
    startStandby: () => app.stdin.write(`${started}\n`),
    /** Everything the stand-in app server's processes and the spawned standbys wrote to stderr. */
    stderr: () => stderr,
  }
}

/** Waits for a fact of the stand-in app server, naming its state when it never holds. */
function until(
  run: { readonly describeState: () => string },
  condition: () => boolean,
  what: string,
): Promise<void> {
  return waitFor(async () => condition(), what, run.describeState, PROCESS_WAIT_MS)
}

describe("under Codex's shared app server", () => {
  test("the owner registers each recorded thread as its own session, titled by its directory and short id, before any tool call", async () => {
    const run = await startSharedAppServer(1)
    await until(run, () => run.serversInOrder().length === 1, "the server's entry")
    await run.record(A, "alpha")
    await run.record(B, "beta")
    const registered = (thread: string) => run.registrations.find((each) => each.session === thread)
    await until(
      run,
      () => registered(A) !== undefined && registered(B) !== undefined,
      "a registration of each thread",
    )
    expect(registered(A)).toMatchObject({
      dir: join(run.root, "alpha"),
      plugin: "@sjawhar/codex-envoy",
      title: "alpha 019a0f3c",
    })
    expect(registered(B)).toMatchObject({
      dir: join(run.root, "beta"),
      plugin: "@sjawhar/codex-envoy",
      title: "beta 019b7e21",
    })
    // Each thread is a session of its own, with a client instance of its own.
    expect(registered(A)?.instance).toBeDefined()
    expect(registered(A)?.instance).not.toBe(registered(B)?.instance)
    expect([...new Set(run.registrations.map((each) => each.session))].sort()).toEqual([A, B])
    await until(
      run,
      () => run.live(A) && run.live(B),
      "each thread registered, with its relay subject",
    )
  })

  test("a message to each thread goes into that thread alone, through codex queue for its id", async () => {
    const run = await startSharedAppServer(1)
    await run.record(A, "alpha")
    await run.record(B, "beta")
    await until(
      run,
      () => run.live(A) && run.live(B),
      "each thread registered, with its relay subject",
    )
    run.send(A, 1, "nonce-for-alpha", "_INBOX.alpha")
    run.send(B, 1, "nonce-for-beta", "_INBOX.beta")
    const holding = (nonce: string): string[] =>
      run
        .queued()
        .filter((call) => call.some((arg) => arg.includes(nonce)))
        .map((call) => call[2] ?? "")
    await until(
      run,
      () => holding("nonce-for-alpha").length > 0 && holding("nonce-for-beta").length > 0,
      "each nonce queued",
    )
    expect(holding("nonce-for-alpha")).toEqual([A])
    expect(holding("nonce-for-beta")).toEqual([B])
    for (const call of run.queued()) expect(call.slice(0, 2)).toEqual(["queue", "--thread"])
    const answers = (reply: string): string[] =>
      run.hub.published.filter((frame) => frame.subject === reply).map((frame) => frame.payload)
    await until(
      run,
      () => answers("_INBOX.alpha").includes("done") && answers("_INBOX.beta").includes("done"),
      "both frames answered done",
    )
  })

  test("an unreadable transcript rejects repeated deliveries, then replays a late file before delivering", async () => {
    const run = await startSharedAppServer(1)
    const transcript = join(run.root, "late-transcript.jsonl")
    await run.record(A, "alpha", "startup", transcript)
    await until(run, () => run.live(A), "thread A registered, with its relay subject")
    for (const seq of [1, 2]) {
      const reply = `_INBOX.unreadable${seq}`
      run.send(A, seq, `unreadable-${seq}`, reply)
      await until(
        run,
        () => run.hub.published.some((frame) => frame.subject === reply && frame.payload === "nak"),
        "the unreadable transcript's delivery refused",
      )
    }
    expect(run.queued()).toEqual([])

    writeFileSync(
      transcript,
      '{"type":"event_msg","payload":{"type":"task_started","turn_id":"turn-1"}}\n',
    )
    run.send(A, 3, "after-late-replay", "_INBOX.late")
    const waiting = join(codexInboxDirectory(join(run.root, "state"), A), "waiting")
    await until(
      run,
      () => {
        try {
          return readdirSync(waiting).length === 1
        } catch {
          return false
        }
      },
      "the delivery waiting for the transcript's active turn",
    )
    expect(run.queued()).toEqual([])
    appendFileSync(
      transcript,
      '{"type":"event_msg","payload":{"type":"task_complete","turn_id":"turn-1"}}\n',
    )
    await until(
      run,
      () =>
        run.hub.published.some(
          (frame) => frame.subject === "_INBOX.late" && frame.payload === "done",
        ),
      "the late transcript's delivery completed",
    )
    const queued = run.queued()
    expect(queued).toHaveLength(1)
    expect(queued[0]?.slice(0, 3)).toEqual(["queue", "--thread", A])
    expect(queued[0]?.join(" ")).toContain("after-late-replay")
  })

  test("a thread ending while its transcript is unreadable cancels its delivery before a late file appears", async () => {
    const run = await startSharedAppServer(1)
    const transcript = join(run.root, "ended-transcript.jsonl")
    await run.record(A, "alpha", "startup", transcript)
    await run.record(B, "beta")
    await until(run, () => run.live(A) && run.live(B), "both threads registered")
    run.send(A, 1, "not-for-ended-thread", "_INBOX.ended")
    await until(
      run,
      () =>
        run.hub.published.some(
          (frame) => frame.subject === "_INBOX.ended" && frame.payload === "received",
        ),
      "thread A's delivery received",
    )
    await run.end(A)
    await until(
      run,
      () => run.deregistrations.some((each) => each.session === A),
      "thread A deregistered",
    )
    writeFileSync(transcript, "{}\n")
    run.send(B, 1, "only-live-thread", "_INBOX.live")
    await until(
      run,
      () =>
        run.hub.published.some(
          (frame) => frame.subject === "_INBOX.live" && frame.payload === "done",
        ),
      "thread B's delivery completed",
    )
    const queued = run.queued()
    expect(queued).toHaveLength(1)
    expect(queued[0]?.slice(0, 3)).toEqual(["queue", "--thread", B])
    expect(queued[0]?.join(" ")).toContain("only-live-thread")
  })

  test("a thread's end deregisters its session alone, and loading it again registers it under the same id", async () => {
    const run = await startSharedAppServer(1)
    await run.record(A, "alpha")
    await run.record(B, "beta")
    await until(
      run,
      () => run.live(A) && run.live(B),
      "each thread registered, with its relay subject",
    )
    const instanceOfA = run.registrations.find((each) => each.session === A)?.instance
    await run.end(A)
    await until(
      run,
      () => run.deregistrations.some((each) => each.session === A),
      "thread A's deregistration",
    )
    expect(run.deregistrations).toEqual([{ instance: instanceOfA ?? null, session: A }])
    const before = run.registrations.length

    await run.load(A, "alpha")
    await until(
      run,
      () => run.registrations.slice(before).some((each) => each.session === A),
      "thread A registered again",
    )
    const again = run.registrations.slice(before).find((each) => each.session === A)
    expect(again).toMatchObject({ title: "alpha 019a0f3c" })
    expect(again?.instance).not.toBe(instanceOfA)
    // B kept its session throughout.
    expect(run.deregistrations.filter((each) => each.session === B)).toEqual([])
  })

  test("an Envoy tool call another server sends to the owner acts as the thread it names", async () => {
    const run = await startSharedAppServer(1)
    await run.record(A, "alpha")
    await run.record(B, "beta")
    await until(
      run,
      () => run.live(A) && run.live(B),
      "each thread registered, with its relay subject",
    )
    const whoami = (thread: string) =>
      callSharedCodexTool(
        run.serversDirectory,
        { args: {}, name: "envoy_whoami", thread },
        AbortSignal.timeout(PROCESS_WAIT_MS),
      )
    // A runtime answers "starting" until its start has ended.
    await waitFor(
      () =>
        whoami(B).then(
          () => true,
          () => false,
        ),
      "thread B's runtime to answer",
      run.describeState,
      PROCESS_WAIT_MS,
    )
    await waitFor(
      () =>
        whoami(A).then(
          () => true,
          () => false,
        ),
      "thread A's runtime to answer",
      run.describeState,
      PROCESS_WAIT_MS,
    )
    expect(await whoami(B)).toMatchObject({ session_id: B, dir: join(run.root, "beta") })
    expect(await whoami(A)).toMatchObject({ session_id: A, dir: join(run.root, "alpha") })
    await expect(whoami("019c0000-0000-7000-8000-000000000000")).rejects.toThrow(
      "has no active session",
    )
    await run.end(A)
    await until(
      run,
      () => run.deregistrations.some((each) => each.session === A),
      "thread A's deregistration",
    )
    await expect(whoami(A)).rejects.toThrow("has no active session")
  })

  test("when Codex stops the owner's server, the next server registers every live thread again, and an ended one stays ended", async () => {
    const run = await startSharedAppServer(2)
    await until(run, () => run.serversInOrder().length === 2, "both servers' entries")
    const [owner, next] = run.serversInOrder()
    await run.record(A, "alpha")
    await run.record(B, "beta")
    await until(
      run,
      () => run.live(A) && run.live(B),
      "each thread registered, with its relay subject",
    )
    const first = run.registrations.find((each) => each.session === B)?.instance
    // Codex unloads A, whose server is the owner: its marker, then the owner's server stops.
    await run.end(A)
    await until(
      run,
      () => run.deregistrations.some((each) => each.session === A),
      "thread A's deregistration",
    )
    const before = run.registrations.length
    process.kill(owner ?? 0, "SIGTERM")
    // The owner hands off: it keeps B's listener entry, so B never leaves the Agents page, and the
    // next server registers B under a client instance of its own, which replaces the entry.
    const takenOver = () =>
      run.registrations.slice(before).find((each) => each.session === B && each.instance !== first)
    await until(
      run,
      () => takenOver() !== undefined,
      "thread B registered again by the next server",
    )
    expect(takenOver()?.title).toBe("beta 019b7e21")
    expect(run.deregistrations.filter((each) => each.session === B)).toEqual([])
    // Only A's ended session is deregistered, the next server clearing its old route again.
    expect(new Set(run.deregistrations.map((each) => each.session))).toEqual(new Set([A]))
    // The next server read A's marker before it started any session: A stays ended.
    expect(run.registrations.slice(before).filter((each) => each.session === A)).toEqual([])
    await until(
      run,
      () => !run.serversInOrder().includes(owner ?? 0),
      "the stopped owner's entry removed",
    )
    // The next server owns, and only the separate standby the owner kept stands by behind it.
    const [successor, ...behind] = run.serversInOrder()
    expect(successor).toBe(next ?? 0)
    for (const pid of behind) expect(isSeparateStandby(pid)).toBe(true)
    // And B's tool calls reach it there.
    await until(
      run,
      () =>
        run.relaySubscribed(B) &&
        run.hub.subscribed.filter((each) => each === deliverSubject(B)).length === 2,
      "thread B's relay subject on the next server",
    )
    const whoami = () =>
      callSharedCodexTool(
        run.serversDirectory,
        { args: {}, name: "envoy_whoami", thread: B },
        AbortSignal.timeout(PROCESS_WAIT_MS),
      )
    await waitFor(
      () =>
        whoami().then(
          () => true,
          () => false,
        ),
      "thread B's runtime on the next server to answer",
      run.describeState,
      PROCESS_WAIT_MS,
    )
    expect(await whoami()).toMatchObject({ session_id: B })
  })

  test("beside a live sibling server, the owner still starts a separate standby once a thread is recorded", async () => {
    const run = await startSharedAppServer(2)
    await until(run, () => run.serversInOrder().length === 2, "both servers' entries")
    const servers = run.serversInOrder()
    await run.record(A, "alpha")
    // The sibling can take over while the app server runs, but it stops with the app server, so
    // only a separate standby is left to deregister A after a stop.
    await until(
      run,
      () => run.serversInOrder().some(isSeparateStandby),
      "a separate standby's live entry",
    )
    expect(run.serversInOrder().slice(0, 2)).toEqual(servers)
    for (const pid of servers) expect(process.kill(pid, 0)).toBe(true)
  })

  test("beside a live sibling server, the owner deregisters a recorded thread when no separate standby can start at its stop", async () => {
    // Each plugin server records every separate standby start it tries, and whether its stop had
    // begun then: a server writes no warning of its own once its stop has begun (`gatedStderr`),
    // so a start that fails at the stop leaves nothing in stderr.
    const directory = makeDirectory()
    const starts = join(directory, "standby-starts.jsonl")
    const preload = join(directory, "standby-starts.ts")
    writeFileSync(
      preload,
      `
        import { spyOn } from "bun:test"
        import { appendFileSync } from "node:fs"
        import * as standbys from ${JSON.stringify(resolve(import.meta.dir, "../src/codex/codex-standby.ts"))}
        const spawn = standbys.spawnCodexEnvoyStandby
        spyOn(standbys, "spawnCodexEnvoyStandby").mockImplementation((...args) => {
          const start = { pid: process.pid, stopping: process.stdin.readableEnded }
          appendFileSync(${JSON.stringify(starts)}, JSON.stringify(start) + "\\n")
          return spawn(...args)
        })
      `,
    )
    const run = await startSharedAppServer(2, { preload })
    await until(run, () => run.serversInOrder().length === 2, "both servers' entries")
    const [owner] = run.serversInOrder()
    if (owner === undefined) throw new Error("the owner has no entry")
    // The sibling stops with the app server, so the owner can still read its entry at the stop.
    // An entry for the app server's own process holds that reading: it stays live until the app
    // server exits, as the sibling's does.
    await registerServer(run.serversDirectory, run.app.pid, processStarted(run.app.pid) ?? null)
    // A directory where the standby's log goes fails every separate standby start at its spawn.
    mkdirSync(codexStandbyLogFile(run.serversDirectory))
    await run.record(A, "alpha")
    await until(run, () => run.live(A), "thread A registered, with its relay subject")
    // The owner's start from its poll failed, and said so, before any stop began.
    await until(
      run,
      () => run.stderr().includes("could not start the Codex Envoy standby"),
      "the owner's failed standby start",
    )
    const instanceOfA = run.registrations.find((each) => each.session === A)?.instance
    // Each plugin server reads the end of its MCP pipe and stops. The stand-in app server waits
    // for them, so it still runs when the owner decides.
    run.app.stdin.end()
    await until(run, () => run.app.exitCode !== null, "the app server's exit")
    // No process outlives the app server to deregister A: the owner did, before it stopped.
    expect(run.deregistrations).toEqual([{ instance: instanceOfA ?? null, session: A }])
    // At its stop, the owner tried to start a separate standby again: it did not keep A for the
    // sibling.
    const tried = readFileSync(starts, "utf8")
      .trimEnd()
      .split("\n")
      .map((line) => JSON.parse(line))
    expect(tried).toContainEqual({ pid: owner, stopping: true })
  })

  test("a separate standby that starts after its app server exited deregisters the thread a killed owner left registered", async () => {
    const run = await startSharedAppServer(1)
    await until(run, () => run.serversInOrder().length === 1, "the server's entry")
    const [owner] = run.serversInOrder()
    if (owner === undefined) throw new Error("the owner has no entry")
    // A directory where the standby's log goes fails the owner's own standby starts.
    mkdirSync(codexStandbyLogFile(run.serversDirectory))
    await run.record(A, "alpha")
    await until(run, () => run.live(A), "thread A registered, with its relay subject")
    const instanceOfA = run.registrations.find((each) => each.session === A)?.instance
    // Codex's group SIGKILL ends the owner before it deregisters A, and the stand-in app server,
    // whose only server it was, exits with it.
    process.kill(owner, "SIGKILL")
    await until(run, () => run.app.exitCode !== null, "the app server's exit")
    expect(run.deregistrations).toEqual([])
    // The stop overtook the standby's start: the standby starts only now.
    const standby = run.spawnStandby()
    await until(run, () => standby.exitCode !== null, "the standby's exit")
    expect(standby.exitCode).toBe(0)
    expect(run.deregistrations).toEqual([{ instance: instanceOfA ?? null, session: A }])
  })

  test("a standby that cannot read at its start whether its app server exited sends no DELETE, keeps the registrations and warns", async () => {
    const run = await startSharedAppServer(1)
    await until(run, () => run.serversInOrder().length === 1, "the server's entry")
    // A directory where the standby's log goes fails the owner's own standby starts.
    mkdirSync(codexStandbyLogFile(run.serversDirectory))
    await run.record(A, "alpha")
    await until(run, () => run.live(A), "thread A registered, with its relay subject")
    const instanceOfA = run.registrations.find((each) => each.session === A)?.instance
    if (instanceOfA === undefined) throw new Error("thread A's registration names no instance")
    const started = processStarted(run.app.pid)
    if (started === undefined) throw new Error("the stand-in app server's start cannot be read")
    // The app server runs, but this standby cannot read its start: at its start it can tell
    // neither that the app server runs nor that it exited (`sharedAppServerExit` reads unknown).
    const preload = join(run.root, "unreadable-start.ts")
    writeFileSync(
      preload,
      `
        import { spyOn } from "bun:test"
        import * as identity from ${JSON.stringify(resolve(import.meta.dir, "../src/session-identity.ts"))}
        const processStarted = identity.processStarted
        spyOn(identity, "processStarted").mockImplementation((pid) =>
          pid === ${run.app.pid} ? undefined : processStarted(pid),
        )
      `,
    )
    const standby = run.spawnStandby(preload)
    await until(run, () => standby.exitCode !== null, "the standby's exit")
    expect(standby.exitCode).toBe(0)
    const warning = `could not read whether Codex app server ${run.app.pid} exited; its threads' registrations stay`
    await until(
      run,
      () => run.stderr().includes(warning),
      "the standby's warning that the registrations stay",
    )
    expect(run.deregistrations).toEqual([])
    // A's registration stays recorded, for the cleanup once the app server has exited.
    const { liveRegistrations } = await readSharedCodexState(
      join(run.root, "state"),
      run.app.pid,
      started,
    )
    expect(
      liveRegistrations.map(({ record, clientInstanceID }) => [
        record.session_id,
        clientInstanceID,
      ]),
    ).toEqual([[A, instanceOfA]])
  })

  test("a first prompt recorded after an idle standby's empty scan is registered by its successor", async () => {
    const clearing = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    let held = false
    const run = await startSharedAppServer(0, {
      standby: true,
      beforeDeregister: async (session) => {
        if (session !== A || held) return
        held = true
        clearing.resolve()
        await release.promise
      },
    })
    try {
      const previousInstance = "a".repeat(32)
      await run.record(A, "alpha")
      await run.leaveRegistration(A, previousInstance)
      await run.end(A)
      run.startStandby()
      // No runtime was started for A. Its old registration's DELETE holds the idle owner's
      // cleanup after its empty scan, precisely where a first prompt could be missed.
      await clearing.promise
      await run.record(B, "beta")
      // SessionStart writes the record before this check. Seeing this owner, it starts no helper.
      const departing = await acceptingCodexOwner(run.serversDirectory)
      expect(departing).toBeDefined()
      release.resolve()
      await waitFor(
        async () => run.live(B),
        "the late first prompt registered by a successor",
        run.describeState,
        10_000,
      )
      await until(
        run,
        () => !run.serversInOrder().includes(departing?.pid ?? 0),
        "the idle standby's entry removed",
      )
      const whoami = () =>
        callSharedCodexTool(
          run.serversDirectory,
          { args: {}, name: "envoy_whoami", thread: B },
          AbortSignal.timeout(10_000),
        )
      await waitFor(
        () =>
          whoami().then(
            () => true,
            () => false,
          ),
        "the late first prompt's runtime to answer",
        run.describeState,
        10_000,
      )
      expect(await whoami()).toMatchObject({ session_id: B })
      // A replacement must keep the newly live runtime, not clean it as an ended registration.
      expect(run.deregistrations).toEqual([{ instance: previousInstance, session: A }])
    } finally {
      release.resolve()
    }
  })
})

describe("the SessionStart and SessionEnd hooks under Codex's shared app server", () => {
  test("record each thread on its own, end only its captured load, resume it, and record no fork", async () => {
    const root = makeDirectory()
    const state = join(root, "state")
    const endedState = join(root, "ended-state")
    const work = join(root, "work")
    mkdirSync(join(root, ".config", "legion"), { recursive: true })
    mkdirSync(work, { recursive: true })
    writeFileSync(
      join(root, ".config", "legion", "envoy.json"),
      JSON.stringify({ envoy: { enabled: false }, dispatch: { enabled: false } }),
    )
    const transcript = join(root, `rollout-${A}.jsonl`)
    const input = (session: string, source: string, transcriptPath: string | null) =>
      JSON.stringify({ cwd: work, session_id: session, source, transcript_path: transcriptPath })
    writeFileSync(join(root, "start.json"), input(A, "startup", transcript))
    writeFileSync(join(root, "end.json"), JSON.stringify({ session_id: A }))
    writeFileSync(join(root, "resume.json"), input(A, "resume", transcript))
    writeFileSync(join(root, "fork.json"), input(B, "startup", null))
    // Every hook runs as a child of one stand-in app server, as Codex runs them as its own: `$$`
    // is that shell, whose pid names the directory of its thread records.
    const liveOwner = JSON.stringify({
      pid: process.pid,
      started: processStarted(process.pid) ?? null,
    })
    const script = [
      'cd "$1"',
      `mkdir -p "$6/$$"; printf '%s' '${liveOwner}' > "$6/$$/1.json"`,
      '"$2" "$3" session-start < start.json > start.out',
      `cp "$4/$$/${A}.json" before-end.json`,
      '"$2" "$3" session-end < end.json',
      'mkdir -p "$5/codex-sessions"; cp -R "$4/$$" "$5/codex-sessions/$$"',
      '"$2" "$3" session-start < resume.json > resume.out',
      '"$2" "$3" session-start < fork.json > fork.out',
      "echo $$ > pid",
    ].join("; ")
    const hooks: Subprocess = Bun.spawn(
      [
        "sh",
        "-c",
        script,
        "app-server",
        root,
        process.execPath,
        hookEntry,
        join(state, "codex-sessions"),
        endedState,
        join(state, "codex-servers"),
      ],
      {
        env: {
          PATH: process.env["PATH"] ?? "",
          HOME: root,
          PLUGIN_DATA: state,
          ...NO_TRANSPILER_CACHE,
        },
        stdout: "ignore",
        stderr: "pipe",
      },
    )
    expect(await hooks.exited).toBe(0)
    const read = (name: string): string => readFileSync(join(root, name), "utf8")
    expect(read("fork.out")).toContain("keeps no transcript")
    expect(read("start.out")).not.toContain("does not register")
    const pid = read("pid").trim()
    const recorded = JSON.parse(
      readFileSync(join(state, "codex-sessions", pid, `${A}.json`), "utf8"),
    ) as Record<string, unknown>
    const beforeEnd = JSON.parse(read("before-end.json")) as {
      codex_started: string
      generation: string
    }
    const ended = await readSharedCodexState(endedState, Number(pid), beforeEnd.codex_started)
    expect(ended.live.size).toBe(0)
    expect(ended.endedRecords.map(({ generation }) => generation)).toEqual([beforeEnd.generation])
    const resumed = await readSharedCodexState(state, Number(pid), beforeEnd.codex_started)
    expect([...resumed.live.keys()]).toEqual([A])
    expect(resumed.live.get(A)?.generation).not.toBe(beforeEnd.generation)
    expect(resumed.endedRecords).toEqual([])
    // The unrecorded fork has not moved or added any live session.
    expect(resumed.live.has(B)).toBe(false)
    expect(recorded).toMatchObject({
      cwd: work,
      session_id: A,
      source: "resume",
      transcript_path: transcript,
    })
    // No record of the process as a whole: that is a process of its own's.
    expect(readdirSync(join(state, "codex-sessions"))).toEqual([pid])
  })

  test("a blocked SessionStart reports its gate deadline, exits normally, and never records the timed-out thread", async () => {
    const root = makeDirectory()
    const state = join(root, "state")
    const started = processStarted(process.pid)
    if (started === undefined) throw new Error("the test process's start cannot be read")
    const file = sharedCodexRecordFile(state, process.pid, A)
    const gate = sharedCodexMutationDirectory(file, started)
    const holder = await registerServer(gate, process.pid, started)
    const preload = join(root, "hook-preload.ts")
    writeFileSync(
      preload,
      `
        import { spyOn } from "bun:test"
        import * as records from ${JSON.stringify(resolve(import.meta.dir, "../src/codex/codex-session-record.ts"))}
        spyOn(records, "codexProcessId").mockReturnValue(${process.pid})
        spyOn(records, "sharedAppServer").mockReturnValue(true)
      `,
    )
    const config = join(root, "envoy.json")
    writeFileSync(
      config,
      JSON.stringify({ envoy: { enabled: false }, dispatch: { enabled: false } }),
    )
    const before = performance.now()
    const hook = Bun.spawn([process.execPath, "--preload", preload, hookEntry, "session-start"], {
      env: {
        PATH: process.env["PATH"] ?? "",
        HOME: root,
        PLUGIN_DATA: state,
        ENVOY_CONFIG_FILE: config,
        ...NO_TRANSPILER_CACHE,
      },
      stdin: new TextEncoder().encode(
        JSON.stringify({ cwd: root, session_id: A, transcript_path: join(root, "rollout.jsonl") }),
      ),
      stdout: "pipe",
      stderr: "pipe",
    })
    try {
      const [exitCode, stderr] = await Promise.all([hook.exited, new Response(hook.stderr).text()])
      expect(exitCode).toBe(0)
      const elapsed = performance.now() - before
      expect(elapsed).toBeGreaterThanOrEqual(3_000)
      expect(elapsed).toBeLessThan(8_000)
      expect(stderr).toContain("shared-record gate")
      expect(existsSync(file)).toBe(false)
      expect(readdirSync(gate)).toEqual(["1.json"])
    } finally {
      if (hook.exitCode === null) hook.kill("SIGKILL")
      await hook.exited
      await unregisterServer(gate, holder)
    }
  })

  test("SessionStart preserves a record write error after its acquisition signal aborts", async () => {
    const root = makeDirectory()
    const state = join(root, "state")
    const started = processStarted(process.pid)
    if (started === undefined) throw new Error("the test process's start cannot be read")
    const file = sharedCodexRecordFile(state, process.pid, A)
    const gate = sharedCodexMutationDirectory(file, started)
    const preload = join(root, "hook-preload.ts")
    writeFileSync(
      preload,
      `
        import { spyOn } from "bun:test"
        import { mkdirSync } from "node:fs"
        import * as fs from "node:fs/promises"
        import * as records from ${JSON.stringify(resolve(import.meta.dir, "../src/codex/codex-session-record.ts"))}
        spyOn(records, "codexProcessId").mockReturnValue(${process.pid})
        spyOn(records, "sharedAppServer").mockReturnValue(true)
        const acquisition = new AbortController()
        spyOn(AbortSignal, "timeout").mockReturnValue(acquisition.signal)
        const writeFile = fs.writeFile
        spyOn(fs, "writeFile").mockImplementation(async (path, data, options) => {
          if (String(path) === ${JSON.stringify(file)} + "." + process.pid + ".tmp") {
            mkdirSync(String(path))
            acquisition.abort(new DOMException("acquisition deadline", "TimeoutError"))
          }
          return writeFile(path, data, options)
        })
      `,
    )
    const config = join(root, "envoy.json")
    writeFileSync(
      config,
      JSON.stringify({ envoy: { enabled: false }, dispatch: { enabled: false } }),
    )
    const hook = Bun.spawn([process.execPath, "--preload", preload, hookEntry, "session-start"], {
      env: {
        PATH: process.env["PATH"] ?? "",
        HOME: root,
        PLUGIN_DATA: state,
        ENVOY_CONFIG_FILE: config,
        ...NO_TRANSPILER_CACHE,
      },
      stdin: new TextEncoder().encode(
        JSON.stringify({ cwd: root, session_id: A, transcript_path: join(root, "rollout.jsonl") }),
      ),
      stdout: "pipe",
      stderr: "pipe",
    })
    try {
      const [exitCode, stderr] = await Promise.all([hook.exited, new Response(hook.stderr).text()])
      expect(exitCode).toBe(0)
      expect(stderr).toContain("could not record the session id")
      expect(stderr).toContain("EISDIR")
      expect(stderr).not.toContain("shared-record gate")
      expect(existsSync(file)).toBe(false)
      expect(readdirSync(gate)).toEqual([])
    } finally {
      if (hook.exitCode === null) hook.kill("SIGKILL")
      await hook.exited
    }
  })

  test("SessionStart does not report a recorded thread as unrecorded when ticket release fails", async () => {
    const root = makeDirectory()
    const state = join(root, "state")
    const started = processStarted(process.pid)
    if (started === undefined) throw new Error("the test process's start cannot be read")
    const file = sharedCodexRecordFile(state, process.pid, A)
    const gate = sharedCodexMutationDirectory(file, started)
    await registerServer(codexServersDirectory(state, process.pid), process.pid, started)
    const preload = join(root, "hook-preload.ts")
    writeFileSync(
      preload,
      `
        import { spyOn } from "bun:test"
        import * as fs from "node:fs/promises"
        import * as records from ${JSON.stringify(resolve(import.meta.dir, "../src/codex/codex-session-record.ts"))}
        spyOn(records, "codexProcessId").mockReturnValue(${process.pid})
        spyOn(records, "sharedAppServer").mockReturnValue(true)
        const rm = fs.rm
        spyOn(fs, "rm").mockImplementation(async (path, options) => {
          if (String(path) === ${JSON.stringify(join(gate, "1.json"))})
            throw Object.assign(new Error("ticket unlink failed"), { code: "EIO" })
          return rm(path, options)
        })
      `,
    )
    const config = join(root, "envoy.json")
    writeFileSync(
      config,
      JSON.stringify({ envoy: { enabled: false }, dispatch: { enabled: false } }),
    )
    const hook = Bun.spawn([process.execPath, "--preload", preload, hookEntry, "session-start"], {
      env: {
        PATH: process.env["PATH"] ?? "",
        HOME: root,
        PLUGIN_DATA: state,
        ENVOY_CONFIG_FILE: config,
        ...NO_TRANSPILER_CACHE,
      },
      stdin: new TextEncoder().encode(
        JSON.stringify({ cwd: root, session_id: A, transcript_path: join(root, "rollout.jsonl") }),
      ),
      stdout: "pipe",
      stderr: "pipe",
    })
    const [exitCode, stderr] = await Promise.all([hook.exited, new Response(hook.stderr).text()])
    expect(exitCode).toBe(0)
    expect(existsSync(file)).toBe(true)
    expect(JSON.parse(readFileSync(file, "utf8"))).toMatchObject({
      session_id: A,
      codex_started: started,
    })
    expect(stderr).toContain("could not release the shared Codex mutation ticket")
    expect(stderr).not.toContain("was not recorded")
    expect(stderr).not.toContain("could not record the session id")
  })
})

describe("shared-record reclamation after runtime shutdown", () => {
  test("distinct load/end/cleanup cycles return record, marker and registration counts to baseline", async () => {
    const run = await startSharedAppServer(1)
    await run.record(B, "retained")
    await until(run, () => run.live(B), "the retained sibling registered")
    const threads = join(run.root, "state", "codex-sessions", String(run.app.pid))
    const baseline = readdirSync(threads).sort()
    for (let cycle = 0; cycle < 8; cycle++) {
      const thread = `churn-${cycle}`
      await run.record(thread, `work-${cycle}`)
      await until(run, () => run.live(thread), `churn thread ${cycle} registered`)
      await run.end(thread)
      await until(
        run,
        () => !readdirSync(threads).some((name) => name.startsWith(`${thread}.json`)),
        `churn thread ${cycle} fully reclaimed`,
      )
      expect(readdirSync(threads).sort()).toEqual(baseline)
    }
    expect(run.deregistrations.filter(({ session }) => session === B)).toEqual([])
  })

  test("an idle standby refreshes its final collection after awaited registration cleanup", async () => {
    const entered = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    const run = await startSharedAppServer(0, {
      standby: true,
      beforeDeregister: async () => {
        entered.resolve()
        await release.promise
      },
    })
    try {
      const instance = "6".repeat(32)
      await run.record(A, "ended-before-standby")
      await run.leaveRegistration(A, instance)
      await run.end(A)
      const threads = join(run.root, "state", "codex-sessions", String(run.app.pid))
      run.startStandby()
      await entered.promise
      expect(run.serversInOrder()).toHaveLength(1)
      expect(readdirSync(threads)).toContain(`${A}.json`)
      expect(readdirSync(threads)).toContain(`${A}.json.${instance}.registration`)
      expect(readdirSync(threads).filter((name) => name.endsWith(".ended"))).toHaveLength(1)
      release.resolve()
      await until(
        run,
        () => run.serversInOrder().length === 0,
        "the idle standby to finish cleanup and remove its entry",
      )
      expect(run.deregistrations).toEqual([{ instance, session: A }])
      expect(readdirSync(threads)).toEqual([])
    } finally {
      release.resolve()
    }
  })

  test("a runtime held in its DELETE keeps its record and markers without blocking other loads", async () => {
    const entered = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    let held = false
    const run = await startSharedAppServer(1, {
      beforeDeregister: async (thread) => {
        if (thread !== A || held) return
        held = true
        entered.resolve()
        await release.promise
      },
    })
    try {
      await run.record(A, "stopping")
      await until(run, () => run.live(A), "thread A registered")
      await run.end(A)
      await entered.promise
      const threads = join(run.root, "state", "codex-sessions", String(run.app.pid))
      expect(readdirSync(threads)).toContain(`${A}.json`)
      const started = processStarted(run.app.pid)
      if (started === undefined) throw new Error("the app server start cannot be read")
      const ended = await readSharedCodexState(join(run.root, "state"), run.app.pid, started)
      expect(ended.endedRecords.map(({ session_id }) => session_id)).toContain(A)
      await run.record(B, "while-stopping")
      await until(run, () => run.live(B), "thread B registered while A's DELETE is held")
      expect(readdirSync(threads)).toContain(`${A}.json`)
      release.resolve()
      await until(
        run,
        () => !readdirSync(threads).some((name) => name.startsWith(`${A}.json`)),
        "thread A reclaimed after its runtime and DELETE finished",
      )
    } finally {
      release.resolve()
    }
  })
})

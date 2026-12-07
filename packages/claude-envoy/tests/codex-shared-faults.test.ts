// Shared Codex app-server fault handling, thread isolation, cleanup and retry bounds.

import { afterEach, describe, expect, spyOn, test } from "bun:test"
import type { ChildProcess } from "node:child_process"
import { once } from "node:events"
import {
  chmodSync,
  existsSync,
  mkdirSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs"
import { createServer, type Socket } from "node:net"
import { dirname, join, resolve } from "node:path"
import * as sessionSettings from "@legion/envoy-client/session-settings"
import { consumerDelivery } from "@legion/envoy-client/test/subscribe-answer"
import * as envoyTransport from "@legion/envoy-client/transport"
import { restoreEnvironment } from "@legion/test-fixtures/environment"
import { fixtureSecret } from "@legion/test-fixtures/fixture-secret"
import { temporaryDirectory } from "@legion/test-fixtures/temporary-directories"
import { z } from "zod"
import {
  codexServersDirectory,
  currentOwner,
  hasStandbyServer,
  registerServer,
  unregisterServer,
} from "../src/codex/codex-owner"
import { cleanEndedSharedRegistrations, sharedToolCall } from "../src/codex/codex-server"
import {
  markSharedCodexThreadEnded,
  readCodexSessionRecord,
  readSharedCodexState,
  reclaimEndedSharedCodexRecords,
  recordSharedCodexRegistration,
  sharedCodexRecordFile,
  writeSharedCodexRecord,
} from "../src/codex/codex-session-record"
import { codexStandbyLogFile, spawnCodexEnvoyStandby } from "../src/codex/codex-standby"
import { ThreadStartBackoff } from "../src/codex/codex-start-backoff"
import { callSharedCodexTool, serveSharedCodexTools } from "../src/codex/codex-tool-link"
import { processStarted } from "../src/session-identity"
import { waitFor } from "./channel-session-harness"
import { FakeNatsServer } from "./fake-nats-server"
import { isolatePaneEnvironment } from "./pane-environment"
import { NO_TRANSPILER_CACHE } from "./transpiler-cache"

const root = temporaryDirectory("codex-shared-faults")
/** Whether this process can read a file whatever its mode (root can), so a refused read cannot be
 *  made here. */
const readsAnything = process.getuid?.() === 0

describe("a thread's record that cannot be read", () => {
  test("is no record when it is missing or not JSON", async () => {
    const directory = join(root, "record")
    mkdirSync(directory, { recursive: true })
    expect(await readCodexSessionRecord(join(directory, "missing.json"))).toBeUndefined()
    const garbled = join(directory, "garbled.json")
    writeFileSync(garbled, "{not json")
    expect(await readCodexSessionRecord(garbled)).toBeUndefined()
  })

  test.skipIf(readsAnything)("throws when a record exists but cannot be read", async () => {
    const unreadable = join(root, "unreadable.json")
    writeFileSync(unreadable, "{}")
    chmodSync(unreadable, 0o000)
    // Read as "no record", it would end that thread's live session.
    await expect(readCodexSessionRecord(unreadable)).rejects.toThrow()
  })

  test.skipIf(readsAnything)(
    "fails the shared app server's whole read, so the owner keeps every runtime for that look",
    async () => {
      const state = join(root, "state")
      const pid = 424242
      const threads = join(state, "codex-sessions", String(pid))
      mkdirSync(threads, { recursive: true })
      const file = join(threads, "01a1-thread.json")
      writeFileSync(file, "{}")
      chmodSync(file, 0o000)
      await expect(readSharedCodexState(state, pid, "start")).rejects.toThrow()
    },
  )
})

describe("an Envoy tool call under the shared app server", () => {
  test("is refused when Codex names no calling thread", () => {
    expect(() => sharedToolCall(undefined, "envoy_send", {})).toThrow(
      "Codex did not identify the calling thread",
    )
    expect(sharedToolCall("01a1-thread", "envoy_send", { a: 1 })).toEqual({
      args: { a: 1 },
      name: "envoy_send",
      thread: "01a1-thread",
    })
  })

  test("is refused at the owner's socket when it names no thread or a malformed one", async () => {
    const directory = join(root, "servers")
    mkdirSync(directory, { recursive: true })
    const owner = { pid: process.pid, seq: 1, started: null }
    writeFileSync(join(directory, "1.json"), JSON.stringify(owner))
    const handled: unknown[] = []
    const close = await serveSharedCodexTools(directory, owner, async (call) => {
      handled.push(call)
      return "ok"
    })
    try {
      const signal = AbortSignal.timeout(5_000)
      expect(
        await callSharedCodexTool(
          directory,
          { args: {}, name: "envoy_send", thread: "01a1-t" },
          signal,
        ),
      ).toBe("ok")
      // The socket checks every call itself, whatever the server forwarding it checked.
      for (const thread of [undefined, "", "../escape"]) {
        await expect(
          callSharedCodexTool(directory, { args: {}, name: "envoy_send", thread } as never, signal),
        ).rejects.toThrow()
      }
      expect(handled).toEqual([{ args: {}, name: "envoy_send", thread: "01a1-t" }])
    } finally {
      await close()
    }
  })
})

describe("the standby a shared app server's owner or hook starts", () => {
  /** A stand-in bundle with real stderr writes, or a row's own child program. */
  function fakeBundle(
    name: string,
    program?: string,
  ): { bundle: string; out: string; log: string } {
    const directory = join(root, name)
    mkdirSync(join(directory, "dist"), { recursive: true })
    const out = join(directory, "started.json")
    const bundle = join(directory, "dist", "envoy-channel.js")
    writeFileSync(
      bundle,
      program ??
        `require("node:fs").writeFileSync(${JSON.stringify(out)}, JSON.stringify({ argv: process.argv.slice(2), cwd: process.cwd(), env: process.env }))\nprocess.stderr.write("standby failed: the reason\\n")\nprocess.exit(3)\n`,
    )
    return { bundle, log: codexStandbyLogFile(join(directory, "servers")), out }
  }

  async function started(child: ChildProcess, out: string) {
    await new Promise((done) => child.once("exit", done))
    return JSON.parse(readFileSync(out, "utf8")) as {
      argv: string[]
      cwd: string
      env: Record<string, string>
    }
  }

  test("is started from the hook with the plugin's state and environment alone, and writes its stderr to its log", async () => {
    const { bundle, out, log } = fakeBundle("from-hook")
    process.env["CODEX_ENVOY_TEST_UNRELATED"] = "kept out"
    try {
      const child = spawnCodexEnvoyStandby(bundle, 4242, "start-time", log, "/state/of/plugin")
      const seen = await started(child, out)
      expect(seen.argv).toEqual(["--codex-standby", "4242", "start-time", "--from-hook"])
      expect(seen.cwd).toBe(join(root, "from-hook"))
      expect(seen.env["PLUGIN_DATA"]).toBe("/state/of/plugin")
      expect(seen.env["CODEX_ENVOY_TEST_UNRELATED"]).toBeUndefined()
      expect(readFileSync(log, "utf8")).toBe("standby failed: the reason\n")
    } finally {
      delete process.env["CODEX_ENVOY_TEST_UNRELATED"]
    }
  })

  test("started by the owner inherits its environment, and a log at its limit starts again", async () => {
    const { bundle, out, log } = fakeBundle("from-owner")
    mkdirSync(dirname(log), { recursive: true })
    writeFileSync(log, "x".repeat(1024 * 1024))
    process.env["CODEX_ENVOY_TEST_INHERITED"] = "inherited"
    try {
      const seen = await started(spawnCodexEnvoyStandby(bundle, 4242, "start-time", log), out)
      expect(seen.argv).toEqual(["--codex-standby", "4242", "start-time"])
      expect(seen.env["CODEX_ENVOY_TEST_INHERITED"]).toBe("inherited")
      expect(readFileSync(log, "utf8")).toBe("standby failed: the reason\n")
      // Under the limit, the next standby's lines follow it.
      await started(spawnCodexEnvoyStandby(bundle, 4242, "start-time", log), out)
      expect(readFileSync(log, "utf8")).toBe("standby failed: the reason\n".repeat(2))
    } finally {
      delete process.env["CODEX_ENVOY_TEST_INHERITED"]
    }
  })

  test("bounds small and oversized writes for a detached child's lifetime after its spawning process exits", async () => {
    const directory = join(root, "lifetime")
    const controlFile = join(directory, "control.sock")
    const pidFile = join(directory, "child.pid")
    const out = join(directory, "observed.json")
    const log = codexStandbyLogFile(join(directory, "servers"))
    const standbyModule = resolve(import.meta.dir, "../src/codex/codex-standby.ts")
    const secretsModule = resolve(import.meta.dir, "../../contracts/src/held-secrets.ts")
    const secret = fixtureSecret("standby")
    const { bundle } = fakeBundle(
      "lifetime",
      `
        import { once } from "node:events"
        import { readFileSync, statSync, writeFileSync } from "node:fs"
        import { createConnection } from "node:net"
        import { installCodexStandbyLog } from ${JSON.stringify(standbyModule)}
        import { holdSecret, scrubProcessStreams } from ${JSON.stringify(secretsModule)}
        installCodexStandbyLog()
        scrubProcessStreams()
        holdSecret(${JSON.stringify(secret)})
        const control = createConnection(${JSON.stringify(controlFile)})
        await once(control, "connect")
        await once(control, "data")
        const log = ${JSON.stringify(log)}
        let largest = 0
        const measure = () => { largest = Math.max(largest, statSync(log).size) }
        const block = "x".repeat(4096)
        for (let i = 0; i < 255; i++) { process.stderr.write(block); measure() }
        process.stderr.write("recent diagnostic before rotation\\n".padEnd(4096, "x"))
        measure()
        const atLimit = statSync(log).size
        process.stderr.write("warning at the boundary\\n")
        measure()
        const rotated = readFileSync(log, "utf8")
        for (let i = 0; i < 600; i++) { process.stderr.write(block); measure() }
        process.stderr.write("é".repeat(1024 * 1024) + "\\noversized recent diagnostic\\n")
        measure()
        const oversized = readFileSync(log, "utf8").slice(-80)
        const oversizedBuffer = Buffer.from("b".repeat(2 * 1024 * 1024) + "\\noversized buffer diagnostic\\n")
        process.stderr.write(oversizedBuffer)
        measure()
        const bufferTail = readFileSync(log, "utf8").slice(-80)
        const oversizedView = new Uint8Array(oversizedBuffer.buffer, oversizedBuffer.byteOffset + 1, oversizedBuffer.length - 1)
        process.stderr.write(oversizedView)
        measure()
        const viewTail = readFileSync(log, "utf8").slice(-80)
        process.stderr.write("n".repeat(2 * 1024 * 1024), "utf8", null)
        measure()
        let callbacks = 0
        let asynchronous = true
        async function checked(chunk, encoding) {
          let returned = false
          const { promise, resolve, reject } = Promise.withResolvers()
          const done = (error) => {
            callbacks++
            asynchronous &&= returned
            if (error) reject(error)
            else resolve()
          }
          if (encoding === undefined) process.stderr.write(chunk, done)
          else process.stderr.write(chunk, encoding, done)
          returned = true
          await promise
          measure()
        }
        await checked("\\nstring diagnostic\\n")
        await checked("encoded diagnostic\\n", "utf8")
        await checked(Buffer.from("buffer diagnostic\\n"))
        const view = Buffer.from("xxview diagnostic\\nyy")
        await checked(new Uint8Array(view.buffer, view.byteOffset + 2, view.length - 4))
        await checked(new DataView(view.buffer, view.byteOffset + 2, view.length - 4))
        await checked(Buffer.from("hex diagnostic\\n").toString("hex"), "hex")
        await checked(Buffer.from("third-argument callback\\n"), "utf8")
        await checked("")
        await checked("default encoding\\n", "")
        await checked("null encoding\\n", null)
        await checked(${JSON.stringify(`held secret: ${secret}\n`)})
        writeFileSync(${JSON.stringify(out)}, JSON.stringify({
          largest, atLimit, rotated, oversized, bufferTail, viewTail, callbacks, asynchronous,
          final: readFileSync(log, "utf8").slice(-8192),
        }))
        control.write("observed")
        // Keep the child alive until the test reads its still-open log, without a timer.
        await once(control, "end")
        control.end()
      `,
    )
    const connected = Promise.withResolvers<Socket>()
    let control: Socket | undefined
    const server = createServer((socket) => {
      control = socket
      connected.resolve(socket)
    })
    server.listen(controlFile)
    await once(server, "listening")
    // This launcher must exit naturally, without an explicit process.exit or a logging supervisor.
    const launcher = Bun.spawn(
      [
        process.execPath,
        "-e",
        `
          import { writeFileSync } from "node:fs"
          import { spawnCodexEnvoyStandby } from ${JSON.stringify(standbyModule)}
          const child = spawnCodexEnvoyStandby(${JSON.stringify(bundle)}, 4242, "start-time", ${JSON.stringify(log)})
          writeFileSync(${JSON.stringify(pidFile)}, String(child.pid))
        `,
      ],
      { stdout: "ignore", stderr: "pipe" },
    )
    let pid: number | undefined
    try {
      const code = await launcher.exited
      const error = await new Response(launcher.stderr).text()
      expect({ code, error }).toEqual({ code: 0, error: "" })
      pid = Number(readFileSync(pidFile, "utf8"))
      // Only now may the detached child write: its parent no longer exists.
      const socket = await connected.promise
      const observed = once(socket, "data")
      socket.write("go")
      await observed
      const seen = z
        .object({
          largest: z.number(),
          atLimit: z.number(),
          rotated: z.string(),
          oversized: z.string(),
          bufferTail: z.string(),
          viewTail: z.string(),
          callbacks: z.number(),
          asynchronous: z.boolean(),
          final: z.string(),
        })
        .parse(JSON.parse(readFileSync(out, "utf8")))
      expect(seen.atLimit).toBe(1024 * 1024)
      expect(seen.largest).toBeLessThanOrEqual(1024 * 1024)
      expect(seen.rotated).toContain("older diagnostics removed")
      expect(seen.rotated).toContain("recent diagnostic before rotation")
      expect(seen.rotated).toEndWith("warning at the boundary\n")
      expect(seen.oversized).toEndWith("\noversized recent diagnostic\n")
      expect(seen.bufferTail).toEndWith("\noversized buffer diagnostic\n")
      expect(seen.viewTail).toEndWith("\noversized buffer diagnostic\n")
      expect(seen.final).toContain("string diagnostic\nencoded diagnostic\nbuffer diagnostic\n")
      expect(seen.final).toContain(
        "view diagnostic\nview diagnostic\nhex diagnostic\nthird-argument callback\n",
      )
      expect(seen.final).toContain("default encoding\nnull encoding\n")
      expect(seen.final).toEndWith("held secret: <withheld>\n")
      expect(seen.final).not.toContain(secret)
      expect(seen.callbacks).toBe(11)
      expect(seen.asynchronous).toBe(true)
      expect(statSync(log).mode & 0o777).toBe(0o600)
    } finally {
      control?.destroy()
      const closed = once(server, "close")
      server.close()
      await closed
      if (pid === undefined && existsSync(pidFile)) pid = Number(readFileSync(pidFile, "utf8"))
      if (pid !== undefined) {
        try {
          process.kill(pid, "SIGKILL")
        } catch (error) {
          expect(error instanceof Error && "code" in error && error.code === "ESRCH").toBe(true)
        }
      }
      launcher.kill()
      await launcher.exited
    }
  }, 30_000)

  test("keeps a reopened oversized log bounded after its next overflow", async () => {
    const standbyModule = resolve(import.meta.dir, "../src/codex/codex-standby.ts")
    const { bundle, log } = fakeBundle(
      "reopened-log",
      `
        import { installCodexStandbyLog } from ${JSON.stringify(standbyModule)}
        installCodexStandbyLog()
        process.stderr.write("x".repeat(1024 * 1024))
        process.stderr.write("\\nrecent diagnostic after reopening\\n")
      `,
    )
    mkdirSync(dirname(log), { recursive: true })
    writeFileSync(log, Buffer.alloc(2 * 1024 * 1024))
    const child = spawnCodexEnvoyStandby(bundle, 4242, "start-time", log)
    try {
      const [code] = await once(child, "exit")
      expect(code).toBe(0)
      expect(statSync(log).size).toBeLessThanOrEqual(1024 * 1024)
      expect(readFileSync(log, "utf8")).toEndWith("\nrecent diagnostic after reopening\n")
    } finally {
      child.kill()
    }
  })

  test("leaves stdout and a directly launched standby's stderr pipe uncapped", async () => {
    const standbyModule = resolve(import.meta.dir, "../src/codex/codex-standby.ts")
    const { bundle } = fakeBundle(
      "pipes",
      `
        import { installCodexStandbyLog } from ${JSON.stringify(standbyModule)}
        installCodexStandbyLog()
        process.stdout.write("o".repeat(1024 * 1024 + 1))
        process.stderr.write("e".repeat(1024 * 1024 + 1))
      `,
    )
    const child = Bun.spawn([process.execPath, bundle], { stdout: "pipe", stderr: "pipe" })
    try {
      const [stdout, stderr, code] = await Promise.all([
        new Response(child.stdout).text(),
        new Response(child.stderr).text(),
        child.exited,
      ])
      expect(code).toBe(0)
      expect(stdout).toBe("o".repeat(1024 * 1024 + 1))
      expect(stderr).toBe("e".repeat(1024 * 1024 + 1))
    } finally {
      child.kill()
      await child.exited
    }
  })

  test("reports a failed standby log write once to its callback and stderr error listener", async () => {
    const standbyModule = resolve(import.meta.dir, "../src/codex/codex-standby.ts")
    const out = join(root, "log-failure", "observed.json")
    const { bundle, log } = fakeBundle(
      "log-failure",
      `
        import { closeSync, writeFileSync } from "node:fs"
        import { installCodexStandbyLog } from ${JSON.stringify(standbyModule)}
        installCodexStandbyLog()
        let returned = false
        const observed = { callbacks: 0, errors: 0, callbackCode: null, errorCode: null, asynchronous: false }
        process.stderr.on("error", (error) => {
          observed.errors++
          observed.errorCode = error.code
          writeFileSync(${JSON.stringify(out)}, JSON.stringify(observed))
        })
        closeSync(process.stderr.fd)
        process.stderr.write("cannot write to the closed log\\n", (error) => {
          observed.callbacks++
          observed.callbackCode = error?.code
          observed.asynchronous = returned
        })
        returned = true
      `,
    )
    const child = spawnCodexEnvoyStandby(bundle, 4242, "start-time", log)
    try {
      const [code] = await once(child, "exit")
      expect(code).toBe(0)
      expect(JSON.parse(readFileSync(out, "utf8"))).toEqual({
        callbacks: 1,
        errors: 1,
        callbackCode: "EBADF",
        errorCode: "EBADF",
        asynchronous: true,
      })
    } finally {
      child.kill()
    }
  })
})

describe("a shared owner's standby startup failures", () => {
  const stops: (() => Promise<void>)[] = []
  afterEach(async () => {
    for (const stop of stops.splice(0).reverse()) await stop()
  }, 30_000)

  type Mode = "throw" | "error-exit" | "exit" | "zero" | "signal" | "hold" | "recover"
  const Snapshot = z.object({
    attempts: z.array(z.number()),
    stopped: z.boolean().optional(),
    published: z.boolean(),
    warnings: z.array(z.string()),
  })

  async function ownerFixture(name: string, initialMode: Mode) {
    const directory = join(root, name)
    const stateDirectory = join(directory, "state")
    const bundle = join(directory, "dist", "envoy-channel.js")
    mkdirSync(dirname(bundle), { recursive: true })
    const thread = "019a0f3c-5b1e-7d2a-9c4f-0b1d2e3f4a5b"
    const threadFile = sharedCodexRecordFile(stateDirectory, process.pid, thread)
    const generation = "standby-retry"
    const started = processStarted(process.pid)
    if (started === undefined) throw new Error("the test process's start cannot be read")
    const record = {
      codex_executable: null,
      codex_home: directory,
      codex_started: started,
      cwd: directory,
      generation,
      session_id: thread,
      source: "startup",
      transcript_path: null,
    }
    await writeSharedCodexRecord(threadFile, record)
    const hub = new FakeNatsServer()
    const registrations: string[] = []
    const registrationInstances: string[] = []
    const registry = new Map<
      string,
      { session_id: string; topics: string[]; client_instance_id?: string }
    >()
    const registryHistory: {
      method: "POST" | "DELETE"
      instance: string | null
      registeredInstance: string | null
    }[] = []
    const deregistrations: {
      session: string
      instance: string | null
      deleted: boolean
      registeredInstance: string | null
    }[] = []
    const listener = Bun.serve({
      port: 0,
      fetch: async (request) => {
        const url = new URL(request.url)
        if (request.method === "DELETE" && url.pathname.startsWith("/v1/sessions/")) {
          const session = decodeURIComponent(url.pathname.slice("/v1/sessions/".length))
          const instance = url.searchParams.get("client_instance_id")?.trim() || null
          const current = registry.get(session)
          // Match the listener's guard. An old instance cannot remove its successor's row.
          const deleted =
            current !== undefined &&
            (instance === null ||
              !current.client_instance_id ||
              current.client_instance_id === instance)
          if (deleted) registry.delete(session)
          const registeredInstance = registry.get(session)?.client_instance_id ?? null
          deregistrations.push({ session, instance, deleted, registeredInstance })
          if (session === thread)
            registryHistory.push({ method: "DELETE", instance, registeredInstance })
          return Response.json({ deleted })
        }
        if (request.method === "GET" && url.pathname.startsWith("/v1/interests/")) {
          const session = decodeURIComponent(url.pathname.slice("/v1/interests/".length))
          const current = registry.get(session)
          return current === undefined
            ? new Response(null, { status: 404 })
            : Response.json({ ...current, machine_id: "test" })
        }
        if (request.method !== "POST" || url.pathname !== "/v1/interests/subscribe")
          return new Response(null, { status: 404 })
        const body = (await request.json()) as {
          session_id: string
          topics: string[]
          client_instance_id?: string
        }
        registrations.push(body.session_id)
        registry.set(body.session_id, body)
        if (body.client_instance_id !== undefined)
          registrationInstances.push(body.client_instance_id)
        if (body.session_id === thread) {
          const instance = body.client_instance_id ?? null
          registryHistory.push({ method: "POST", instance, registeredInstance: instance })
        }
        return Response.json({
          ...body,
          machine_id: "test",
          delivery: consumerDelivery(body.session_id),
        })
      },
    })
    const config = join(directory, "envoy.json")
    writeFileSync(
      config,
      JSON.stringify({
        dispatch: { enabled: false },
        envoy: { enabled: true, token: fixtureSecret("standby"), url: listener.url.toString() },
      }),
    )
    const modulePath = (name: string) =>
      JSON.stringify(resolve(import.meta.dir, `../src/codex/${name}.ts`))
    writeFileSync(
      bundle,
      `
        import { spyOn } from "bun:test"
        import { ChildProcess } from "node:child_process"
        import { once } from "node:events"
        import * as fs from "node:fs"
        import * as timers from "node:timers/promises"
        import * as owners from ${modulePath("codex-owner")}
        import * as records from ${modulePath("codex-session-record")}
        import * as standbys from ${modulePath("codex-standby")}
        import { runCodexEnvoyServer, runCodexEnvoyStandby } from ${modulePath("codex-server")}
        import { exitProcess } from ${JSON.stringify(resolve(import.meta.dir, "../src/process-exit.ts"))}

        // The parent is the test runner rather than the stand-in app-server shell: its command
        // line reads as Codex's shared app server, to every check that reads one.
        const readFile = fs.readFileSync
        spyOn(fs, "readFileSync").mockImplementation((path, ...rest) =>
          path === "/proc/${process.pid}/cmdline" ? "codex\\0app-server\\0" : readFile(path, ...rest),
        )
        if (process.argv[2] === "--codex-standby") {
          await runCodexEnvoyStandby(Number(process.argv[3]), process.argv[4], false)
        } else {
          let now = 0
          let mode = ${JSON.stringify(initialMode)}
          let resume
          let child
          let published = false
          let looked = Promise.resolve()
          let shuttingDown = false
          let holdProvision = false
          let releaseProvision
          const attempts = []
          const warnings = []
          const children = []
          spyOn(performance, "now").mockImplementation(() => now)
          const write = process.stderr.write.bind(process.stderr)
          spyOn(process.stderr, "write").mockImplementation((chunk, ...args) => {
            const text = String(chunk)
            if (text.includes("Codex Envoy standby")) warnings.push(text.trim())
            return write(chunk, ...args)
          })
          const hasSeparateStandby = owners.hasSeparateStandby
          spyOn(owners, "hasSeparateStandby").mockImplementation((...args) => {
            let result = hasSeparateStandby(...args)
            if (holdProvision) {
              holdProvision = false
              const held = Promise.withResolvers()
              const original = result
              result = held.promise
              releaseProvision = () => held.resolve(original)
              void original.then(() => process.emit("SIGTERM"))
            }
            looked = result.then((seen) => { published = seen })
            return result
          })
          const readState = records.readSharedCodexState
          spyOn(records, "readSharedCodexState").mockImplementation(async (...args) => {
            const state = await readState(...args)
            if (shuttingDown && releaseProvision !== undefined) {
              // Resume the normal provision only after shutdown reaches its final record scan.
              const release = releaseProvision
              releaseProvision = undefined
              setImmediate(release)
            }
            return state
          })
          const spawn = standbys.spawnCodexEnvoyStandby
          spyOn(standbys, "spawnCodexEnvoyStandby").mockImplementation((...args) => {
            attempts.push(now)
            if (mode === "throw") throw new Error("synchronous spawn failure")
            if (mode === "recover") {
              child = spawn(...args)
              children.push(child)
              return child
            }
            child = new ChildProcess()
            const attempt = child
            const failure = mode
            queueMicrotask(() => {
              if (failure === "error-exit") {
                attempt.emit("error", new Error("asynchronous spawn failure"))
                attempt.emit("exit", 1, null)
              } else {
                attempt.emit("spawn")
                if (failure !== "hold")
                  attempt.emit("exit", failure === "zero" ? 0 : failure === "signal" ? null : 3,
                    failure === "signal" ? "SIGTERM" : null)
              }
            })
            return child
          })
          const delay = timers.setTimeout
          spyOn(timers, "setTimeout").mockImplementation(async (ms, value, options) => {
            if (ms !== 250 || options?.signal === undefined) return delay(ms, value, options)
            // Pause only the owner's record polls, after its asynchronous standby check.
            // Thread registration and the shutdown handoff keep their real clocks and I/O.
            await looked
            await Promise.resolve()
            const waiting = Promise.withResolvers()
            const abort = () => waiting.reject(options.signal.reason)
            resume = () => {
              options.signal.removeEventListener("abort", abort)
              waiting.resolve()
            }
            options.signal.addEventListener("abort", abort, { once: true })
            if (options.signal.aborted) abort()
            process.send({ attempts, published, warnings })
            await waiting.promise
            return value
          })
          process.on("message", async (command) => {
            now = command.time
            mode = command.mode ?? mode
            if (command.shutdown) {
              shuttingDown = true
              if (command.inFlight) {
                holdProvision = true
                resume()
              } else {
                process.emit("SIGTERM")
              }
              return
            }
            if (command.exit) child.emit("exit", 0, null)
            if (command.kill) {
              const exited = once(child, "exit")
              child.kill("SIGTERM")
              await exited
            }
            resume()
          })
          try {
            await runCodexEnvoyServer()
          } finally {
            if (shuttingDown) {
              process.send({ attempts, published, warnings, stopped: true })
            } else await Promise.all(children.map(async (child) => {
              if (child.exitCode !== null || child.signalCode !== null) return
              const exited = once(child, "exit")
              child.kill("SIGTERM")
              await exited
            }))
            process.disconnect()
          }
        }
        await exitProcess(0)
      `,
    )
    const snapshots: z.infer<typeof Snapshot>[] = []
    let polled = Promise.withResolvers<void>()
    const owner = Bun.spawn([process.execPath, bundle], {
      cwd: directory,
      env: {
        PATH: process.env["PATH"] ?? "",
        HOME: directory,
        TMPDIR: process.env["TMPDIR"] ?? directory,
        PLUGIN_DATA: stateDirectory,
        XDG_RUNTIME_DIR: directory,
        ENVOY_CONFIG_FILE: config,
        ENVOY_URL: listener.url.toString(),
        ENVOY_NATS_URL: hub.url,
        ...NO_TRANSPILER_CACHE,
      },
      stdin: "pipe",
      stdout: "ignore",
      stderr: "pipe",
      ipc: (message) => {
        snapshots.push(Snapshot.parse(message))
        polled.resolve()
        polled = Promise.withResolvers<void>()
      },
    })
    void owner.exited.then(() => polled.resolve())
    let shutdownRequested = false
    let stderr = ""
    const readStderr = (async () => {
      for await (const chunk of owner.stderr.pipeThrough(new TextDecoderStream())) stderr += chunk
    })()
    stops.push(async () => {
      await markSharedCodexThreadEnded(threadFile, generation)
      if (!shutdownRequested) owner.kill("SIGTERM")
      await owner.exited
      if (shutdownRequested) {
        await waitFor(
          async () =>
            (await currentOwner(join(stateDirectory, "codex-servers", String(process.pid)))) ===
            undefined,
          "the shutdown successor to stop after the thread ends",
          () => stderr,
          10_000,
        )
      }
      listener.stop(true)
      await hub.stop()
    })
    const snapshot = async (count: number) => {
      while (snapshots.length < count) {
        if (owner.exitCode !== null)
          throw new Error(`the owner exited ${owner.exitCode}; stderr: ${stderr}`)
        await polled.promise
      }
      const seen = snapshots[count - 1]
      if (seen === undefined) throw new Error("the owner's poll has no snapshot")
      return seen
    }
    const first = await snapshot(1)
    await waitFor(
      async () => registrations.includes(thread),
      "the live thread registered despite standby startup failure",
      () => stderr,
      10_000,
    )
    return {
      first,
      registrations,
      thread,
      registrationInstances,
      registryHistory,
      deregistrations,
      registeredInstance: () => registry.get(thread)?.client_instance_id,
      stderr: () => stderr,
      endWithLoadedSibling: async () => {
        const sibling = "loaded-sibling"
        await writeSharedCodexRecord(sharedCodexRecordFile(stateDirectory, process.pid, sibling), {
          ...record,
          session_id: sibling,
        })
        await markSharedCodexThreadEnded(threadFile, generation)
      },
      shutdown: async (inFlight: boolean, mode: Mode = "recover") => {
        let count = snapshots.length + 1
        shutdownRequested = true
        owner.send({ time: 250, mode, shutdown: true, inFlight })
        for (;;) {
          const seen = await snapshot(count++)
          if (seen.stopped === true) {
            await owner.exited
            await readStderr
            return seen
          }
        }
      },
      whoami: () =>
        callSharedCodexTool(
          join(stateDirectory, "codex-servers", String(process.pid)),
          { args: {}, name: "envoy_whoami", thread },
          AbortSignal.timeout(10_000),
        ),
      tick: async (time: number, options: { mode?: Mode; exit?: boolean; kill?: boolean } = {}) => {
        const count = snapshots.length + 1
        owner.send({ time, ...options })
        return snapshot(count)
      },
    }
  }

  test("backs off repeated spawn failures through owner polls, caps the delay, and recovers without duplicate standbys", async () => {
    const run = await ownerFixture("standby-pressure", "throw")
    expect(run.first.attempts).toEqual([0])
    expect(run.first.warnings).toHaveLength(1)
    let seen = run.first
    for (let now = 250; now <= 250_000; now += 250) seen = await run.tick(now)
    expect(seen.attempts).toEqual([
      0, 1_000, 3_000, 7_000, 15_000, 31_000, 63_000, 123_000, 183_000, 243_000,
    ])
    expect(seen.warnings).toHaveLength(seen.attempts.length)
    expect(run.registrations).toHaveLength(1)

    seen = await run.tick(302_750, { mode: "recover" })
    expect(seen.attempts).toHaveLength(10)
    seen = await run.tick(303_000)
    expect(seen.attempts.at(-1)).toBe(303_000)
    await waitFor(
      async () => {
        seen = await run.tick(303_000)
        return seen.published
      },
      "the recovered standby's real ownership entry",
      () => JSON.stringify(seen),
      10_000,
    )
    expect(seen.published).toBe(true)
    for (let now = 303_250; now <= 305_000; now += 250) seen = await run.tick(now)
    expect(seen.attempts).toHaveLength(11)
    expect(seen.warnings).toHaveLength(10)

    // Publication, not the successful spawn, cleared the old ten-failure history.
    seen = await run.tick(305_250, { kill: true, mode: "throw" })
    expect(seen.attempts.at(-1)).toBe(305_250)
    expect(seen.warnings.at(-1)).toContain("trying again in 1 s")
    seen = await run.tick(306_000)
    expect(seen.attempts).toHaveLength(12)
    seen = await run.tick(306_250)
    expect(seen.attempts).toHaveLength(13)
    expect(seen.warnings.at(-1)).toContain("trying again in 2 s")
  }, 60_000)

  test("counts overlapping error and exit once, and treats every unpublished exit as a failed start", async () => {
    const run = await ownerFixture("standby-events", "error-exit")
    expect(run.first.attempts).toEqual([0])
    expect(run.first.warnings).toHaveLength(1)
    let seen = await run.tick(750)
    expect(seen.attempts).toEqual([0])
    seen = await run.tick(1_000, { mode: "exit" })
    expect(seen.attempts).toEqual([0, 1_000])
    expect(seen.warnings).toHaveLength(2)
    seen = await run.tick(2_750)
    expect(seen.attempts).toHaveLength(2)
    seen = await run.tick(3_000, { mode: "zero" })
    expect(seen.warnings.at(-1)).toContain("trying again in 4 s")
    seen = await run.tick(7_000, { mode: "signal" })
    expect(seen.warnings.at(-1)).toContain("trying again in 8 s")
    seen = await run.tick(15_000, { mode: "hold" })
    expect(seen.attempts).toHaveLength(5)
    expect(seen.warnings).toHaveLength(4)
    // A spawn held unpublished beyond a minute is still not a successful standby.
    seen = await run.tick(80_000)
    expect(seen.attempts).toHaveLength(5)
    seen = await run.tick(80_250, { exit: true, mode: "throw" })
    expect(seen.attempts).toHaveLength(5)
    expect(seen.warnings).toHaveLength(5)
    expect(seen.warnings.at(-1)).toContain("trying again in 16 s")
    seen = await run.tick(96_000)
    expect(seen.attempts).toHaveLength(5)
    seen = await run.tick(96_250)
    expect(seen.attempts).toHaveLength(6)
    expect(seen.warnings).toHaveLength(6)
    expect(seen.warnings.at(-1)).toContain("trying again in 32 s")
    expect(run.registrations).toHaveLength(1)
  }, 30_000)

  for (const inFlight of [false, true]) {
    test(`shutdown bypasses standby backoff${inFlight ? " after an in-flight normal provision" : ""} and keeps a loaded thread reachable`, async () => {
      const run = await ownerFixture(`shutdown-backoff-${inFlight}`, "throw")
      expect(run.first.attempts).toEqual([0])
      expect(run.registrations).toEqual([run.thread])
      await waitFor(
        () =>
          run.whoami().then(
            () => true,
            () => false,
          ),
        "the original loaded thread's runtime before shutdown",
        () => JSON.stringify(run.registryHistory),
        10_000,
      )
      const firstInstance = run.registeredInstance()
      if (firstInstance === undefined) throw new Error("the original thread has no registration")
      expect(firstInstance).toMatch(/^[0-9a-f]{32}$/)
      const stopped = await run.shutdown(inFlight)
      expect(stopped.stopped).toBe(true)
      expect(stopped.attempts).toEqual([0, 250])
      await waitFor(
        async () => run.registrations.length === 2,
        "the real shutdown successor to register the loaded thread",
        () => JSON.stringify(stopped),
        10_000,
      )
      expect(run.registrations).toEqual([run.thread, run.thread])
      await waitFor(
        () =>
          run.whoami().then(
            () => true,
            () => false,
          ),
        "the loaded thread's runtime on the shutdown successor",
        () => JSON.stringify(stopped),
        10_000,
      )
      expect(await run.whoami()).toMatchObject({ session_id: run.thread })
      const successorInstance = run.registeredInstance()
      if (successorInstance === undefined) throw new Error("the successor has no registration")
      expect(successorInstance).toMatch(/^[0-9a-f]{32}$/)
      expect(successorInstance).not.toBe(firstInstance)
      expect(run.registrationInstances).toEqual([firstInstance, successorInstance])
      // Record every registry mutation, not only the final row after a possible delivery gap.
      expect(run.registryHistory.map(({ registeredInstance }) => registeredInstance)).not.toContain(
        null,
      )
      for (const deletion of run.deregistrations) {
        expect(deletion).toEqual({
          session: run.thread,
          instance: firstInstance,
          deleted: false,
          registeredInstance: successorInstance,
        })
      }
      expect(await run.whoami()).toMatchObject({ session_id: run.thread })
      expect(run.registeredInstance()).toBe(successorInstance)
    }, 30_000)
  }

  test("shutdown bounds a live standby that never publishes and reports the failed handoff", async () => {
    const run = await ownerFixture("shutdown-never-publishes", "throw")
    await waitFor(
      () =>
        run.whoami().then(
          () => true,
          () => false,
        ),
      "the original runtime before the unpublished successor attempt",
      () => run.stderr(),
      10_000,
    )
    const firstInstance = run.registeredInstance()
    if (firstInstance === undefined) throw new Error("the original thread has no registration")
    const before = performance.now()
    const stopped = await run.shutdown(false, "hold")
    expect(performance.now() - before).toBeLessThan(10_000)
    expect(stopped.stopped).toBe(true)
    expect(stopped.attempts).toEqual([0, 250])
    expect(stopped.published).toBe(false)
    expect(run.stderr()).toContain("Codex Envoy standby did not publish")
    expect(run.stderr()).toContain("shutdown startup deadline")
    expect(run.registrations).toEqual([run.thread])
    expect(run.registeredInstance()).toBeUndefined()
    expect(run.deregistrations).toEqual([
      {
        session: run.thread,
        instance: firstInstance,
        deleted: true,
        registeredInstance: null,
      },
    ])
  }, 30_000)

  test("an ended thread deregisters before a loaded sibling's unpublished successor reaches its deadline", async () => {
    const run = await ownerFixture("shutdown-ended-before-deadline", "throw")
    await waitFor(
      () =>
        run.whoami().then(
          () => true,
          () => false,
        ),
      "the original runtime before its end marker",
      () => run.stderr(),
      10_000,
    )
    const firstInstance = run.registeredInstance()
    if (firstInstance === undefined) throw new Error("the original thread has no registration")
    await run.endWithLoadedSibling()
    let settled = false
    const stopping = run.shutdown(false, "hold").then((result) => {
      settled = true
      return result
    })
    try {
      await waitFor(
        async () => run.deregistrations.some(({ deleted }) => deleted),
        "the ended thread to leave while its sibling's successor is still starting",
        () => JSON.stringify(run.registryHistory),
        2_000,
      )
      expect(settled).toBe(false)
      expect(run.deregistrations).toEqual([
        {
          session: run.thread,
          instance: firstInstance,
          deleted: true,
          registeredInstance: null,
        },
      ])
    } finally {
      await stopping
    }
    expect(run.stderr()).toContain("shutdown startup deadline")
  }, 30_000)
})

describe("a standby still waiting for ownership when Codex stops the app server", () => {
  const channelEntry = resolve(import.meta.dir, "..", "bin", "envoy-channel.ts")
  const stops: (() => Promise<void>)[] = []
  afterEach(async () => {
    for (const stop of stops.splice(0).reverse()) await stop()
  }, 30_000)

  /** A stand-in app server with one loaded thread, whose registration an owner that stopped while
   *  the thread was loaded kept for its standby, and that standby, waiting for ownership while the
   *  test process stays elected. Resolves once the standby has stood by and seen the loaded thread
   *  twice. From the moment the row sends the standby a pid, the standby cannot read its start. */
  async function standingBy(name: string) {
    const directory = join(root, name)
    const stateDirectory = join(directory, "state")
    mkdirSync(stateDirectory, { recursive: true })
    // `sh -c <script> app-server`: the arguments after the script name Codex's shared app server
    // (`sharedAppServer`), and the shell waits on its standard input until the row kills it.
    const app = Bun.spawn(["sh", "-c", "read -r _", "app-server"], {
      stdin: "pipe",
      stdout: "ignore",
      stderr: "ignore",
    })
    stops.push(async () => {
      if (app.exitCode === null && app.signalCode === null) app.kill("SIGKILL")
      await app.exited
    })
    const appServerStart = processStarted(app.pid)
    if (appServerStart === undefined)
      throw new Error("the stand-in app server's start cannot be read")
    const thread = "019a0f3c-5b1e-7d2a-9c4f-0b1d2e3f4a5b"
    const threadFile = sharedCodexRecordFile(stateDirectory, app.pid, thread)
    const generation = "kept-for-the-standby"
    await writeSharedCodexRecord(threadFile, {
      codex_executable: null,
      codex_home: directory,
      codex_started: appServerStart,
      cwd: directory,
      generation,
      session_id: thread,
      source: "startup",
      transcript_path: null,
    })
    // What an owner that stopped while the thread was loaded keeps for its standby: the
    // registration's cleanup evidence, with no DELETE sent.
    const instance = "d".repeat(32)
    await recordSharedCodexRegistration(threadFile, generation, instance)
    const registration = `${threadFile}.${instance}.registration`
    // That owner stays elected while it releases its relay, so the standby waits for ownership.
    const serversDirectory = codexServersDirectory(stateDirectory, app.pid)
    const owner = await registerServer(
      serversDirectory,
      process.pid,
      processStarted(process.pid) ?? null,
    )
    stops.push(() => unregisterServer(serversDirectory, owner))
    const deregistrations: { session: string; instance: string | null }[] = []
    const listener = Bun.serve({
      port: 0,
      fetch: (request) => {
        const url = new URL(request.url)
        if (request.method !== "DELETE" || !url.pathname.startsWith("/v1/sessions/"))
          return new Response(null, { status: 404 })
        deregistrations.push({
          session: decodeURIComponent(url.pathname.slice("/v1/sessions/".length)),
          instance: url.searchParams.get("client_instance_id"),
        })
        return new Response(null, { status: 200 })
      },
    })
    stops.push(async () => {
      listener.stop(true)
    })
    const config = join(directory, "envoy.json")
    writeFileSync(
      config,
      JSON.stringify({
        dispatch: { enabled: false },
        envoy: { enabled: true, token: fixtureSecret("standby"), url: listener.url.toString() },
      }),
    )
    // Each look the standby takes at the thread records, with how many threads were loaded; and
    // the start of the pid the row sends, which reads from then on as when neither /proc nor ps
    // can be read.
    const preload = join(directory, "looks.ts")
    writeFileSync(
      preload,
      `
        import { spyOn } from "bun:test"
        import * as records from ${JSON.stringify(resolve(import.meta.dir, "../src/codex/codex-session-record.ts"))}
        import * as identity from ${JSON.stringify(resolve(import.meta.dir, "../src/session-identity.ts"))}
        const read = records.readSharedCodexState
        spyOn(records, "readSharedCodexState").mockImplementation(async (...args) => {
          const state = await read(...args)
          process.send?.(state.live.size)
          return state
        })
        let unreadable
        const started = identity.processStarted
        spyOn(identity, "processStarted").mockImplementation((pid) =>
          pid === unreadable ? undefined : started(pid),
        )
        process.on("message", (pid) => {
          unreadable = pid
        })
      `,
    )
    let loadedLooks = 0
    const standby = Bun.spawn(
      [
        process.execPath,
        "--preload",
        preload,
        channelEntry,
        "--codex-standby",
        String(app.pid),
        appServerStart,
      ],
      {
        cwd: directory,
        env: {
          PATH: process.env["PATH"] ?? "",
          HOME: directory,
          TMPDIR: process.env["TMPDIR"] ?? directory,
          PLUGIN_DATA: stateDirectory,
          XDG_RUNTIME_DIR: directory,
          ENVOY_CONFIG_FILE: config,
          ENVOY_URL: listener.url.toString(),
          ...NO_TRANSPILER_CACHE,
        },
        stdin: "ignore",
        stdout: "ignore",
        stderr: "pipe",
        ipc: (loaded) => {
          if (loaded === 1) loadedLooks++
        },
      },
    )
    stops.push(async () => {
      if (standby.exitCode === null && standby.signalCode === null) standby.kill("SIGKILL")
      await standby.exited
    })
    let stderr = ""
    void (async () => {
      for await (const chunk of standby.stderr.pipeThrough(new TextDecoderStream())) stderr += chunk
    })()
    const state = () =>
      `deregistrations ${JSON.stringify(deregistrations)}; standby exit ${standby.exitCode}; stderr:\n${stderr}`

    await waitFor(
      async () => loadedLooks >= 2 && (await hasStandbyServer(serversDirectory, owner)),
      "the standby to stand by for ownership and see the loaded thread twice",
      state,
      10_000,
    )
    return {
      app,
      appServerStart,
      thread,
      instance,
      registration,
      serversDirectory,
      owner,
      deregistrations,
      standby,
      stderr: () => stderr,
      state,
    }
  }

  test("deregisters the loaded thread an owner kept registered for it, then exits", async () => {
    const {
      app,
      thread,
      instance,
      registration,
      serversDirectory,
      owner,
      deregistrations,
      standby,
      state,
    } = await standingBy("app-server-stops")
    // While the app server runs, the thread is loaded and its registration is the owner's to keep.
    expect(await currentOwner(serversDirectory)).toEqual(owner)
    expect(deregistrations).toEqual([])
    expect(existsSync(registration)).toBe(true)
    expect(standby.exitCode).toBeNull()

    app.kill("SIGKILL")
    await app.exited
    // The thread leaves the Agents page within 10 s of the app server's exit.
    await waitFor(
      async () => deregistrations.length > 0,
      "the DELETE of the thread the stopped owner kept registered",
      state,
      10_000,
    )
    await waitFor(async () => standby.exitCode !== null, "the standby to exit", state, 10_000)
    expect(standby.exitCode).toBe(0)
    expect(deregistrations).toEqual([{ session: thread, instance }])
    expect(existsSync(registration)).toBe(false)
  })

  test("a standby that exits while the app server runs deletes no registration", async () => {
    const {
      app,
      appServerStart,
      registration,
      serversDirectory,
      owner,
      deregistrations,
      standby,
      state,
    } = await standingBy("standby-stops-first")

    standby.kill("SIGTERM")
    await waitFor(async () => standby.exitCode !== null, "the standby to exit", state, 10_000)
    expect(standby.exitCode).toBe(0)
    // The app server runs on, so its thread may be loaded: the registration stays the owner's.
    expect(deregistrations).toEqual([])
    expect(existsSync(registration)).toBe(true)
    expect(app.exitCode).toBeNull()
    expect(processStarted(app.pid)).toBe(appServerStart)
    expect(await currentOwner(serversDirectory)).toEqual(owner)
  })

  test("a standby that cannot read the app server's start deletes no registration", async () => {
    const { app, appServerStart, registration, deregistrations, standby, stderr, state } =
      await standingBy("app-server-start-unreadable")

    // The standby takes a start it cannot read as the app server gone, and stops; the app server
    // runs on, so its thread may be loaded.
    standby.send(app.pid)
    await waitFor(async () => standby.exitCode !== null, "the standby to exit", state, 10_000)
    expect(standby.exitCode).toBe(0)
    expect(deregistrations).toEqual([])
    expect(existsSync(registration)).toBe(true)
    expect(app.exitCode).toBeNull()
    expect(processStarted(app.pid)).toBe(appServerStart)
    await waitFor(
      async () => stderr().includes(`could not read whether Codex app server ${app.pid} exited`),
      "the standby's warning that the registrations stay",
      state,
      10_000,
    )
  })
})

describe("a thread whose runtime ended in failure", () => {
  test("starts again after 1 s, then 2, 4 and so on to a minute, and afresh at a new load or after a long run", () => {
    let now = 0
    const backoff = new ThreadStartBackoff(() => now)
    const live = (generation: string) => new Map([["t", { generation }]])
    expect(backoff.mayStart("t")).toBe(true)
    const waits = [1, 2, 3, 4, 5, 6, 7, 8].map(() => {
      const wait = backoff.failed("t", "g1", now)
      expect(backoff.mayStart("t")).toBe(false)
      now += wait - 1
      expect(backoff.mayStart("t")).toBe(false)
      now += 1
      expect(backoff.mayStart("t")).toBe(true)
      return wait
    })
    expect(waits).toEqual([1_000, 2_000, 4_000, 8_000, 16_000, 32_000, 60_000, 60_000])
    // The same load keeps its count; a new load starts it again.
    backoff.forgetChanged(live("g1"))
    expect(backoff.failed("t", "g1", now)).toBe(60_000)
    backoff.forgetChanged(live("g2"))
    expect(backoff.mayStart("t")).toBe(true)
    expect(backoff.failed("t", "g2", now)).toBe(1_000)
    // A runtime that ran past the longest wait failed afresh.
    const startedAt = now
    now += 60_001
    expect(backoff.failed("t", "g2", startedAt)).toBe(1_000)
    // One that ended without failing clears the count.
    backoff.ended("t")
    expect(backoff.mayStart("t")).toBe(true)
    expect(backoff.failed("t", "g2", now)).toBe(1_000)
  })
})

describe("cleanup of ended shared registrations", () => {
  isolatePaneEnvironment()
  restoreEnvironment(["ENVOY_URL", "ENVOY_NATS_URL", "ENVOY_INBOUND"])
  const stops: (() => void)[] = []
  afterEach(() => {
    for (const stop of stops.splice(0).reverse()) stop()
  })

  async function cleanupFixture(name: string) {
    const directory = join(root, name)
    const stateDirectory = join(directory, "state")
    const pid = 424242
    const started = "cleanup-start"
    const thread = "01a1-cleanup"
    const threadFile = sharedCodexRecordFile(stateDirectory, pid, thread)
    mkdirSync(dirname(threadFile), { recursive: true })
    const record = {
      codex_executable: null,
      codex_home: directory,
      codex_started: started,
      cwd: directory,
      generation: "g1",
      session_id: thread,
      source: "startup",
      transcript_path: null,
    }
    await writeSharedCodexRecord(threadFile, record)
    await markSharedCodexThreadEnded(threadFile, record.generation)
    let now = 0
    const clock = spyOn(performance, "now").mockImplementation(() => now)
    stops.push(() => clock.mockRestore())
    const realSettings = sessionSettings.sessionSettings
    const settingsReads = spyOn(sessionSettings, "sessionSettings").mockImplementation(realSettings)
    stops.push(() => settingsReads.mockRestore())
    const realCreateClient = envoyTransport.createEnvoyClient
    const clients = spyOn(envoyTransport, "createEnvoyClient").mockImplementation(realCreateClient)
    stops.push(() => clients.mockRestore())
    let failing = true
    const attempts: { time: number; instance: string | null }[] = []
    const warnings: string[] = []
    const listener = Bun.serve({
      port: 0,
      fetch: async (request) => {
        const url = new URL(request.url)
        if (request.method !== "DELETE" || !url.pathname.startsWith("/v1/sessions/"))
          return new Response(null, { status: 404 })
        const instance = url.searchParams.get("client_instance_id")
        attempts.push({
          instance,
          time: now,
        })
        if (failing) return Response.json({ error: "listener unavailable" }, { status: 503 })
        return new Response(null, { status: 200 })
      },
    })
    stops.push(() => listener.stop(true))
    process.env["ENVOY_URL"] = listener.url.toString()
    process.env["ENVOY_NATS_URL"] = ""
    process.env["ENVOY_INBOUND"] = "nats"
    const config = join(directory, "envoy.json")
    writeFileSync(
      config,
      JSON.stringify({
        dispatch: { enabled: false },
        envoy: {
          enabled: true,
          token: fixtureSecret("cleanup"),
          url: listener.url.toString(),
        },
      }),
    )
    const options = {
      configFile: { error: null, path: config },
      warn: (text: string) => warnings.push(text),
    }
    const backoff = new ThreadStartBackoff()
    return {
      threadFile,
      collect: async () => {
        const state = await readSharedCodexState(stateDirectory, pid, started)
        await reclaimEndedSharedCodexRecords(stateDirectory, pid, started, state, {
          owns: async () => true,
          hasRuntime: () => false,
        })
      },
      attempts,
      clients: () => clients.mock.calls.length,
      leave: async (instance: string) => {
        await recordSharedCodexRegistration(threadFile, record.generation, instance)
        return `${threadFile}.${instance}.registration`
      },
      recover: () => {
        failing = false
      },
      scan: async () => {
        const state = await readSharedCodexState(stateDirectory, pid, started)
        await cleanEndedSharedRegistrations(state.endedRegistrations, options, backoff)
      },
      settingsReads: () => settingsReads.mock.calls.length,
      time: (time: number) => {
        now = time
      },
      warnings,
    }
  }

  test("a failed DELETE retains cleanup evidence and the ended record until a successful retry", async () => {
    const run = await cleanupFixture("cleanup-before-collection")
    const registration = await run.leave("f".repeat(32))
    await run.scan()
    await run.collect()
    expect(existsSync(registration)).toBe(true)
    expect(existsSync(run.threadFile)).toBe(true)
    run.recover()
    run.time(60_000)
    await run.scan()
    await run.collect()
    expect(existsSync(registration)).toBe(false)
    expect(existsSync(run.threadFile)).toBe(false)
  })

  test("backs off failed DELETEs through repeated scans, caps the delay, and recovers when the listener returns", async () => {
    const run = await cleanupFixture("cleanup-pressure")
    const instance = "a".repeat(32)
    const file = await run.leave(instance)
    // Drive the owner's 250 ms scans without waiting through a real listener outage.
    for (let now = 0; now <= 250_000; now += 250) {
      run.time(now)
      await run.scan()
    }
    expect(run.attempts.length).toBeGreaterThan(3)
    expect(run.attempts[0]?.time).toBe(0)
    expect(run.attempts[1]?.time).toBeLessThan(60_000)
    let previousWait = 0
    for (let index = 1; index < run.attempts.length; index += 1) {
      const wait = (run.attempts[index]?.time ?? 0) - (run.attempts[index - 1]?.time ?? 0)
      expect(wait).toBeGreaterThanOrEqual(1_000)
      expect(wait).toBeLessThanOrEqual(60_000)
      if (previousWait < 60_000) expect(wait).toBeGreaterThan(previousWait)
      else expect(wait).toBe(previousWait)
      previousWait = wait
    }
    expect(previousWait).toBe(60_000)
    expect(run.attempts.every((attempt) => attempt.instance === instance)).toBe(true)
    expect(run.settingsReads()).toBe(run.attempts.length)
    expect(run.clients()).toBe(run.attempts.length)
    expect(run.warnings.length).toBe(run.attempts.length)
    expect(existsSync(file)).toBe(true)

    const failures = run.attempts.length
    run.recover()
    for (let now = 250_250; now <= 310_000 && existsSync(file); now += 250) {
      run.time(now)
      await run.scan()
    }
    expect(existsSync(file)).toBe(false)
    expect(run.attempts.length).toBe(failures + 1)
    expect(run.settingsReads()).toBe(run.attempts.length)
    expect(run.clients()).toBe(run.attempts.length)
    expect(run.warnings.length).toBe(failures)
    await run.scan()
    expect(run.attempts.length).toBe(failures + 1)
  })

  test("tries a new client instance immediately and forgets successful or missing registrations", async () => {
    const run = await cleanupFixture("cleanup-instances")
    const oldInstance = "b".repeat(32)
    const newInstance = "c".repeat(32)
    const oldFile = await run.leave(oldInstance)
    await run.scan()
    await run.scan()
    expect(run.attempts.map(({ instance }) => instance)).toEqual([oldInstance])

    await run.leave(newInstance)
    await run.scan()
    expect(run.attempts.map(({ instance }) => instance)).toEqual([oldInstance, newInstance])
    rmSync(oldFile)
    await run.scan()
    await run.leave(oldInstance)
    await run.scan()
    expect(run.attempts.map(({ instance }) => instance)).toEqual([
      oldInstance,
      newInstance,
      oldInstance,
    ])

    run.recover()
    run.time(60_000)
    await run.scan()
    const recovered = run.attempts.length
    expect(recovered).toBe(5)
    await run.leave(newInstance)
    await run.scan()
    expect(run.attempts.length).toBe(recovered + 1)
    expect(run.attempts.at(-1)?.instance).toBe(newInstance)
    expect(run.settingsReads()).toBe(run.attempts.length)
    expect(run.warnings.length).toBe(3)
  })
})

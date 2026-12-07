import { type ChildProcess, spawn } from "node:child_process"
import {
  closeSync,
  fchmodSync,
  fstatSync,
  ftruncateSync,
  mkdirSync,
  openSync,
  readSync,
  statSync,
  writeFileSync,
} from "node:fs"
import { dirname, join } from "node:path"
import { mcpServers } from "../../codex/.codex-plugin/plugin.json" with { type: "json" }

/** The most a running standby's log keeps. */
const STANDBY_LOG_LIMIT_BYTES = 1024 * 1024
const STANDBY_LOG_TRUNCATED = "[Codex Envoy standby log: older diagnostics removed]\n"

/** The standby's log, beside the entries of the app server's plugin servers: no process reads a
 *  detached standby's stderr, so a standby that fails before it publishes says why here. */
export function codexStandbyLogFile(serversDirectory: string): string {
  return join(serversDirectory, "standby.log")
}

/** Opens the standby's log for appending, or afresh when it has reached its limit. */
function openStandbyLog(file: string): number {
  mkdirSync(dirname(file), { recursive: true, mode: 0o700 })
  let size = 0
  try {
    size = statSync(file).size
  } catch {
    // No log yet.
  }
  const log = openSync(file, "a+", 0o600)
  try {
    if (size >= STANDBY_LOG_LIMIT_BYTES) ftruncateSync(log, 0)
    fchmodSync(log, 0o600)
    return log
  } catch (error) {
    closeSync(log)
    throw error
  }
}

type WriteCallback = (error?: Error | null) => void
type Write = (chunk: unknown, encoding?: unknown, callback?: unknown) => boolean

/**
 * Installs before scrubProcessStreams, in the detached child only: the scrub still runs first.
 * Synchronous file writes keep the bound without a logger in the spawning hook or MCP process.
 * Pipes (including a directly launched standby's stderr) keep their ordinary stream behavior.
 */
export function installCodexStandbyLog(): void {
  const fd = process.stderr.fd
  if (!fstatSync(fd).isFile()) return
  const write = process.stderr.write.bind(process.stderr) as Write
  const append = (chunk: string | NodeJS.ArrayBufferView, encoding: BufferEncoding): void => {
    const bytes = typeof chunk === "string" ? Buffer.byteLength(chunk, encoding) : chunk.byteLength
    const size = fstatSync(fd).size
    if (size + bytes <= STANDBY_LOG_LIMIT_BYTES) {
      writeFileSync(fd, chunk, { encoding })
      return
    }

    const room = STANDBY_LOG_LIMIT_BYTES - STANDBY_LOG_TRUNCATED.length
    const incoming =
      typeof chunk === "string"
        ? Buffer.from(chunk, encoding)
        : Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength)
    const recent = incoming.subarray(-room)
    // Keep the previous half on a small overflow, so repeated warnings do not copy the whole log.
    const keep = Math.min(size, Math.floor(room / 2), room - recent.length)
    const tail = Buffer.allocUnsafe(keep)
    let read = 0
    while (read < keep) {
      const count = readSync(fd, tail, read, keep - read, size - keep + read)
      if (count === 0) break
      read += count
    }
    ftruncateSync(fd, 0)
    writeFileSync(fd, STANDBY_LOG_TRUNCATED)
    writeFileSync(fd, tail.subarray(0, read))
    writeFileSync(fd, recent)
  }

  process.stderr.write = (chunk: unknown, encoding?: unknown, callback?: unknown): boolean => {
    // Let the native stream reject invalid calls and writes after end, with its usual errors.
    if (
      process.stderr.destroyed ||
      process.stderr.writableEnded ||
      (typeof chunk !== "string" && !ArrayBuffer.isView(chunk)) ||
      (encoding !== undefined &&
        encoding !== null &&
        typeof encoding !== "function" &&
        typeof encoding !== "string") ||
      (typeof chunk === "string" &&
        typeof encoding === "string" &&
        encoding !== "" &&
        !Buffer.isEncoding(encoding)) ||
      (callback !== undefined && callback !== null && typeof callback !== "function")
    )
      return write(chunk, encoding, callback)
    const done = (
      typeof encoding === "function"
        ? encoding
        : typeof callback === "function"
          ? callback
          : undefined
    ) as WriteCallback | undefined
    try {
      append(
        // ArrayBuffer.isView validates the view that node:fs accepts at this boundary.
        chunk as string | NodeJS.ArrayBufferView,
        typeof chunk === "string" && typeof encoding === "string" && encoding !== ""
          ? (encoding as BufferEncoding)
          : "utf8",
      )
    } catch (error) {
      process.nextTick(() => {
        done?.(error as Error)
        process.stderr.emit("error", error)
      })
      return false
    }
    // A completed synchronous file write has no pending bytes and therefore no backpressure.
    if (done !== undefined) process.nextTick(done)
    return true
  }
}

/** Start the same owner code outside the process group Codex may stop with its MCP child. Its
 *  stderr goes to `logFile` (`codexStandbyLogFile`). */
export function spawnCodexEnvoyStandby(
  bundlePath: string,
  codexPid: number,
  appServerStart: string,
  logFile: string,
  hookStateDirectory?: string,
): ChildProcess {
  const args = [bundlePath, "--codex-standby", String(codexPid), appServerStart]
  let env: NodeJS.ProcessEnv | undefined
  if (hookStateDirectory !== undefined) {
    args.push("--from-hook")
    // A hook inherits more than an MCP server. Give its child only the plugin's MCP environment,
    // the usual process-launch variables, and the private state directory Codex gave the hook.
    env = { PLUGIN_DATA: hookStateDirectory }
    for (const name of [
      "HOME",
      "PATH",
      "USER",
      "TMPDIR",
      "TEMP",
      "TMP",
      "LANG",
      "LC_ALL",
      ...mcpServers.envoy.env_vars,
    ]) {
      const value = process.env[name]
      if (value !== undefined) env[name] = value
    }
  }
  const log = openStandbyLog(logFile)
  try {
    const child = spawn(process.execPath, args, {
      cwd: dirname(dirname(bundlePath)),
      detached: true,
      stdio: ["ignore", "ignore", log],
      ...(env === undefined ? {} : { env }),
    })
    child.unref()
    return child
  } finally {
    // The child holds its own copy of the descriptor.
    closeSync(log)
  }
}

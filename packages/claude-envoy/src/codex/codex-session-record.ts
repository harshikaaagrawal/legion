import { spawnSync } from "node:child_process"
import { readFileSync, readlinkSync, unwatchFile, watchFile } from "node:fs"
import { access, mkdir, readdir, readFile, rename, rm, utimes, writeFile } from "node:fs/promises"
import { homedir } from "node:os"
import { basename, dirname, join } from "node:path"
import { hasErrnoCode } from "@legion/envoy-client/errors"
import { z } from "zod"
import { PS_OPTIONS, processExists, processStarted } from "../session-identity"
import { pruneStateDirectory, writeAtomicStateFile } from "../session-state"
import { codexServersDirectory, withSharedCodexMutation } from "./codex-owner"
import { threadIdShape } from "./codex-thread-id"

/**
 * How the Codex plugin's MCP server learns which session it serves.
 *
 * The MCP server and the hooks run as children of the Codex process, but only hooks know the id
 * before a thread makes a tool call. SessionStart writes a shared thread's record under the
 * process id and thread id. In a process with one session, it writes one record that moves to
 * the next thread on /new.
 */
export const CodexSessionRecord = z.object({
  session_id: z.string().min(1),
  transcript_path: z.string().nullable(),
  codex_home: z.string().min(1),
  cwd: z.string().min(1),
  source: z.string().nullable(),
  /** One load of a shared thread. An ended marker from a previous load cannot stop this one. */
  generation: z.string().optional(),
  /** The `codex` binary the session runs (`/proc/<pid>/exe`), or null where it cannot be read. */
  codex_executable: z.string().nullable(),
  /** When the `codex` process started (`processStarted`: `/proc/<pid>/stat`, or `ps` where there
   *  is no /proc). A record whose start is not the server's parent's was written by an earlier
   *  process that had the same id, and names nothing the server runs under; the hook writes no
   *  record where the start cannot be read. Null only in a record of an earlier build. */
  codex_started: z.string().nullable().default(null),
})
export type CodexSessionRecord = z.infer<typeof CodexSessionRecord>

/** The file the record for the `codex` process `pid` lives in. */
export function codexSessionRecordFile(stateDirectory: string, pid: number): string {
  return join(stateDirectory, "codex-sessions", `${pid}.json`)
}

function sharedCodexRecordsDirectory(stateDirectory: string, pid: number): string {
  return join(stateDirectory, "codex-sessions", String(pid))
}

export function sharedCodexRecordFile(stateDirectory: string, pid: number, thread: string): string {
  if (!threadIdShape(thread)) throw new Error("Codex supplied an invalid thread id")
  return join(sharedCodexRecordsDirectory(stateDirectory, pid), `${thread}.json`)
}

/** All reusable thread paths are changed under the same app-server-incarnation gate. */
export function sharedCodexMutationDirectory(file: string, started: string): string {
  const pid = Number(basename(dirname(file)))
  const stateDirectory = dirname(dirname(dirname(file)))
  return join(
    codexServersDirectory(stateDirectory, pid),
    `mutations-${encodeURIComponent(started)}`,
  )
}

export async function writeSharedCodexRecord(
  file: string,
  record: CodexSessionRecord & { generation: string },
  signal?: AbortSignal,
): Promise<void> {
  if (record.codex_started === null)
    throw new Error("a shared Codex record must name its process start")
  // Never remove markers here: this load's end hook may already have captured its generation.
  await withSharedCodexMutation(
    sharedCodexMutationDirectory(file, record.codex_started),
    () => writeCodexSessionRecord(file, record),
    signal,
  )
}

export function sharedCodexEndedFile(file: string, generation: string): string {
  return `${file}.${Buffer.from(generation).toString("hex")}.ended`
}

/** SessionEnd takes no gate or remote dependency, and cannot resurrect a pruned directory. */
export async function markSharedCodexThreadEnded(file: string, generation: string): Promise<void> {
  try {
    await writeFile(sharedCodexEndedFile(file, generation), "", { flag: "wx", mode: 0o600 })
  } catch (error) {
    if (!hasErrnoCode(error, "EEXIST") && !hasErrnoCode(error, "ENOENT")) throw error
  }
}

export async function sharedCodexThreadEnded(file: string, generation: string): Promise<boolean> {
  try {
    await access(sharedCodexEndedFile(file, generation))
    return true
  } catch (error) {
    if (!hasErrnoCode(error, "ENOENT")) throw error
    return false
  }
}

export async function sharedCodexRecordActive(file: string, generation: string): Promise<boolean> {
  return (
    (await readCodexSessionRecord(file))?.generation === generation &&
    !(await sharedCodexThreadEnded(file, generation))
  )
}

/** Persist one instance's cleanup evidence. Runtime callers must use the fenced publication
 * below; this primitive also lets recovery tests plant evidence left by a previous owner. */
export async function recordSharedCodexRegistration(
  threadFile: string,
  generation: string,
  clientInstanceID: string,
): Promise<void> {
  await writeAtomicStateFile(`${threadFile}.${clientInstanceID}.registration`, generation)
}

/** A late registrar cannot recreate cleanup metadata or POST after collection won. No network
 * work runs here; the registration file fences collection until a successful guarded DELETE. */
export async function publishSharedCodexRegistration(
  threadFile: string,
  generation: string,
  started: string,
  clientInstanceID: string,
  signal: AbortSignal,
  beforePublish?: () => Promise<void>,
): Promise<boolean> {
  return withSharedCodexMutation(
    sharedCodexMutationDirectory(threadFile, started),
    async () => {
      signal.throwIfAborted()
      const record = await readCodexSessionRecord(threadFile)
      if (
        record?.codex_started !== started ||
        record.generation !== generation ||
        basename(threadFile) !== `${record.session_id}.json` ||
        (await sharedCodexThreadEnded(threadFile, generation))
      )
        return false
      await beforePublish?.()
      signal.throwIfAborted()
      await recordSharedCodexRegistration(threadFile, generation, clientInstanceID)
      return true
    },
    signal,
  )
}

interface SharedRegistration {
  readonly record: CodexSessionRecord
  readonly clientInstanceID: string
  readonly file: string
}

interface SharedEndedMarker {
  readonly thread: string
  readonly generation: string
}

/** Each registration file is one instance's cleanup evidence. A loaded thread's instance is
 *  served by its runtime, or kept for the standby by an owner that stopped while the app server
 *  ran: only a process that saw this app server exit may act on `liveRegistrations`. */
export interface SharedCodexState {
  readonly live: Map<string, CodexSessionRecord & { generation: string }>
  readonly liveRegistrations: readonly SharedRegistration[]
  readonly endedRegistrations: readonly SharedRegistration[]
  readonly endedRecords: readonly (CodexSessionRecord & { generation: string })[]
  readonly orphanMarkers: readonly SharedEndedMarker[]
  readonly staleRecords: readonly CodexSessionRecord[]
}

function endedMarker(name: string): SharedEndedMarker | undefined {
  const match = /^([0-9A-Za-z-]+)\.json\.((?:[0-9a-f]{2})*)\.ended$/.exec(name)
  if (match?.[1] === undefined || match[2] === undefined || !threadIdShape(match[1]))
    return undefined
  return { thread: match[1], generation: Buffer.from(match[2], "hex").toString() }
}

/** The registration files in `names` whose thread has a record in `records`. */
function registrationsOf(
  directory: string,
  names: readonly string[],
  records: ReadonlyMap<string, CodexSessionRecord>,
): SharedRegistration[] {
  return names.flatMap((name) => {
    const match = /^([0-9A-Za-z-]+)\.json\.([0-9a-f]{32})\.registration$/.exec(name)
    const thread = match?.[1]
    const clientInstanceID = match?.[2]
    const record = thread === undefined ? undefined : records.get(thread)
    return record === undefined || clientInstanceID === undefined
      ? []
      : [{ record, clientInstanceID, file: join(directory, name) }]
  })
}

async function sharedNames(directory: string): Promise<string[]> {
  return readdir(directory).catch((error: unknown) => {
    if (!hasErrnoCode(error, "ENOENT")) throw error
    return []
  })
}

/** Read-only, with at most one record or marker I/O in flight. Failed I/O is not an empty scan.
 * Each instance has its own cleanup file, including instances from older loads of this thread. */
export async function readSharedCodexState(
  stateDirectory: string,
  pid: number,
  started: string,
  readRecord = readCodexSessionRecord,
  readEnded = sharedCodexThreadEnded,
): Promise<SharedCodexState> {
  const directory = sharedCodexRecordsDirectory(stateDirectory, pid)
  const names = await sharedNames(directory)
  const live: SharedCodexState["live"] = new Map()
  const ended = new Map<string, CodexSessionRecord & { generation: string }>()
  const staleRecords: CodexSessionRecord[] = []
  const generations = new Map<string, string>()
  for (const name of names) {
    const thread = name.slice(0, -".json".length)
    if (!name.endsWith(".json") || !threadIdShape(thread)) continue
    const file = join(directory, name)
    const record = await readRecord(file)
    const generation = record?.generation
    if (record?.session_id !== thread) continue
    if (record.codex_started !== started) {
      staleRecords.push(record)
      continue
    }
    if (generation === undefined) continue
    generations.set(thread, generation)
    if (await readEnded(file, generation)) ended.set(thread, { ...record, generation })
    else live.set(thread, { ...record, generation })
  }
  const liveRegistrations = registrationsOf(directory, names, live)
  const endedRegistrations = registrationsOf(directory, names, ended)
  const orphanMarkers = names.flatMap((name) => {
    const marker = endedMarker(name)
    return marker === undefined || generations.get(marker.thread) === marker.generation
      ? []
      : [marker]
  })
  return {
    live,
    liveRegistrations,
    endedRegistrations,
    endedRecords: [...ended.values()],
    orphanMarkers,
    staleRecords,
  }
}

/** Called only in the owner's reconcile chain. A stopping runtime still counts until done.
 * A scan can skip retained records, but never authorize deletion. Historical markers still need
 * collection even when their thread has a runtime or registrations.
 * Recheck every destructive precondition under the publication gate, with a fresh registration
 * listing. Remove a record before its own marker: a crash must never revive an ended record.
 * Remove prior-incarnation records and their markers only if the gated read still matches the scan.
 * Their registration files remain local evidence, not proof of remote deregistration.
 * removeRecord is a boundary seam for a paused unlink or a crash immediately after it. */
export async function reclaimEndedSharedCodexRecords(
  stateDirectory: string,
  pid: number,
  started: string,
  state: Pick<
    SharedCodexState,
    "endedRecords" | "endedRegistrations" | "orphanMarkers" | "staleRecords"
  >,
  options: {
    readonly owns: () => Promise<boolean>
    readonly hasRuntime: (thread: string) => boolean
    readonly signal?: AbortSignal
    readonly removeRecord?: (file: string) => Promise<void>
  },
): Promise<void> {
  const candidates = new Map<string, string | undefined>(
    state.orphanMarkers.map(({ thread }) => [thread, undefined]),
  )
  const staleRecords = new Map(state.staleRecords.map((record) => [record.session_id, record]))
  for (const thread of staleRecords.keys()) candidates.set(thread, undefined)
  const registered = new Set(state.endedRegistrations.map(({ record }) => record.session_id))
  for (const record of state.endedRecords) {
    const thread = record.session_id
    if (!candidates.has(thread) && (options.hasRuntime(thread) || registered.has(thread))) continue
    candidates.set(thread, record.generation)
  }
  for (const [thread, generation] of candidates) {
    const file = sharedCodexRecordFile(stateDirectory, pid, thread)
    await withSharedCodexMutation(
      sharedCodexMutationDirectory(file, started),
      async () => {
        if (!(await options.owns())) return
        const record = await readCodexSessionRecord(file)
        if (
          record !== undefined &&
          (record.session_id !== thread ||
            (record.codex_started === started && record.generation === undefined))
        )
          return
        const stale = record !== undefined && record.codex_started !== started
        if (stale) {
          const scanned = staleRecords.get(thread)
          if (
            scanned === undefined ||
            scanned.codex_started !== record.codex_started ||
            scanned.generation !== record.generation
          )
            return
        }
        const names = await sharedNames(dirname(file))
        if (record !== undefined && !stale) {
          // A different generation's marker cannot end the current record. Remove only those
          // historical markers even while this generation has a runtime or registrations.
          for (const name of names) {
            const marker = endedMarker(name)
            if (marker?.thread === thread && marker.generation !== record.generation)
              await rm(join(dirname(file), name), { force: true })
          }
        }
        if (!stale && options.hasRuntime(thread)) return
        if (
          record !== undefined &&
          !stale &&
          (generation === undefined ||
            record.generation !== generation ||
            !(await sharedCodexThreadEnded(file, generation)))
        )
          return
        const prefix = `${basename(file)}.`
        if (
          record !== undefined &&
          !stale &&
          names.some((name) => name.startsWith(prefix) && name.endsWith(".registration"))
        )
          return
        if (record !== undefined) {
          if (options.removeRecord !== undefined) await options.removeRecord(file)
          else await rm(file, { force: true })
        }
        // The gate prevents a replacement record while its own marker is removed. An end
        // arriving after this listing can leave an orphan for the next scan.
        for (const name of names) {
          const marker = endedMarker(name)
          if (
            marker?.thread === thread &&
            (stale || record === undefined || marker.generation === record.generation)
          )
            await rm(join(dirname(file), name), { force: true })
        }
      },
      options.signal,
    )
  }
}

/**
 * The marker the `SessionEnd` hook leaves when session `sessionId` of `codex` process `pid` ended:
 * a file of its own beside the record, so the hook never rewrites a record a `SessionStart` may be
 * writing at that moment. A `SessionStart` that names the session again (`/resume`) removes it.
 */
export function codexEndedFile(stateDirectory: string, pid: number, sessionId: string): string {
  return join(stateDirectory, "codex-sessions", `${pid}.${encodeURIComponent(sessionId)}.ended`)
}

/**
 * Leaves session `sessionId`'s ended marker, then touches the record's times, unchanged: a server
 * watches the record file (`fs.watchFile`, which polls its stat), so the touch is what makes the
 * owning server read the marker, and so stop delivering into the ended thread, as soon as it is
 * there rather than at the next `SessionStart`.
 */
export async function markSessionEnded(
  stateDirectory: string,
  pid: number,
  sessionId: string,
): Promise<void> {
  const marker = codexEndedFile(stateDirectory, pid, sessionId)
  await mkdir(dirname(marker), { mode: 0o700, recursive: true })
  await writeFile(marker, "", { mode: 0o600 })
  const now = new Date()
  await utimes(codexSessionRecordFile(stateDirectory, pid), now, now)
}

/**
 * Calls `changed` with the record and whether its session has ended each time the record file's stat
 * changes (a new record, or `markSessionEnded`'s touch), and once at once: a marker left before the
 * watch began, when nothing would move the stat again, is read all the same. Answers the stop.
 */
export function watchRecord(
  file: string,
  pid: number,
  ended: (sessionId: string) => Promise<boolean>,
  changed: (record: CodexSessionRecord, ended: boolean) => void,
  intervalMs: number,
): () => void {
  const look = (): void => {
    void readCodexSessionRecord(file)
      .then(async (record) => {
        if (record === undefined || !recordOfProcess(record, pid)) return
        changed(record, await ended(record.session_id))
      })
      // A read that failed changes nothing: the next look, at the next stat change, reads again.
      .catch(() => undefined)
  }
  watchFile(file, { interval: intervalMs }, look)
  look()
  return () => unwatchFile(file, look)
}

export async function sessionEnded(file: string): Promise<boolean> {
  try {
    await readFile(file)
    return true
  } catch {
    return false
  }
}

export async function writeCodexSessionRecord(
  file: string,
  value: CodexSessionRecord,
): Promise<void> {
  await mkdir(dirname(file), { recursive: true, mode: 0o700 })
  const temporary = `${file}.${process.pid}.tmp`
  await writeFile(temporary, JSON.stringify(value), { mode: 0o600 })
  await rename(temporary, file)
}

/** The record in `file`, or undefined when there is none or it does not parse. */
export async function readCodexSessionRecord(
  file: string,
): Promise<CodexSessionRecord | undefined> {
  let text: string
  try {
    text = await readFile(file, "utf8")
  } catch (error) {
    // No record is an answer. Any other failure (a permission, an I/O error, too many open files)
    // says nothing about the session, so it is thrown: read as "no record", it would end a live
    // thread's session, which a shared app server's owner then deregisters and starts again.
    if (hasErrnoCode(error, "ENOENT")) return undefined
    throw error
  }
  try {
    const parsed = CodexSessionRecord.safeParse(JSON.parse(text))
    return parsed.success ? parsed.data : undefined
  } catch {
    // A record that is not JSON was not written by this plugin's hook: it names no session.
    return undefined
  }
}

/** Codex's home as the person runs it: `CODEX_HOME`, else `~/.codex`, Codex's own default. */
export function codexHome(env: Readonly<Record<string, string | undefined>>): string {
  const set = env["CODEX_HOME"]
  return set !== undefined && set !== "" ? set : join(env["HOME"] || homedir(), ".codex")
}

/**
 * The plugin's state directory, worked out from where Codex installed the plugin. A hook is handed
 * it as `PLUGIN_DATA`; the MCP server is not, but runs in the plugin's own directory, which Codex
 * installs at `<Codex home>/plugins/cache/<marketplace>/<plugin>/<version>` and whose state
 * directory is `<Codex home>/plugins/data/<plugin>-<marketplace>` (measured on 0.154.0). Answers
 * undefined for a directory of any other shape.
 */
export function codexPluginDataDirectory(pluginRoot: string): string | undefined {
  const version = pluginRoot
  const plugin = dirname(version)
  const marketplace = dirname(plugin)
  const cache = dirname(marketplace)
  const plugins = dirname(cache)
  if (basename(cache) !== "cache" || basename(plugins) !== "plugins") return undefined
  return join(plugins, "data", `${basename(plugin)}-${basename(marketplace)}`)
}

const MAX_ANCESTORS = 16

/**
 * The `codex` process this process belongs to: the nearest ancestor Linux names `codex`, else the
 * parent. Codex runs a hook's command through a shell, which runs a single command in its own
 * place, so the parent is normally `codex` itself; the walk covers a shell that does not.
 */
export function codexProcessId(
  readComm: (pid: number) => string | undefined = procComm,
  readParent: (pid: number) => number | undefined = procParent,
): number {
  let pid: number | undefined = process.ppid
  for (let step = 0; pid !== undefined && pid > 1 && step < MAX_ANCESTORS; step++) {
    if (readComm(pid) === "codex") return pid
    pid = readParent(pid)
  }
  return process.ppid
}

function procComm(pid: number): string | undefined {
  try {
    return readFileSync(`/proc/${pid}/comm`, "utf8").trim()
  } catch {
    return undefined
  }
}

function procParent(pid: number): number | undefined {
  try {
    const stat = readFileSync(`/proc/${pid}/stat`, "utf8")
    const parent = Number(stat.slice(stat.lastIndexOf(")") + 2).split(" ")[1])
    return Number.isInteger(parent) ? parent : undefined
  } catch {
    return undefined
  }
}

/** Whether `record` belongs to the `codex` process `pid` now runs, rather than to an earlier
 *  process that had the same id. A record or a process whose start cannot be read is not taken:
 *  records outlive their process, and a new `codex` that reused the pid would otherwise bind to the
 *  old one's session and register it until its first prompt. */
export function recordOfProcess(record: CodexSessionRecord, pid: number): boolean {
  const started = processStarted(pid)
  return record.codex_started !== null && started !== undefined && record.codex_started === started
}

/**
 * Whether the `codex` process `pid` is Codex's shared app server (`codex app-server`), which runs
 * several sessions in one process: a later plain `codex` reuses one `codex agents` started, and
 * Codex 0.170.0's terminal runs every session in a background `codex app-server --managed-daemon`
 * (measured on 0.170.0). Each of those threads has its own session and record.
 */
export function sharedAppServer(pid: number): boolean {
  const argv = commandLine(pid)
  return argv !== undefined && namesSharedAppServer(argv)
}

/**
 * Whether the shared app server `pid`, which started at `started`, has exited. Only a read that
 * shows it answers `exited`: the pid answers ESRCH, a start read names another start, or a command
 * line read no longer names the shared app server (a dead, unreaped Linux process's is empty). A
 * read that fails while the pid still answers is `unknown`, never `exited`: the standby deletes
 * its threads' registrations once the app server exited, and one it deleted while the app server
 * ran would take a loaded thread off the Agents page.
 */
export function sharedAppServerExit(
  pid: number,
  started: string,
): "exited" | "running" | "unknown" {
  if (noSuchProcess(pid)) return "exited"
  const now = processStarted(pid)
  // `ps` and /proc write one start differently, so a start read the other way compares with
  // nothing. After a read that failed, ESRCH still says the process exited in between.
  if (now === undefined || now.startsWith("ps:") !== started.startsWith("ps:"))
    return noSuchProcess(pid) ? "exited" : "unknown"
  if (now !== started) return "exited"
  const argv = commandLine(pid)
  if (argv === undefined) return noSuchProcess(pid) ? "exited" : "unknown"
  return namesSharedAppServer(argv) ? "running" : "exited"
}

/** Process `pid`'s arguments: `/proc/<pid>/cmdline`, else `ps`'s (no /proc); undefined where
 *  neither can be read. */
function commandLine(pid: number): string[] | undefined {
  try {
    return readFileSync(`/proc/${pid}/cmdline`, "utf8").split("\0")
  } catch {
    const ps = spawnSync("ps", ["-o", "args=", "-p", String(pid)], PS_OPTIONS)
    return ps.status === 0 ? ps.stdout.trim().split(/\s+/) : undefined
  }
}

/** Whether no process has id `pid`: `kill(pid, 0)` answers ESRCH (EPERM: one runs). */
function noSuchProcess(pid: number): boolean {
  try {
    process.kill(pid, 0)
    return false
  } catch (error) {
    return hasErrnoCode(error, "ESRCH")
  }
}

/** The subcommands that run several sessions in one process: `app-server` (the daemon `codex agents`
 *  and 0.170.0's terminal start) and `agents` (`codex agents --no-daemon` runs the app server inside
 *  its own process, 0.170.0). */
const SHARED_SUBCOMMANDS = new Set(["agents", "app-server"])

/** Whether a `codex` process's arguments name one of `SHARED_SUBCOMMANDS`. */
function namesSharedAppServer(argv: readonly string[]): boolean {
  return SHARED_SUBCOMMANDS.has(codexSubcommand(argv.slice(1)) ?? "")
}

/** The options of `codex` that take a value as the next argument (`codex --help`, 0.154.0). */
const VALUE_OPTIONS = new Set([
  "-c",
  "--config",
  "--enable",
  "--disable",
  "--remote",
  "--remote-auth-token-env",
  "-i",
  "--image",
  "-m",
  "--model",
  "--local-provider",
  "-p",
  "--profile",
  "-s",
  "--sandbox",
  "-a",
  "--ask-for-approval",
  "-C",
  "--cd",
  "--add-dir",
])

export function codexSubcommand(args: readonly string[]): string | undefined {
  for (let index = 0; index < args.length; index++) {
    const arg = args[index] ?? ""
    if (arg === "--") return args[index + 1]
    if (!arg.startsWith("-")) return arg
    if (VALUE_OPTIONS.has(arg)) index++
  }
  return undefined
}

/** Removes what `codex` processes that have exited left (their records, ended markers and server
 *  entries), so a later process that reuses a pid never finds any of it. */
export async function pruneCodexSessionRecords(stateDirectory: string): Promise<void> {
  // Records and ended markers, then the server entries (`./codex-owner`), of exited codex pids.
  await pruneStateDirectory(join(stateDirectory, "codex-sessions"), (file) => {
    const match = /^(\d+)(?:\.(?:json|.+\.ended))?$/.exec(basename(file))
    return match !== null && !processExists(Number(match[1]))
  })
  await pruneStateDirectory(join(stateDirectory, "codex-servers"), (file) => {
    const name = basename(file)
    return /^\d+$/.test(name) && !processExists(Number(name))
  })
}

/** The binary the `codex` process `pid` runs, so the plugin calls the same Codex the session
 *  runs; undefined where the process cannot be read. */
export function codexExecutable(pid: number): string | undefined {
  try {
    return readlinkSync(`/proc/${pid}/exe`)
  } catch {
    return undefined
  }
}

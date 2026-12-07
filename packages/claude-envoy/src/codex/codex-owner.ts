import { readFileSync } from "node:fs"
import { access, link, mkdir, readdir, readFile, rm, stat, writeFile } from "node:fs/promises"
import { join } from "node:path"
import { setTimeout as delay } from "node:timers/promises"
import { hasErrnoCode, messageFor } from "@legion/envoy-client/errors"
import { processStarted } from "../session-identity"

/**
 * Which of a `codex` process's plugin servers owns its Envoy session.
 *
 * Codex starts one MCP server per thread (measured on 0.154.0: `/new` starts a second server under
 * the same `codex` process while the first runs on until Codex unloads its thread, and `/side` and
 * `/btw` start one each for their fork). The record of the session the process runs is keyed by the
 * process, so every one of those servers would bind it and register the same session.
 *
 * So each server publishes an entry, `codex-servers/<codex pid>/<seq>.json`, taking the next free
 * sequence number by linking a fully written temporary file into place (`link` fails when the
 * name exists), so two live entries never hold one number, whatever the clock says. The owner is
 * the live entry with the lowest number. A server reads the directory before it links, and a
 * server that stops removes its entry, so a server held between the two can take a number freed
 * meanwhile, below an entry published after its read, even a number freed while another server
 * was looking. Its temporary file is there all that time, and while a server that still runs has
 * one there, no owner is decided unless every number below it is taken by an entry still there,
 * unchanged, after the look found its server gone, which no server can remove any more
 * (`currentOwner`). So, while every entry is readable, no server owns while another does. No
 * server removes another's entry (`unregisterServer`), so a name a server judged dead and a name a
 * later server took are never confused; the `SessionStart` hook removes a dead codex process's
 * entries. Every server reads the same entries and reaches the same answer. The others stand by,
 * serving their thread's `dispatch` calls, until every server ahead of them is gone.
 */
export interface CodexServerEntry {
  readonly seq: number
  readonly pid: number
  /** When it started (`processStarted`), so a pid used again names nothing; null where it could
   *  not be read, and then only `ESRCH` says the server is gone. */
  readonly started: string | null
  /** A separate standby (`--codex-standby`), which outlives the app server; absent for a server
   *  Codex started for a thread, and in entries an older plugin wrote. */
  readonly standby?: true
}

export function codexServersDirectory(stateDirectory: string, codexPid: number): string {
  return join(stateDirectory, "codex-servers", String(codexPid))
}

const ENTRY_NAME = /^(\d+)\.json$/

const TEMPORARY_NAME = /^\.\d+\.\d+\.tmp$/

function entryName(entry: { readonly seq: number }): string {
  return `${entry.seq}.json`
}

/**
 * Publishes an entry for server `pid`, at the lowest free number above every entry there, and
 * answers it. The entry is written whole to a temporary file and linked into place, and `link`
 * fails when the name exists, so a server that loses a number to another takes the next one, and a
 * reader never sees a half-written entry. The temporary file is there from before the directory is
 * read until the entry is placed, so no owner is decided meanwhile above a number the server could
 * take (`currentOwner`). A listing that fails is no empty one: its failure stands, rather than a
 * number read off nothing. `list` reads the directory; production passes nothing, and a test wraps
 * the read to hold a server right after it, as one the scheduler stalls there.
 * `published` observes a placed ticket before temporary-file cleanup, including when cleanup
 * fails, so a mutation acquisition can still remove its own ticket in finally. `standby` marks the
 * entry as a separate standby's.
 */
export async function registerServer(
  directory: string,
  pid: number,
  started: string | null,
  list: (directory: string) => Promise<string[]> = (path) => readdir(path),
  published: (entry: CodexServerEntry) => void = () => undefined,
  standby = false,
): Promise<CodexServerEntry> {
  await mkdir(directory, { mode: 0o700, recursive: true })
  const temporary = join(directory, `.${pid}.${process.hrtime.bigint()}.tmp`)
  const server: Omit<CodexServerEntry, "seq"> = standby
    ? { pid, started, standby: true }
    : { pid, started }
  const text = JSON.stringify(server)
  try {
    await writeFile(temporary, text, { mode: 0o600 })
    let seq = Math.max(0, ...numbered(await list(directory)).map(({ seq: taken }) => taken)) + 1
    for (;;) {
      try {
        await place(temporary, join(directory, entryName({ seq })), text)
        const entry: CodexServerEntry = { ...server, seq }
        published(entry)
        return entry
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error
        seq++
      }
    }
  } finally {
    await rm(temporary, { force: true })
  }
}

/** Where `link` is refused (a file system without hard links), whether to fall back to an exclusive
 *  create; set once seen, so the fallback is not tried before every link. */
let linkRefused = false

/**
 * Puts the entry at `target`, failing with `EEXIST` when the name is taken: `link` of the fully
 * written `temporary`, or, on a file system that refuses hard links (`EPERM`, `ENOTSUP`,
 * `EXDEV`), an exclusive create that writes the whole entry, `text`, the temporary file's
 * contents, in one small write.
 */
async function place(temporary: string, target: string, text: string): Promise<void> {
  if (!linkRefused) {
    try {
      await link(temporary, target)
      return
    } catch (error) {
      const code = (error as NodeJS.ErrnoException).code
      if (code !== "EPERM" && code !== "ENOTSUP" && code !== "EXDEV") throw error
      linkRefused = true
    }
  }
  await writeFile(target, text, { flag: "wx", mode: 0o600 })
}

/**
 * Removes `self`'s entry, when the file at its number still names `self`. A server whose entry was
 * removed, and whose number another server then took, so leaves that server's entry alone.
 */
export async function unregisterServer(directory: string, self: CodexServerEntry): Promise<void> {
  const file = join(directory, entryName(self))
  const named = await readFile(file, "utf8").then(serverOf, () => undefined)
  if (named?.pid === self.pid && named.started === self.started) {
    await rm(file, { force: true })
    await rm(stoppingFile(directory, self), { force: true })
  }
}

/** How a liveness check reads a process: `kill(pid, 0)` and its start. */
export interface ProcessProbe {
  readonly signal: (pid: number) => void
  readonly started: (pid: number) => string | undefined
}

/** The start each live pid was last read at, so `ps` (off Linux) runs once per pid, not every
 *  poll. A pid's start changes only when the pid is used again, which `ESRCH` comes before. */
const startedOf = new Map<number, string | undefined>()

const SYSTEM_PROBE: ProcessProbe = {
  signal: (pid) => process.kill(pid, 0),
  started: (pid) => {
    if (!startedOf.has(pid)) startedOf.set(pid, processStarted(pid))
    return startedOf.get(pid)
  },
}

function gone(pid: number, probe: ProcessProbe): boolean {
  try {
    probe.signal(pid)
    return false
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ESRCH") return false // EPERM: a process runs.
    startedOf.delete(pid)
    return true
  }
}

/**
 * Whether the server `entry` names still runs. It is gone only when its pid answers `ESRCH`, or
 * when both starts can be read and differ (the pid was used again); a start that cannot be read
 * now, as when `ps` fails, says nothing either way, so a live owner is never judged gone for it.
 */
export function serverAlive(
  entry: Pick<CodexServerEntry, "pid" | "started">,
  probe: ProcessProbe = SYSTEM_PROBE,
): boolean {
  if (gone(entry.pid, probe)) return false
  const now = probe.started(entry.pid)
  return entry.started === null || now === undefined || now === entry.started
}

function numbered(names: readonly string[]): { seq: number; name: string }[] {
  return names.flatMap((name) => {
    const match = ENTRY_NAME.exec(name)
    return match === null ? [] : [{ name, seq: Number(match[1]) }]
  })
}

function serverOf(text: string): Pick<CodexServerEntry, "pid" | "started" | "standby"> | undefined {
  let parsed: { pid?: unknown; started?: unknown; standby?: unknown } | undefined
  try {
    parsed = JSON.parse(text) as { pid?: unknown; started?: unknown; standby?: unknown }
  } catch {
    return undefined
  }
  if (typeof parsed?.pid !== "number") return undefined
  const server = {
    pid: parsed.pid,
    started: typeof parsed.started === "string" ? parsed.started : null,
  }
  return parsed.standby === true ? { ...server, standby: true } : server
}

/** How long a numbered entry may stay unreadable before it counts as dead: one small write takes
 *  far less, so an entry still empty after this was left by a server killed in that write. */
const UNREADABLE_ENTRY_MS = 5_000

/**
 * Read `directory` once, or return undefined while a numbered entry is incomplete.
 * An incomplete entry older than `UNREADABLE_ENTRY_MS` normally counts as dead.
 * Mutation mode waits regardless of age while a live temporary publisher exists.
 * A missing directory is empty. Other listing failures reject.
 * Mutation mode also rejects entry and temporary-file read failures other than ENOENT.
 *
 * `publishing` says a server that still runs is publishing: its whole temporary file is in the
 * listing, or was and is gone now, its entry placed after the listing. That server has read the
 * directory and not yet placed its entry, and the number it read may have been freed since. A
 * temporary file still empty or half-written says nothing: its server reads the directory only
 * once the file is whole, so it reads every entry placed by then and takes a number above them
 * all. `held` maps each number a file held in this look to the text read from it.
 */
async function readEntries(
  directory: string,
  probe: ProcessProbe,
  now: () => number = Date.now,
  mutation = false,
): Promise<
  | { entries: CodexServerEntry[]; publishing: boolean; held: ReadonlyMap<number, string> }
  | undefined
> {
  let names: string[]
  try {
    names = await readdir(directory)
  } catch (error) {
    if (hasErrnoCode(error, "ENOENT")) return { entries: [], publishing: false, held: new Map() }
    throw error
  }
  let publishing = false
  for (const name of names.filter((each) => TEMPORARY_NAME.test(each))) {
    let text: string
    try {
      text = await readFile(join(directory, name), "utf8")
    } catch (error) {
      if (mutation && !hasErrnoCode(error, "ENOENT")) throw error
      publishing = true // Its entry was placed after the listing, which does not hold it.
      break
    }
    const server = serverOf(text)
    if (server !== undefined && serverAlive(server, probe)) {
      publishing = true
      break
    }
  }
  const entries: CodexServerEntry[] = []
  const held = new Map<number, string>()
  for (const { name, seq } of numbered(names)) {
    let text: string
    try {
      text = await readFile(join(directory, name), "utf8")
    } catch (error) {
      if (mutation && !hasErrnoCode(error, "ENOENT")) throw error
      continue // Removed meanwhile.
    }
    const server = serverOf(text)
    if (server === undefined) {
      // A mutation publisher can be paused in the exclusive-create fallback indefinitely.
      // Its live temporary ticket, not elapsed time, decides whether this entry may be ignored.
      if (mutation && publishing) return undefined
      const written = await stat(join(directory, name)).then(
        (info) => info.mtimeMs,
        () => undefined,
      )
      if (written === undefined) continue // Removed meanwhile.
      if (now() - written <= UNREADABLE_ENTRY_MS) return undefined
      held.set(seq, text)
      continue
    }
    held.set(seq, text)
    entries.push({ ...server, seq })
  }
  return { entries, publishing, held }
}

/**
 * Return the live entry with the lowest number, or undefined when ownership is not yet certain.
 * In mutation mode, incomplete entries block while a live temporary publisher exists, regardless of age.
 * Listing failures reject, except ENOENT.
 * Mutation mode also rejects entry and temporary-file read failures other than ENOENT.
 *
 * While a server that still runs is publishing (`readEntries`), it may take any number below the
 * owner's that is free, so the answer is undefined unless every such number is taken by the file
 * this look read, still there unchanged once the look has found that file's server gone. A server
 * removes its own entry as it stops, so a file read before the look found its server gone may have
 * gone since; one still there after that is a dead server's, which nothing removes while this
 * codex process runs.
 */
export async function currentOwner(
  directory: string,
  probe: ProcessProbe = SYSTEM_PROBE,
  mutation = false,
): Promise<CodexServerEntry | undefined> {
  const seen = await readEntries(directory, probe, Date.now, mutation)
  if (seen === undefined) return undefined
  const live = seen.entries.filter((entry) => serverAlive(entry, probe))
  live.sort((a, b) => a.seq - b.seq)
  const owner = live[0]
  if (owner === undefined || !seen.publishing) return owner
  for (let seq = 1; seq < owner.seq; seq++) {
    const text = seen.held.get(seq)
    if (text === undefined) return undefined // Free: the server publishing may take it.
    const now = await readFile(join(directory, entryName({ seq })), "utf8").catch(() => undefined)
    if (now !== text) return undefined // Freed, or taken, since this look read it.
  }
  return owner
}

/**
 * Resolves with `self`'s entry once it owns the session, looking every `pollMs`, or undefined when
 * `signal` aborts. It publishes the entry first, and tells `published` each entry it publishes, so
 * a server that stops while it stands by removes its own. A look that finds the entry gone (a
 * failed write, a directory someone removed, or another server's entry at its number) publishes it
 * again, at the back of the order, after removing the one it had if that is still its own. The
 * server owns when the owner is any entry of its own pid. A look that fails (a directory it cannot
 * list, an entry it cannot write) changes nothing and is tried again at the next look; `warn` is
 * told once when looks start to fail, and again only after one has succeeded. `standby` marks each
 * entry it publishes as a separate standby's (`registerServer`).
 */
export function waitForOwnership(
  directory: string,
  pid: number,
  started: string | null,
  signal: AbortSignal,
  published: (entry: CodexServerEntry) => void = () => undefined,
  pollMs = 1_000,
  probe: ProcessProbe = SYSTEM_PROBE,
  warn: (text: string) => void = (text) => void process.stderr.write(`envoy-channel: ${text}\n`),
  standby = false,
): Promise<CodexServerEntry | undefined> {
  return new Promise((done) => {
    let self: CodexServerEntry | undefined
    let timer: ReturnType<typeof setTimeout> | undefined
    let failing = false
    const look = async (): Promise<void> => {
      if (signal.aborted) return done(undefined)
      const seen = await readEntries(directory, probe)
      const had = self
      if (
        seen !== undefined &&
        !seen.entries.some(
          (entry) => entry.seq === had?.seq && entry.pid === pid && entry.started === started,
        )
      ) {
        // Cleared first, so a publish that fails leaves no number this server no longer holds.
        self = undefined
        if (had !== undefined) await unregisterServer(directory, had)
        self = await registerServer(directory, pid, started, undefined, undefined, standby)
        published(self)
      }
      const owner = await currentOwner(directory, probe)
      failing = false
      if (owner?.pid === pid) done(self)
      else next()
    }
    const next = (): void => {
      timer = setTimeout(() => void look().catch(failed), pollMs)
    }
    const failed = (error: unknown): void => {
      if (!failing) {
        warn(
          `this plugin server could not read or publish its entry in ${directory}, so it stands by and tries again: ${messageFor(error)}`,
        )
      }
      failing = true
      next()
    }
    signal.addEventListener("abort", () => {
      if (timer !== undefined) clearTimeout(timer)
      done(undefined)
    })
    void look().catch(failed)
  })
}

function stoppingFile(directory: string, owner: CodexServerEntry): string {
  return join(directory, `${owner.seq}.${owner.pid}.stopping`)
}

/** Signal to hooks that an elected owner will stop scanning, before reading the final records. */
export async function markCodexServerStopping(
  directory: string,
  owner: CodexServerEntry,
): Promise<void> {
  await writeFile(stoppingFile(directory, owner), "", { mode: 0o600 })
}

/** An owner can remain elected while it releases the relay and its inbox. A hook that sees its
 *  stopping marker prepares a successor instead of depending on that owner's last scan. */
export async function acceptingCodexOwner(
  directory: string,
): Promise<CodexServerEntry | undefined> {
  const owner = await currentOwner(directory)
  if (owner === undefined) return undefined
  try {
    await access(stoppingFile(directory, owner))
    return undefined
  } catch (error) {
    if (!hasErrnoCode(error, "ENOENT")) throw error
    // The marker may have gone away with a departing owner. Its old entry is not accepting.
    const current = await currentOwner(directory)
    return current?.pid === owner.pid &&
      current.seq === owner.seq &&
      current.started === owner.started
      ? owner
      : undefined
  }
}

/** A live server beside the one leaving can take over its shared threads. */
export async function hasStandbyServer(
  directory: string,
  self: CodexServerEntry,
  probe: ProcessProbe = SYSTEM_PROBE,
): Promise<boolean> {
  const seen = await readEntries(directory, probe)
  return seen?.entries.some((entry) => entry.pid !== self.pid && serverAlive(entry, probe)) ?? false
}

/** A live separate standby beside `self`: one that outlives the app server, unlike a server Codex
 *  started for another thread, which stops with it. */
export async function hasSeparateStandby(
  directory: string,
  self: CodexServerEntry,
  probe: ProcessProbe = SYSTEM_PROBE,
): Promise<boolean> {
  const seen = await readEntries(directory, probe)
  return (
    seen?.entries.some(
      (entry) => entry.standby === true && entry.pid !== self.pid && serverAlive(entry, probe),
    ) ?? false
  )
}

/** Whether `self` still owns the session: true too when no owner can be decided now. The owner
 *  re-checks every few seconds and warns when it finds another owner, which the order of
 *  publication rules out while every entry is readable. It rejects when the directory cannot be
 *  listed. */
export async function stillOwner(
  directory: string,
  self: CodexServerEntry,
  probe: ProcessProbe = SYSTEM_PROBE,
): Promise<boolean> {
  const owner = await currentOwner(directory, probe)
  return owner === undefined || owner.pid === self.pid
}

const mutations = new Map<string, Promise<void>>()
const unreleasedMutations = new Map<string, CodexServerEntry>()
const MUTATION_PROBE: ProcessProbe = {
  signal: (pid) => {
    process.kill(pid, 0)
    if (process.platform !== "linux") return
    let state: string | undefined
    try {
      const text = readFileSync(`/proc/${pid}/stat`, "utf8")
      state = text.slice(text.lastIndexOf(")") + 2).split(" ")[0]
    } catch {
      return // An unreadable state does not prove that the holder exited.
    }
    if (state === "Z" || state === "X")
      throw Object.assign(new Error("the mutation holder exited"), { code: "ESRCH" })
  },
  // Mutation tickets are short-lived: a cached start could mistake a reused pid for a holder.
  started: processStarted,
}

/** Remove or disprove this acquisition's exact ticket before another same-process publication. */
async function releaseSharedCodexMutation(directory: string): Promise<void> {
  const self = unreleasedMutations.get(directory)
  if (self === undefined) return
  const file = join(directory, entryName(self))
  const named = await readFile(file, "utf8").then(serverOf, (error: unknown) => {
    if (!hasErrnoCode(error, "ENOENT")) throw error
    return undefined
  })
  if (named?.pid === self.pid && named.started === self.started) await rm(file, { force: true })
  unreleasedMutations.delete(directory)
}

/** Retry autonomously. One warning covers all failures until this ticket is released or disproved. */
async function retrySharedCodexMutationRelease(directory: string, error: unknown): Promise<void> {
  process.stderr.write(
    `envoy-channel: could not release the shared Codex mutation ticket in ${directory}: ${messageFor(error)}. Retrying release.\n`,
  )
  for (;;) {
    await delay(100, undefined, { ref: false })
    try {
      await releaseSharedCodexMutation(directory)
      return
    } catch {
      // Keep the exact ticket and the same-process queue until release succeeds.
    }
  }
}

/** Serialize only shared-record publication, registration fencing and collection. The directory
 * names one app-server incarnation. Same-process callers queue too: election alone names a pid,
 * not a particular acquisition. Live tickets never expire, and dead holders require no unlink.
 * Cancellation settles actual I/O before release. A failed release does not change the mutation's result.
 * Autonomous release retries block later same-process publications, but not their cancellation. */
export async function withSharedCodexMutation<T>(
  directory: string,
  mutate: () => Promise<T>,
  signal?: AbortSignal,
  list?: (directory: string) => Promise<string[]>,
): Promise<T> {
  const previous = mutations.get(directory) ?? Promise.resolve()
  let began = false
  let released = Promise.resolve()
  const operation = previous.then(async () => {
    began = true
    signal?.throwIfAborted()
    try {
      const self = await registerServer(
        directory,
        process.pid,
        processStarted(process.pid) ?? null,
        list,
        (entry) => {
          unreleasedMutations.set(directory, entry)
        },
      )
      const waiting = signal === undefined ? undefined : { signal }
      for (;;) {
        signal?.throwIfAborted()
        const owner = await currentOwner(directory, MUTATION_PROBE, true)
        signal?.throwIfAborted()
        if (owner?.seq === self.seq && owner.pid === self.pid && owner.started === self.started)
          return await mutate()
        await delay(10, undefined, waiting)
      }
    } finally {
      try {
        await releaseSharedCodexMutation(directory)
      } catch (error) {
        released = retrySharedCodexMutationRelease(directory, error)
      }
    }
  })
  const settled = operation.then(
    () => released,
    () => released,
  )
  mutations.set(directory, settled)
  void settled.then(() => {
    if (mutations.get(directory) === settled) mutations.delete(directory)
  })
  if (signal === undefined) return operation
  const { promise, resolve, reject } = Promise.withResolvers<T>()
  const cancelled = (): void => {
    // Before publication, no I/O needs settling. The queued operation will observe the abort.
    if (began) return
    signal.removeEventListener("abort", cancelled)
    reject(signal.reason)
  }
  signal.addEventListener("abort", cancelled, { once: true })
  if (signal.aborted) cancelled()
  void operation.then(
    (value) => {
      signal.removeEventListener("abort", cancelled)
      resolve(value)
    },
    (error: unknown) => {
      signal.removeEventListener("abort", cancelled)
      reject(error)
    },
  )
  return promise
}

import { readFileSync } from "node:fs"
import { basename } from "node:path"
import { isAncestor } from "@legion/envoy-client/process-ancestry"
import { tmuxServer } from "@legion/envoy-client/tmux-server"
import { configuredValue } from "./claude-session"

export interface SessionTitleEnvironment {
  readonly ENVOY_SESSION_TITLE?: string | undefined
  readonly TMUX?: string | undefined
  readonly TMUX_PANE?: string | undefined
}

/**
 * The title registered for the session's current id. Every registration calls it, so the short
 * id in it follows a `/clear` handoff.
 */
export type SessionTitle = (sessionId: string) => string

/** What `tmux -u -S <socket> display-message -p` prints for `pane` and `format`; undefined when
 *  tmux cannot say. */
export type TmuxQuery = (
  socket: string,
  pane: string,
  format: string,
) => Promise<string | undefined>

// `automatic-rename` is the window option, which tmux expands as a format variable (1 or 0). A
// window left on it is named after the running command, `claude` in every pane, which tells
// sessions apart no better than nothing, so only a window with it off lends its name. A window
// index is never used: with `renumber-windows` on, tmux moves it after the title is worked out.
// A pane of grouped sessions answers with whichever session of the group tmux picks, so the
// group's name stands in for it, which tmux keeps even after the sessions are renamed or end.
// `pid` is the server's: a pane id names a pane only on the server that gave it out, and a server
// started again on the same socket gives out the same ids. `pane_pid` is the pane's first process:
// tmux hands a popup, `run-shell` job or hook a `TMUX_PANE` left over from wherever the server was
// started, so a pane is this session's only when its process is one of this session's ancestors.
const TMUX_PANE_FORMAT = [
  "#{session_name}",
  "#{window_name}",
  "#{automatic-rename}",
  "#{session_group}",
  "#{pid}",
  "#{pane_pid}",
].join("\t")

/** Bounds the one tmux call the server makes as it starts. A timer bounds it, not a synchronous
 *  spawn's `timeout`: Bun 1.3.14's `spawnSync` and `execFileSync` can let a child that outlives the
 *  timeout run to its end, holding the server's start as long as tmux hangs. */
const TMUX_TIMEOUT_MS = 1_000
const SHORT_ID_LENGTH = 8

/** A terminal control sequence (a colour code: ESC [ parameters final byte). Built from the ESC
 *  code, since a control character in a regular expression literal is a lint error. */
const CSI_SEQUENCE = new RegExp(`${String.fromCharCode(0x1b)}\\[[0-?]*[ -/]*[@-~]`, "gu")

// Bidirectional overrides and isolates would reorder the short id after the name on the Agents
// page. Other format characters stay: a zero-width joiner holds an emoji sequence together.
function oneLine(value: string): string {
  return (
    value
      // A colour code goes whole; any other escape loses only its ESC, below.
      .replace(CSI_SEQUENCE, "")
      .replace(/[\u202a-\u202e\u2066-\u2069]/gu, "")
      .replace(/[\s\p{Cc}]+/gu, " ")
      .trim()
  )
}

/** Whether `value` holds a character that shows: not whitespace, a control, format, surrogate or
 *  unassigned code point, a combining mark with nothing to sit on, an ignorable code point, or
 *  the blank braille pattern. A private-use glyph (a patched font's icon) counts. */
function visible(value: string): boolean {
  return (
    value.replace(
      /[\s\p{Cc}\p{Cf}\p{Cs}\p{Cn}\p{M}\p{Default_Ignorable_Code_Point}\u2800]/gu,
      "",
    ) !== ""
  )
}

/**
 * `tmux -u -S <socket> display-message -p -t <pane> <format>`; undefined when tmux is missing, slow
 * or refuses, or prints nothing: a running tmux server answers a pane it does not have with an
 * empty line and exit status 0 (tmux 3.7b), not an error. `-u`, because the format's fields are
 * tab-separated, and tmux prints a tab as `_` to a client that has neither `TMUX` nor a UTF-8
 * locale in its environment; the daemon's `utf8Argv` passes it for the same reason.
 */
export function queryTmux(
  socket: string,
  pane: string,
  format: string,
): Promise<string | undefined> {
  return runTmux(socket, ["display-message", "-p", "-t", pane, format])
}

async function runTmux(
  socket: string,
  args: readonly string[],
  signal?: AbortSignal,
): Promise<string | undefined> {
  return runCommand(["tmux", "-u", "-S", socket, ...args], signal)
}

async function runCommand(
  argv: string[],
  signal?: AbortSignal,
  timeoutMs = TMUX_TIMEOUT_MS,
): Promise<string | undefined> {
  if (signal?.aborted === true || timeoutMs <= 0) return undefined
  let child: Bun.Subprocess<"ignore", "pipe", "ignore">
  try {
    child = Bun.spawn(argv, {
      // Bun's implicit environment retains startup values instead of later process.env changes.
      env: process.env,
      stdin: "ignore",
      stdout: "pipe",
      stderr: "ignore",
    })
  } catch {
    return undefined
  }
  const reader = child.stdout.getReader()
  const expired = Promise.withResolvers<undefined>()
  const cancel = (): void => {
    // SIGKILL ends a child that ignores SIGTERM. A descendant can still hold its pipe open.
    // Cancel the read as well, so neither the caller nor this process waits for that descendant.
    child.kill("SIGKILL")
    reader.cancel().catch(() => undefined)
    expired.resolve(undefined)
  }
  const timer = setTimeout(cancel, timeoutMs)
  signal?.addEventListener("abort", cancel, { once: true })
  const answered = (async () => {
    const decoder = new TextDecoder()
    let answer = ""
    for (let chunk = await reader.read(); !chunk.done; chunk = await reader.read()) {
      answer += decoder.decode(chunk.value, { stream: true })
    }
    answer += decoder.decode()
    return (await child.exited) === 0 && answer.trim() !== "" ? answer : undefined
  })().catch(() => undefined)
  try {
    return await Promise.race([answered, expired.promise])
  } finally {
    clearTimeout(timer)
    signal?.removeEventListener("abort", cancel)
  }
}

/**
 * The tmux name of `pane` on the server at `socket` whose process is `serverPid`: `session:window`
 * for a window whose `automatic-rename` is off, else the tmux session's name. Undefined when tmux
 * cannot say, when another server now answers on that socket, when `ownPane` refuses the pane's
 * first process (the pane is not this session's), and for a session named only by digits (plain
 * `tmux` names its first one `0`) in a window nobody named, since that says nothing on any machine.
 */
export async function tmuxPaneTitle(
  socket: string,
  serverPid: string,
  pane: string,
  ownPane: (panePid: string) => boolean,
  query: TmuxQuery = queryTmux,
): Promise<string | undefined> {
  const fields = (await query(socket, pane, TMUX_PANE_FORMAT))?.replace(/\r?\n$/, "").split("\t")
  if (fields === undefined || fields.length < 6) return undefined
  const [name = "", window = "", automaticRename, group = "", pid, panePid = ""] =
    fields.map(oneLine)
  if (pid !== serverPid || !ownPane(panePid)) return undefined
  const session = group === "" ? name : group
  // A tmux too old to expand a format prints it as it was sent; a name with nothing that shows
  // would be a blank label.
  if (!visible(session) || session.startsWith("#{")) return undefined
  if (visible(window) && (automaticRename === "0" || automaticRename === "off")) {
    return `${session}:${window}`
  }
  return /^[0-9]+$/.test(session) ? undefined : session
}

const PANE_INPUT_FORMAT =
  "#{pid}\t#{pane_id}\t#{pane_pid}\t#{pane_in_mode}\t#{pane_current_command}"

export interface TmuxPaneInput {
  /** Check the same server, pane ancestry, mode and foreground that a write requires. */
  verify(): Promise<void>
  /** Run readiness once, then recheck foreground identity before committing the write. */
  key(
    key: "Escape" | "Enter",
    transaction: {
      readonly ready: () => Promise<boolean>
      readonly current: () => boolean
      readonly beforeWrite: () => void
    },
    signal?: AbortSignal,
  ): Promise<boolean>
}

interface ForegroundProcess {
  readonly parent: number
  readonly group: string
  readonly command: string
}

/** OS reads are supplied together, so a fixture exercises the same parser as a live pane. */
interface ForegroundSources {
  readonly platform?: NodeJS.Platform
  readonly parentPid?: () => number
  readonly proc?: (path: string) => string
  readonly ps?: (
    args: readonly string[],
    signal: AbortSignal | undefined,
    timeoutMs: number,
  ) => Promise<string | undefined>
}

function positivePid(value: string | undefined): value is string {
  return value !== undefined && /^[1-9]\d*$/u.test(value) && Number.isSafeInteger(Number(value))
}

/** Keep one row's spelling, including literal quotes. Extra rows are not one process. */
function processRow(value: string | undefined): string | undefined {
  const row = value?.replace(/\r?\n$/u, "")
  return row === undefined || /[\r\n]/u.test(row) || row.trim() === "" ? undefined : row
}

/** tmux names the foreground group leader, which can be bunx rather than native Claude. */
async function claudeForeground(
  sources: ForegroundSources,
  signal?: AbortSignal,
): Promise<ForegroundProcess | undefined> {
  if (signal?.aborted) return undefined
  const parent = sources.parentPid === undefined ? process.ppid : sources.parentPid()
  if (!Number.isSafeInteger(parent) || parent <= 0) return undefined
  try {
    let group: string | undefined
    let foreground: string | undefined
    let command: string | undefined
    if ((sources.platform ?? process.platform) === "linux") {
      const proc = sources.proc ?? ((path: string) => readFileSync(path, "utf8"))
      const stat = proc(`/proc/${parent}/stat`)
      const end = stat.lastIndexOf(") ")
      if (!stat.startsWith(`${parent} (`) || end < 0) return undefined
      const fields = stat
        .slice(end + 2)
        .trimEnd()
        .split(" ")
      group = fields[2]
      foreground = fields[5]
      if (!positivePid(group) || !positivePid(foreground) || group !== foreground) return undefined
      const argv0 = proc(`/proc/${group}/cmdline`).split("\0", 1)[0]
      if (argv0 !== undefined && argv0 !== "") command = basename(argv0)
    } else {
      const deadline = Date.now() + TMUX_TIMEOUT_MS
      const ps =
        sources.ps ??
        ((args: readonly string[], abort: AbortSignal | undefined, timeout: number) =>
          runCommand(["ps", ...args], abort, timeout))
      const row = processRow(
        await ps(["-p", String(parent), "-o", "pgid=,tpgid="], signal, deadline - Date.now()),
      )
      const ids = row?.match(/^[ \t]*([1-9]\d*)[ \t]+([1-9]\d*)[ \t]*$/u)
      group = ids?.[1]
      foreground = ids?.[2]
      if (!positivePid(group) || !positivePid(foreground) || group !== foreground) return undefined
      const remaining = deadline - Date.now()
      if (remaining <= 0 || signal?.aborted) return undefined
      const leader = processRow(await ps(["-p", group, "-o", "comm="], signal, remaining))
      if (leader !== undefined) command = basename(leader.trim())
    }
    return command === undefined ? undefined : { parent, group, command }
  } catch {
    return undefined
  }
}

export function tmuxPaneInput(
  environment: SessionTitleEnvironment,
  sources: {
    readonly ownPane?: (pid: string) => boolean
    readonly foreground?: ForegroundSources
  } = {},
): TmuxPaneInput | undefined {
  const { socket, serverPid } = tmuxServer(configuredValue(environment.TMUX))
  const pane = configuredValue(environment.TMUX_PANE)
  if (
    socket === "" ||
    !/^[1-9]\d*$/u.test(serverPid) ||
    pane === undefined ||
    !/^%\d+$/u.test(pane)
  ) {
    return undefined
  }
  const ownPane = sources.ownPane ?? isAncestor
  const foreground = (signal?: AbortSignal) => claudeForeground(sources.foreground ?? {}, signal)
  const inspect = async (
    signal?: AbortSignal,
  ): Promise<{ pid: string; process: ForegroundProcess }> => {
    const answer = await runTmux(
      socket,
      ["display-message", "-p", "-t", pane, PANE_INPUT_FORMAT],
      signal,
    )
    const [pid, id, panePid, mode, command] = answer?.trimEnd().split("\t") ?? []
    if (
      pid !== serverPid ||
      id !== pane ||
      panePid === undefined ||
      !/^[1-9]\d*$/u.test(panePid) ||
      !ownPane(panePid)
    ) {
      throw new Error("tmux did not verify this session's pane and server")
    }
    if (mode !== "0") throw new Error("the tmux pane is in a mode")
    const process = await foreground(signal)
    if (
      command === undefined ||
      !/^[a-zA-Z0-9_.+-]+$/u.test(command) ||
      process === undefined ||
      process.command !== command
    ) {
      throw new Error(
        "Claude Code's foreground process group could not be verified in the tmux pane",
      )
    }
    return { pid: panePid, process }
  }
  return {
    async verify() {
      await inspect()
    },
    async key(key, { ready, current, beforeWrite }, signal) {
      const { pid, process } = await inspect(signal)
      if (signal?.aborted || !(await ready()) || signal?.aborted) return false
      const finalProcess = await foreground(signal)
      // No awaited work may separate this last turn/deadline check from the queued tmux write.
      if (signal?.aborted || !current()) return false
      if (
        finalProcess === undefined ||
        finalProcess.parent !== process.parent ||
        finalProcess.group !== process.group ||
        finalProcess.command !== process.command
      ) {
        throw new Error("the tmux pane's foreground changed")
      }
      const { command } = process
      beforeWrite()
      // Run the last identity, mode and foreground checks on the server, in the same tmux
      // command queue as send-keys. Only the fixed key and checked format fields go into it.
      const guard = `#{&&:#{==:#{pid},${serverPid}},#{&&:#{==:#{pane_id},${pane}},#{&&:#{==:#{pane_pid},${pid}},#{&&:#{==:#{pane_in_mode},0},#{==:#{pane_current_command},${command}}}}}}`
      const result = await runTmux(
        socket,
        [
          "if-shell",
          "-F",
          "-t",
          pane,
          guard,
          `send-keys -t ${pane} ${key} ; display-message -p -t ${pane} sent`,
        ],
        signal,
      )
      if (result?.trim() !== "sent") throw new Error("tmux did not write to the verified pane")
      return true
    },
  }
}

/** A name the user gave the session (`claude -n`, `--name`, `/rename`), as recorded for
 *  `sessionId`; undefined when that session has none. */
export type ChosenTitle = (sessionId: string) => string | undefined

export interface SessionTitleSources {
  readonly query?: TmuxQuery
  readonly ownPane?: (panePid: string) => boolean
  readonly chosen?: ChosenTitle
}

/**
 * The title this session registers with the Envoy listener, which Dispatch's Agents page shows in
 * place of the session id: `ENVOY_SESSION_TITLE`; else the name the user gave the session, alone,
 * since a name a person chose needs nothing to tell it apart; else a name and the current id's
 * first eight characters, the name being the pane's tmux name inside tmux (`TMUX` and
 * `TMUX_PANE`, asked of the server `TMUX` names, for a pane whose first process `ownPane`
 * accepts, by default one of this process's ancestors) and the project directory's name
 * otherwise. The short id keeps two sessions that share a tmux window or session apart. The tmux
 * name is worked out once, as the server starts, which is the one thing the returned promise waits
 * for: a tmux rename after that shows on the next start. `chosen` is asked on every call instead,
 * so a name the user chose after the server started reaches the listener on the next registration.
 */
export async function sessionTitle(
  environment: SessionTitleEnvironment,
  directory: string,
  sources: SessionTitleSources = {},
): Promise<SessionTitle> {
  const {
    query = queryTmux,
    ownPane = (panePid: string) => isAncestor(panePid),
    chosen = () => undefined,
  } = sources
  const explicit = oneLine(configuredValue(environment.ENVOY_SESSION_TITLE) ?? "")
  // A title with nothing that shows once cleaned (a zero-width space, a colour code alone) would
  // be a blank row.
  if (visible(explicit)) return () => explicit
  const { serverPid, socket } = tmuxServer(configuredValue(environment.TMUX))
  const pane = configuredValue(environment.TMUX_PANE)?.trim()
  // A directory name holds whatever the filesystem allows, newlines and overrides among them.
  const directoryName = oneLine(basename(directory) || directory)
  const name =
    (socket === "" || serverPid === "" || pane === undefined
      ? undefined
      : await tmuxPaneTitle(socket, serverPid, pane, ownPane, query)) ??
    (visible(directoryName) ? directoryName : "session")
  return (sessionId) => {
    const own = oneLine(chosen(sessionId) ?? "")
    return visible(own) ? own : `${name} ${sessionId.slice(0, SHORT_ID_LENGTH)}`
  }
}

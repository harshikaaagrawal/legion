// Claude Code hook commands, one bundle for all three; hooks.json names the mode as the argument.
// Each mode is a hook command of its own because Claude Code caps each hook's output at 10,000
// characters, so a long open-asks summary or answers list sharing a command with the skill could
// push it out.
//
// open-asks (every SessionStart: startup, resume, clear, compact, fork). Four jobs:
// 1. Name Claude Code as the `dispatch` command's host and hand on the session's envoy.json:
//    append `export DISPATCH_HOST=claude` and `export ENVOY_CONFIG_FILE='<path>'` (the file
//    Claude Code's rule picks, `$CLAUDE_CONFIG_DIR/envoy.json` when that is set) to
//    `CLAUDE_ENV_FILE`, which Claude Code sources into every later Bash command of the session,
//    each unless an earlier SessionStart already wrote that line there. The `dispatch` command
//    reads the file ENVOY_CONFIG_FILE names whenever DISPATCH_HOST is set. A subagent's Bash can
//    lack what that file holds (Claude Code issue 46696); the `dispatch` command it runs then
//    takes host `claude` from `CLAUDE_CODE_CHILD_SESSION=1` and reads `CLAUDE_CONFIG_DIR` itself.
//    The path is single-quoted (`singleQuoted`, whose doc gives what Claude Code's
//    PowerShell bridge reads of that form). The command reads the session id from `CLAUDE_CODE_SESSION_ID`, which
//    Claude Code sets fresh in each Bash command, so a `/clear` needs nothing more here.
// 2. For a Legion pane (`LEGION_STATE_DIR` set), write the pane's jj attribution overlay under
//    that directory and hand on the jj config chain it layers over: `export JJ_CONFIG='<chain>'`
//    in the same file, so every jj commit a Bash command of the session makes carries an
//    `Omp-Session: <id>` line, then a `Legion-Role: <role>` line for a pane whose `LEGION_ROLE`
//    names a role, and a `Dispatch: <KEY>` line too for a pane whose environment names an issue
//    key, scoped to the jj repository of that pane's workspace — which of the pane's variables
//    say so, and how, is `paneAttributionOptions` (`exportJjSessionAttribution`,
//    `@legion/pi-shared/jj-attribution`).
//    The hook writes it, not the claim boot: that boot is the MCP server Claude Code spawns as a
//    child, and a child cannot change its parent's environment. This line replaces an earlier one
//    rather than joining it: exactly one `export JJ_CONFIG=` stands however many times the hook
//    runs, since a resume or a compaction of the same session id runs it again over the file it
//    already wrote and the chain it resolves can differ, and two such lines in one sourced file
//    would leave which overlay wins to the order they were written in. A session that is no
//    Legion pane gets nothing, and an overlay that could not be written (no jj, or a jj that
//    never answers inside its 3 s) costs the session that one export and nothing else: a line an
//    earlier run of this same id wrote is left as it stands, since `CLAUDE_ENV_FILE` is
//    `<config>/session-env/<session id>/sessionstart-hook-<n>.sh` on the pinned Claude Code
//    2.1.311 — one file per session id, so a `/clear`, which gives the session a new id, gets a
//    new and empty one — and a line already there names this same session's own overlay, still on
//    disk and still correct.
// 3. Record the CURRENT session id for this Claude process so the channel
//    server, which keeps the id it was spawned with, can follow a `/clear`.
// 4. Put the session's open Dispatch asks into the model's context, after one `envoy: <warning>`
//    line for each file the read found and did not read (a checkout's `.opencode/envoy.json`,
//    naming its rename), as the other plugins' start notices and the `dispatch` command name it.
// Plain stdout becomes context; it always exits 0 so a Dispatch outage never
// blocks a session from starting.
//
// dispatch-first (every SessionStart, and SubagentStart): puts the dispatch-first skill into the
// model's context when Dispatch is configured for the project, as
// `hookSpecificOutput.additionalContext` under the event that ran it. A subagent runs the main
// conversation's `dispatch` command and starts with no SessionStart of its own. On resume and fork
// Claude Code adds the context only when the transcript does not already hold the same text, so a
// session that started with the skill keeps one copy, and one that started without it (opened
// before this plugin version, or before Dispatch was configured) gets it. A plugin installed
// without the skill file exits non-zero naming it, which Claude Code shows the user.
//
// answers (every SessionStart, and SubagentStart): puts what people wrote to the session in the
// last 72 hours into the model's context, as
// `hookSpecificOutput.additionalContext` under the event that ran it: `readSessionAnswers`' list,
// or its failure line naming why when a read failed and no list read before has an item to show,
// and nothing when Dispatch answered that it has no answers route (`source: "unavailable"`): the
// read's notice naming that Dispatch goes to stderr instead, one line per hook process.
// The session is the hook input's `session_id`, which at SubagentStart is the parent's, the
// session a subagent's `dispatch` command writes as.
// The hook prints by `ANSWERS_BY_MS` after its process started (bun's start-up included), or
// `ANSWERS_LEAST_WAIT_MS` after its code began when the start-up took longer, carrying the last
// list read, from `answers.json` in the session's Dispatch state directory, when Dispatch has not
// answered by then; it then gives a read still in flight `ANSWERS_SETTLE_MS` more to write that
// file for the next hook, and exits 0 whatever happened. Dispatch is resolved without running a
// `!` token command first (`commands: "kept"`). A fresh process has kept none, so when that
// resolution is off with an error the hook starts this bundle again, detached, in mode
// `answers-refresh` (never named by hooks.json): that process resolves Dispatch with commands run,
// reads the list with a long deadline, which writes `answers.json`, and leaves what it read in
// `answers-refresh.json` beside it, with the Dispatch URL it targeted (`sessionDispatchUrl`, which
// runs no command), its failure line included when the command failed and the read's notice when
// it gave one. The hook carries that when
// it lands by the print deadline and names the Dispatch URL envoy.json names to the hook now, and
// otherwise the last list read from that URL (resolved the same way; a list another Dispatch
// answered never stands in) or the failure line: the refresher is in its own
// session with no stdio of the hook's, so the command always runs to its end or its 10 s timeout
// inside `envoy-config`'s own run, which kills its process group and removes its temporary output,
// and the next hook carries the list it read. One refresher runs per session at a time
// (`answers-refresh.lock`, holding its pid), so a burst of SubagentStart hooks runs the command
// once; a refresher started while envoy.json named another Dispatch answers no hook.
//
// The name a person gave the session is recorded by a bundle of its own,
// `hooks/session-title-hook.ts`: it runs before every user prompt, with the prompt blocked on it,
// so it must not pay for this bundle's zod and Dispatch client. `open-asks` records it too, from
// the same `session_title` field, so a session starts under its name before its first prompt.

import { appendFileSync, mkdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs"
import { join } from "node:path"
import { deviceLoginFile, loginLockHeldBy } from "@legion/cipher-client/device-login-file"
import { scrubProcessStreams } from "@legion/contracts/held-secrets"
import { urlForText } from "@legion/contracts/log-text"
import { formatOpenAsksSummary, linkBaseOf } from "@legion/envoy-client/dispatch-execute"
import {
  dispatchFirstSkillFile,
  readDispatchFirstContext,
} from "@legion/envoy-client/dispatch-first"
import { AnswerCut, DispatchClient } from "@legion/envoy-client/dispatch-http"
import { sessionDirectory, writeAtomically } from "@legion/envoy-client/dispatch-session-directory"
import { offWithError } from "@legion/envoy-client/envoy-config"
import { hasErrnoCode, messageFor } from "@legion/envoy-client/errors"
import {
  readSessionAnswers,
  SESSION_ANSWERS_DEADLINE_MS,
  sessionAnswersSettled,
} from "@legion/envoy-client/session-answers"
import {
  sessionConfigFile,
  sessionDispatchSettings,
  sessionDispatchUrl,
} from "@legion/envoy-client/session-settings"
import {
  exportJjSessionAttribution,
  paneAttributionOptions,
  userConfigChain,
} from "@legion/pi-shared/jj-attribution"
import { z } from "zod"
import { version as packageVersion } from "../package.json" with { type: "json" }
import { claudeProjectDirectory, configuredValue } from "../src/claude-session"
import { procStarted, sessionHandoffFile, writeSessionHandoff } from "../src/session-identity"
import { recordChosenTitle } from "../src/session-state"
import { endOnceWritten } from "./end-once-written"
import { parseHookArguments } from "./hook-arguments"
import { JJ_BASE_CHAIN_TIMEOUT_MS, OPEN_ASKS_TIMEOUT_MS } from "./open-asks-bounds"

// Every line this hook writes, the context Claude Code hands the model on stdout included, passes
// the scrub of the secrets it holds (`@legion/contracts/held-secrets`).
scrubProcessStreams()

/** What a Dispatch request of these hooks names them as: the program and the package's
 *  release. The MCP server and the `dispatch` command name themselves apart. */
const HOOKS_USER_AGENT = `claude-envoy-hooks/${packageVersion}`

const OpenAsksInput = z.object({
  session_id: z.string().min(1),
  cwd: z.string().optional(),
  session_title: z.string().optional(),
})
const DispatchFirstInput = z.object({
  hook_event_name: z.enum(["SessionStart", "SubagentStart"]),
  cwd: z.string().optional(),
})
// session_id first, as the schema always had it, so a ZodError lists its issues in the same order.
const AnswersInput = z.object({ session_id: z.string().min(1), ...DispatchFirstInput.shape })

/** When the answers hook prints, in ms after its process started: the per-request deadline, with
 *  bun's start-up and Dispatch's resolution inside it, so the session waits no longer on it than a
 *  model request on Oh My Pi waits on the same read. */
const ANSWERS_BY_MS = SESSION_ANSWERS_DEADLINE_MS
/** The least the hook waits on Dispatch once its own code runs, whatever the start-up spent:
 *  Claude Code starts every hook beside itself, so on a loaded host bun's start-up alone can pass
 *  `ANSWERS_BY_MS`, and a budget already spent would carry the failure line or a stale list while
 *  Dispatch answers at once. A read that answers in this time is carried; one that does not costs
 *  the session at most this much past the start-up. */
const ANSWERS_LEAST_WAIT_MS = 150
const ANSWERS_SETTLE_MS = 50
/**
 * The host whose envoy.json this hook reads, and its mode and the mode's own arguments, from
 * `<mode> [arguments…] [--host <claude|codex>]`. Claude Code's hooks.json names no host, so it is
 * `claude`; the Codex plugin's names `--host codex`, so a Codex session reads the same envoy.json
 * its MCP server and its other hook read (`sessionConfigFile`), and not `$CLAUDE_CONFIG_DIR`'s.
 */
const { host: HOST, mode, modeArguments } = parseHookArguments(process.argv.slice(2))

const REFRESH_LOCK = "answers-refresh.lock"
const REFRESH_OUTCOME = "answers-refresh.json"
const REFRESH_POLL_MS = 20
/** How long the refresher waits on its read: past the read's own 10 s timeout, which ends it. */
const REFRESH_READ_MS = 12_000
/** The age past which a lock is no refresher's, whatever pid it holds: past a refresher's longest
 *  run, a 10 s token command and a 10 s read after bun's start-up. */
const REFRESH_LOCK_STALE_MS = 30_000
const RefreshOutcome = z.object({
  /** When the refresher finished (epoch ms): a hook carries only an outcome from after it started. */
  finished_at: z.number(),
  /** The Dispatch URL the refresher targeted, as `sessionDispatchUrl` resolves it, the URL the
   *  hook compares with, whether or not the token command then failed; null when envoy.json names
   *  none. A hook carries only an outcome read for the URL envoy.json names to it. */
  dispatch_url: z.string().nullable(),
  text: z.string().nullable(),
  /** `readSessionAnswers`' notice that the Dispatch has no answers route, which the hook writes to
   *  stderr; null or absent when the read gave none. */
  notice: z.string().nullable().optional(),
})
/** Tests only: the file the answers hook writes its own timing to, `{ began, printed, ended }` in
 *  ms after its process started (when its code began, when it printed or found nothing to print,
 *  and when it exits), `deadline`, the print deadline it applied, and `waits`, each wait it armed
 *  on the way (`armedWait`), so a test holds the hook to its deadline by what the hook did rather
 *  than by the time bun's start-up or the host's scheduling took; and `refresher`, the refresher it
 *  started (null when it started none), so a test waits on that process's end rather than on a
 *  scan of every process on the machine. The hook writes the file whole (`writeAtomically`) as
 *  soon as it started a refresher, naming it, so a test that ended the hook before it exited
 *  still knows that refresher, and again as it exits.
 *  Unset, as Claude Code runs it, the hook writes nothing and records nothing. */
const ANSWERS_TIMING_FILE = "ENVOY_ANSWERS_TIMING_FILE"
/** The refresher this hook process started, for `ANSWERS_TIMING_FILE`: its pid, and when it
 *  started (`procStarted`), which a later process given the same pid does not share, or null where
 *  /proc does not give it at once; null when it started none. */
let startedRefresher: { readonly pid: number; readonly started: string | null } | null = null
/** Each wait the answers hook armed, for `ANSWERS_TIMING_FILE`: a look at the refresher's outcome,
 *  the Dispatch read, or the read left in flight after printing; when it armed it (ms after the
 *  process started), for how long, and the time it was armed against (`limit`). */
const armedWaits: {
  readonly kind: "refresher" | "read" | "settle"
  readonly at: number
  readonly ms: number
  readonly limit: number
}[] = []

/** How long a wait of `kind` armed at `at` (a `performance.now()` reading, now by default) lasts:
 *  until `limit`, another such reading, in whole ms because the failure line names the wait, at
 *  most `capMs` and at least `leastMs`. Recorded for `ANSWERS_TIMING_FILE`. */
function armedWait(
  kind: "refresher" | "read" | "settle",
  limit: number,
  { capMs = Number.POSITIVE_INFINITY, leastMs = 0, at = performance.now() } = {},
): number {
  const ms = Math.max(leastMs, Math.min(capMs, Math.max(0, Math.round(limit - at))))
  if (process.env[ANSWERS_TIMING_FILE] !== undefined) armedWaits.push({ kind, at, ms, limit })
  return ms
}

function writeAnswersTiming(timing: Record<string, number | null>): void {
  const timingFile = process.env[ANSWERS_TIMING_FILE]
  if (timingFile === undefined) return
  try {
    writeAtomically(
      timingFile,
      JSON.stringify({ ...timing, waits: armedWaits, refresher: startedRefresher }),
    )
  } catch {
    // The tests' seam only: a path it cannot write never changes what the hook printed or its exit.
  }
}

/** Names the refresher `pid` in `ANSWERS_TIMING_FILE` at once, when that is set: right after its
 *  spawn, while it can be no other process's pid. Its start comes from `/proc/<pid>/stat` alone (a
 *  1 to 3 ms read), never `ps`, which can take seconds (procps `ps -p` reads every process: 0.76 to
 *  0.98 s unloaded on the dev box, up to 8.2 s under load), time no part of the hook's deadline
 *  is for. With no /proc the start is null, and the test tells the refresher's end by its pid. */
function nameRefresher(pid: number): void {
  if (process.env[ANSWERS_TIMING_FILE] === undefined) return
  startedRefresher = { pid, started: procStarted(pid) ?? null }
  writeAnswersTiming({})
}

const DISPATCH_HOST_LINE = "export DISPATCH_HOST=claude"
/** What an overlay export line starts with: the one line of the env file this hook replaces
 *  rather than adds to. */
const JJ_CONFIG_EXPORT = "export JJ_CONFIG="

/** `value` as a single-quoted shell word: Claude Code sources this file before every bash command
 *  of the session, so a path or a config chain holding a space, a quote or a `$` must reach the
 *  shell as one word. A single quote inside the value ends the quoting, is passed as an escaped
 *  quote of its own, and opens it again. Claude Code's PowerShell bridge reads the single-quoted
 *  form of a value holding no quote; the `'\''` escape is POSIX `sh`'s, and that bridge's value
 *  grammar, read on the pinned 2.1.311, does not take it, so a line carrying one is no line the
 *  bridge can read — which costs the whole file there, and costs a Legion pane nothing, since
 *  Legion panes are not on Windows. */
function singleQuoted(value: string): string {
  return `'${value.replaceAll("'", "'\\''")}'`
}

/** What the env file holds, and "" when it does not exist yet: Claude Code names the file before
 *  any hook has written it. */
function envFileText(envFile: string): string {
  try {
    return readFileSync(envFile, "utf8")
  } catch (error) {
    if (!hasErrnoCode(error, "ENOENT")) throw error
    return ""
  }
}

function appendLine(envFile: string, written: string, line: string): void {
  const separator = written === "" || written.endsWith("\n") ? "" : "\n"
  appendFileSync(envFile, `${separator}${line}\n`)
}

/** Appends `line` to the env file, once: every SessionStart of the session runs this. */
function appendOnce(envFile: string, line: string): void {
  const written = envFileText(envFile)
  if (written.split("\n").includes(line)) return
  appendLine(envFile, written, line)
}

/** Writes `line` to the env file as the only line starting with `prefix`, replacing an earlier
 *  one in its place and appending when there is none: a resume or a compaction of the same
 *  session id runs the hook again over the file it already wrote, and the chain it resolves can
 *  differ, where two `export JJ_CONFIG=` lines in one sourced file would leave which overlay wins
 *  to the order they were written in. Every other line keeps its text and its place.
 *  A replacement is written through a temporary file and a rename, so a process that dies
 *  mid-write leaves the shell the whole old file, never a truncated one; with no earlier line it
 *  appends, as `appendOnce` does (`appendLine`), rather than rewriting what another hook may be
 *  appending to. */
function replaceOnce(envFile: string, prefix: string, line: string): void {
  const written = envFileText(envFile)
  const lines = written.split("\n")
  const at = lines.findIndex((existing) => existing.startsWith(prefix))
  if (at === -1) {
    appendLine(envFile, written, line)
    return
  }
  if (lines[at] === line) return
  lines[at] = line
  writeAtomically(envFile, lines.join("\n"))
}

async function openAsks(raw: unknown): Promise<void> {
  const input = OpenAsksInput.parse(raw)
  const envFile = process.env["CLAUDE_ENV_FILE"]
  const chosen = sessionConfigFile(HOST, process.env)
  if (envFile) {
    appendOnce(envFile, DISPATCH_HOST_LINE)
    if (chosen.path !== null) {
      appendOnce(envFile, `export ENVOY_CONFIG_FILE=${singleQuoted(chosen.path)}`)
    }
    const stateDir = process.env["LEGION_STATE_DIR"]
    if (stateDir) {
      try {
        const chain = await exportJjSessionAttribution(input.session_id, stateDir, {
          ...paneAttributionOptions(process.env),
          resolveBase: () => userConfigChain(JJ_BASE_CHAIN_TIMEOUT_MS),
        })
        // An overlay that could not be written leaves the file as it is: no line written, and
        // none removed. `CLAUDE_ENV_FILE` is
        // `<config>/session-env/<session id>/sessionstart-hook-<n>.sh` on the pinned Claude Code
        // 2.1.311, so the file belongs to this session id alone: an `export JJ_CONFIG=` line
        // already in it was written by an earlier run of this same id — a resume or a compaction
        // — and names this same session's own overlay, still on disk and still correct. Removing
        // it after a jj that did not answer would leave the session with no trailer, where keeping
        // it leaves the session the trailers it already had.
        if (chain !== undefined) {
          replaceOnce(envFile, JJ_CONFIG_EXPORT, `${JJ_CONFIG_EXPORT}${singleQuoted(chain)}`)
        }
      } catch (error) {
        // The overlay writer swallows its own failures, but replacing a line writes a temporary
        // file beside the env file, which needs its directory writable where appending
        // above did not: attribution must cost the session neither its exports nor its summary.
        process.stderr.write(`envoy: could not export the jj attribution — ${messageFor(error)}\n`)
      }
    }
  }
  const pluginData = process.env["CLAUDE_PLUGIN_DATA"]
  if (pluginData !== undefined && pluginData.trim().length > 0) {
    try {
      await writeSessionHandoff(sessionHandoffFile(pluginData, process.ppid), input.session_id)
    } catch (error) {
      process.stderr.write(`envoy: could not record the session id — ${messageFor(error)}\n`)
    }
  }
  try {
    await recordChosenTitle(input.session_id, input.session_title)
  } catch (error) {
    process.stderr.write(`envoy: could not record the session title — ${messageFor(error)}\n`)
  }

  const directory = claudeProjectDirectory(
    { CLAUDE_PROJECT_DIR: process.env["CLAUDE_PROJECT_DIR"] },
    input.cwd ?? process.cwd(),
  )
  const { dispatch, warnings, missing } = await sessionDispatchSettings(chosen, process.env, {
    cwd: directory,
    session: input.session_id,
  })
  for (const warning of warnings) process.stdout.write(`envoy: ${warning}\n`)
  if (dispatch.enabled) {
    try {
      // Under a token that carries a cut (a replayed agent's), Dispatch answers at that cut and
      // leaves out the person an ask waits on where it rests on a default the records cannot
      // give: the summary names a person that the answer left out as left out at the cut, as
      // `dispatch open-asks` does, not as `asked of nobody`, and prints no `Left out at <cut>:`
      // line.
      const cut = new AnswerCut()
      const snapshot = await new DispatchClient(dispatch.url, dispatch.credential, fetch, {
        deadlineMs: OPEN_ASKS_TIMEOUT_MS,
        userAgent: HOOKS_USER_AGENT,
      }).openAsks(input.session_id, undefined, cut)
      process.stdout.write(
        `Dispatch authored-ask summary:\n${formatOpenAsksSummary(snapshot, linkBaseOf(dispatch.publicUrl ?? dispatch.url), { asOf: cut.cut })}\n`,
      )
    } catch (error) {
      process.stdout.write(`Dispatch authored-ask summary unavailable: ${messageFor(error)}\n`)
    }
  } else if (dispatch.error !== null) {
    process.stdout.write(`Dispatch authored-ask summary unavailable: ${dispatch.error}\n`)
  } else if (
    missing?.oldUserFileNotice !== undefined &&
    dispatch.notice.endsWith(missing.oldUserFileNotice)
  ) {
    // The missing file is why Dispatch is off, and that notice names the OpenCode-era file this
    // machine still holds: say so and what to do. Off for any other reason says nothing.
    process.stdout.write(`Dispatch authored-ask summary unavailable: ${dispatch.notice}\n`)
  }
}

async function dispatchFirst(raw: unknown): Promise<void> {
  const input = DispatchFirstInput.parse(raw)
  const directory = claudeProjectDirectory(
    { CLAUDE_PROJECT_DIR: process.env["CLAUDE_PROJECT_DIR"] },
    input.cwd ?? process.cwd(),
  )
  const chosen = sessionConfigFile(HOST, process.env)
  if (!(await sessionDispatchSettings(chosen, process.env, { cwd: directory })).dispatch.enabled) {
    return
  }
  const pluginRoot = configuredValue(process.env["CLAUDE_PLUGIN_ROOT"])
  if (pluginRoot === undefined) {
    throw new Error("CLAUDE_PLUGIN_ROOT is unset; Claude Code sets it for every plugin hook")
  }
  process.stdout.write(
    JSON.stringify({
      hookSpecificOutput: {
        hookEventName: input.hook_event_name,
        additionalContext: readDispatchFirstContext(
          dispatchFirstSkillFile(join(pluginRoot, "skills")),
        ),
      },
    }),
  )
}

function refreshLockHeld(lock: string): boolean {
  let age: number
  let text: string
  try {
    age = Date.now() - statSync(lock).mtimeMs
    text = readFileSync(lock, "utf8")
  } catch (error) {
    if (hasErrnoCode(error, "ENOENT")) return false
    throw error
  }
  if (age > REFRESH_LOCK_STALE_MS) return false
  const pid = Number(text)
  if (!Number.isSafeInteger(pid) || pid <= 0) return true
  try {
    process.kill(pid, 0)
    return true
  } catch (error) {
    return !hasErrnoCode(error, "ESRCH")
  }
}

function takeRefreshLock(lock: string): boolean {
  for (let attempt = 0; attempt < 2; attempt++) {
    try {
      writeFileSync(lock, String(process.pid), { flag: "wx", mode: 0o600 })
      return true
    } catch (error) {
      if (!hasErrnoCode(error, "EEXIST")) throw error
    }
    if (refreshLockHeld(lock)) return false
    rmSync(lock, { force: true })
  }
  return false
}

function refreshOutcome(file: string, since: number): z.infer<typeof RefreshOutcome> | undefined {
  let value: unknown
  try {
    value = JSON.parse(readFileSync(file, "utf8"))
  } catch {
    return undefined
  }
  const outcome = RefreshOutcome.safeParse(value)
  return outcome.success && outcome.data.finished_at >= since ? outcome.data : undefined
}

type Refreshed =
  | { readonly text: string | undefined; readonly notice: string | undefined }
  | { readonly reason: string }

/** Starts the session's refresher unless one is running, and waits until `by` for what it reads.
 *  `startedAt` is when this process started (epoch ms): an outcome from before then is not this
 *  hook's. The hook carries an outcome only when the Dispatch URL its refresher targeted is
 *  `dispatchUrl`, the one envoy.json names to this hook, a failed token command's error included;
 *  any other is a refresher started while envoy.json named another, and the hook carries none of
 *  it: a hook after the refresher this one started carries the list of the Dispatch named now. */
async function refreshedAnswers(
  session: string,
  cwd: string,
  dispatchUrl: string,
  startedAt: number,
  by: number,
): Promise<Refreshed> {
  let directory: string
  try {
    directory = sessionDirectory(process.env, session)
  } catch (error) {
    // An id that is not one plain path segment has no directory for the lock and the outcome.
    return { reason: messageFor(error) }
  }
  const lock = join(directory, REFRESH_LOCK)
  if (!refreshLockHeld(lock)) {
    const refresher = Bun.spawn(
      [process.execPath, Bun.main, "answers-refresh", session, cwd, "--host", HOST],
      { stdin: "ignore", stdout: "ignore", stderr: "ignore", detached: true },
    )
    refresher.unref()
    nameRefresher(refresher.pid)
  }
  const file = join(directory, REFRESH_OUTCOME)
  for (;;) {
    const outcome = refreshOutcome(file, startedAt)
    if (outcome !== undefined) {
      if (outcome.dispatch_url === dispatchUrl) {
        return { text: outcome.text ?? undefined, notice: outcome.notice ?? undefined }
      }
      // Compared whole above; the reason reaches the session's context, so it names the URL only
      // where it is a plain http(s) URL, and by a fixed phrase otherwise (`urlForText`).
      const read =
        outcome.dispatch_url === null
          ? "no Dispatch"
          : urlForText(outcome.dispatch_url, "another Dispatch URL")
      return {
        reason: `the refresher read ${read}, not the Dispatch envoy.json names now`,
      }
    }
    // One reading of the clock both decides that the deadline has come and arms the next look.
    const now = performance.now()
    if (Math.round(by - now) <= 0) {
      return {
        reason: `a "!" command in envoy.json had not finished ${Math.round(by)} ms after the hook started`,
      }
    }
    await Bun.sleep(armedWait("refresher", by, { capMs: REFRESH_POLL_MS, at: now }))
  }
}

async function answersMessage(
  session: string,
  cwd: string,
  startedAt: number,
  by: number,
): Promise<{ readonly text: string | undefined; readonly notice?: string | undefined }> {
  const file = sessionConfigFile(HOST, process.env)
  let { dispatch } = await sessionDispatchSettings(file, process.env, {
    cwd,
    commands: "kept",
    session,
  })
  let dispatchUrl: string | undefined
  if (!dispatch.enabled && dispatch.error !== null) {
    // The configured URL alone, no command run. With none (envoy.json unreadable, Dispatch off or
    // no URL), no token command can name one either: the hook starts no refresher and carries the
    // failure line naming why, never a list read for some URL.
    dispatchUrl = await sessionDispatchUrl(file, process.env, { cwd })
    if (dispatchUrl !== undefined) {
      const refreshed = await refreshedAnswers(session, cwd, dispatchUrl, startedAt, by)
      if ("text" in refreshed) return refreshed
      dispatch = offWithError(refreshed.reason)
    }
  }
  return readSessionAnswers({
    session,
    dispatch,
    dispatchUrl,
    env: process.env,
    userAgent: HOOKS_USER_AGENT,
    // The read itself always gets the least wait, so a start-up and a resolution that spent the
    // budget on a loaded host never cost a list Dispatch answers at once.
    deadlineMs: armedWait("read", by, { leastMs: ANSWERS_LEAST_WAIT_MS }),
  })
}

async function answers(text: string): Promise<never> {
  const began = performance.now()
  const by = Math.max(ANSWERS_BY_MS, began + ANSWERS_LEAST_WAIT_MS)
  const startedAt = Date.now() - performance.now()
  let printed: number | null = null
  try {
    const input = AnswersInput.parse(JSON.parse(text))
    const directory = claudeProjectDirectory(
      { CLAUDE_PROJECT_DIR: process.env["CLAUDE_PROJECT_DIR"] },
      input.cwd ?? process.cwd(),
    )
    const { text: message, notice } = await answersMessage(
      input.session_id,
      directory,
      startedAt,
      by,
    )
    // Never to the model: a Dispatch with no answers route is the operator's to know of.
    if (notice !== undefined) process.stderr.write(`envoy: ${notice}\n`)
    if (message !== undefined) {
      await Bun.write(
        Bun.stdout,
        JSON.stringify({
          hookSpecificOutput: {
            hookEventName: input.hook_event_name,
            additionalContext: message,
          },
        }),
      )
    }
    printed = performance.now()
    await Promise.race([
      sessionAnswersSettled(input.session_id),
      Bun.sleep(armedWait("settle", by + ANSWERS_SETTLE_MS)),
    ])
  } catch (error) {
    process.stderr.write(`envoy: people's answers were not added — ${messageFor(error)}\n`)
  }
  writeAnswersTiming({ began, printed, ended: performance.now(), deadline: by })
  // Exits rather than returns: a read still running would hold the process open.
  process.exit(0)
}

/** The answers-refresh mode, which the answers hook starts detached with the session id and the
 *  project directory: resolves Dispatch with `!` commands run, reads the session's list (which
 *  writes `answers.json`) and writes what it read, and for which Dispatch URL, to
 *  `answers-refresh.json` for the hooks waiting on it. A second refresher for the session exits at
 *  once. Nothing reads its output. */
async function answersRefresh(session: string, cwd: string): Promise<never> {
  const directory = sessionDirectory(process.env, session)
  mkdirSync(directory, { recursive: true, mode: 0o700 })
  const lock = join(directory, REFRESH_LOCK)
  if (takeRefreshLock(lock)) {
    try {
      const file = sessionConfigFile(HOST, process.env)
      // The URL this refresher targets, resolved as the hook resolves the one it compares with and
      // before any command runs: when envoy.json moved on since the hook started this refresher, no
      // hook carries what it read, and when the token command fails, the hook for the same URL
      // carries this refresher's failure line naming why.
      const dispatchUrl = (await sessionDispatchUrl(file, process.env, { cwd })) ?? null
      const { dispatch } = await sessionDispatchSettings(file, process.env, { cwd, session })
      const read = await readSessionAnswers({
        session,
        dispatch,
        env: process.env,
        userAgent: HOOKS_USER_AGENT,
        deadlineMs: REFRESH_READ_MS,
      })
      const outcome: z.infer<typeof RefreshOutcome> = {
        finished_at: Date.now(),
        dispatch_url: dispatchUrl,
        text: read.text ?? null,
        notice: read.notice ?? null,
      }
      writeAtomically(join(directory, REFRESH_OUTCOME), JSON.stringify(outcome))
    } finally {
      rmSync(lock, { force: true })
    }
  }
  process.exit(0)
}

/** Whether this process holds the machine's device-login lock: `<login>.lock`, beside the login at
 *  the path cipher-client keeps it (`deviceLoginFile`: `AGENT_SECRETS_DEVICE_LOGIN_FILE`, else
 *  `$HOME/.config/legion/device-login.json`), whose first word is its holder's pid. cipher-client
 *  reads it, synchronously (`loginLockHeldBy`, as `endOnceWritten` needs): a named pipe or a link
 *  there is read as no lock, at once, so it cannot hold the hook open. */
function holdsDeviceLoginLock(): boolean {
  let login: string
  try {
    login = deviceLoginFile(process.env)
  } catch {
    // Neither the variable nor HOME names a place: this machine keeps no login, so holds no lock.
    return false
  }
  return loginLockHeldBy(login, process.pid)
}

if (mode === "answers-refresh") {
  const [session, cwd] = modeArguments
  if (session === undefined || cwd === undefined) {
    throw new Error("session-hook: answers-refresh takes a session id and a directory")
  }
  await answersRefresh(session, cwd)
}
if (mode !== "open-asks" && mode !== "dispatch-first" && mode !== "answers") {
  throw new Error(
    `session-hook: unknown mode ${JSON.stringify(mode)}; hooks.json names open-asks, dispatch-first or answers`,
  )
}
const text = await Bun.stdin.text()
if (mode === "answers") await answers(text)
const input: unknown = JSON.parse(text)
if (mode === "open-asks") {
  await openAsks(input)
  await endOnceWritten([process.stdout, process.stderr], holdsDeviceLoginLock, (code) =>
    process.exit(code),
  )
} else await dispatchFirst(input)

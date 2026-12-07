import { describe, expect, test } from "bun:test"
import { copyFileSync, mkdirSync, readdirSync, readFileSync, writeFileSync } from "node:fs"
import { join, resolve } from "node:path"
import { skipWithout } from "@legion/test-fixtures/host-tools"
import {
  temporaryDirectories,
  temporaryDirectory,
} from "@legion/test-fixtures/temporary-directories"

/** The after-release smoke of the Codex plugin. Sourcing it defines its functions and runs nothing. */
const SMOKE = resolve(import.meta.dir, "..", "scripts", "smoke-codex-shared.sh")
/** A thread's own nonce, as the smoke makes it, and the nonce sent to the other thread of L2. */
const NONCE = "envoy-first-Xk3f9Q"
const OTHER_NONCE = "envoy-second-Xk3f9Q"

// The smoke's functions run in bash and read each rollout with jq. Read once, at module scope: a
// call per row would print the warning per row.
const withoutShell = skipWithout("bash", "jq")

/**
 * Runs one function of the sourced smoke. The shell's `$0` is `-`, not the script: the script
 * reads a `$0` equal to its own path as a run of the smoke, and would start it.
 */
function smoke(
  call: readonly string[],
  env: Record<string, string> = {},
): { code: number; stdout: string; stderr: string } {
  const run = Bun.spawnSync(["bash", "-c", 'source "$1"; shift; "$@"', "-", SMOKE, ...call], {
    env: { ...process.env, ...env },
  })
  return { code: run.exitCode, stdout: run.stdout.toString(), stderr: run.stderr.toString() }
}

/** Whether the smoke's `heard` finds WORD in a reply of rollout LOG; an empty WORD is any reply. */
function heard(log: string, word: string): boolean {
  const run = smoke(["heard", log, word])
  expect(run.stderr).toBe("")
  return run.code === 0
}

/**
 * What the smoke's `reply_verdict LOG OWN [OTHER]` prints: PASS, FAIL or UNKNOWN, the verdict L2
 * gives each of its threads, with OTHER the nonce sent to the other one, and L5 its thread.
 */
function verdict(log: string, own: string, other?: string): string {
  return smoke(["reply_verdict", log, own, ...(other === undefined ? [] : [other])]).stdout
}

/**
 * Rollouts that real Codex CLI releases wrote: the TUI's (`rollout-V-tui.jsonl`) and
 * `codex exec`'s (`rollout-V-exec.jsonl`) for each V of VERSIONS, and those of the task that
 * `codex agents` started (`rollout-V-agents.jsonl`) for each V of AGENTS_VERSIONS.
 *
 * They were captured in a gVisor pod, one release at a time, each in temporary homes
 * of its own: a HOME, a CODEX_HOME for the TUI, `codex queue` and `codex agents`, and another
 * CODEX_HOME for `codex exec`. Each V came from `npm install @openai/codex@V`, its package and
 * native integrity equal to the pins of `scripts/check-codex-shared.sh`. Each Codex home held
 * `app-server-daemon/settings.json` with `{"updater":{"autoUpdateEnabled":false}}`, so no updater
 * replaced V, and a `config.toml` with `model = "gpt-6.2-astra"`, a Responses API gateway as its
 * model provider and `sandbox_mode = "danger-full-access"`: in that pod, a first 0.164.0 run
 * without it could not start Codex's bubblewrap sandbox (`bwrap: loopback: Failed RTM_NEWADDR:
 * No child process`), and its shell tool ran nothing.
 *
 * The steps, each once the turn before it had ended:
 *   1. `codex -m gpt-6.2-astra` in a tmux window in `<run>/work`, and typed
 *      `Reply with the single word typed-V.`;
 *   2. in a second window, `codex queue --thread <the TUI's thread id>
 *      --message='Reply with the single word queued-V.'`;
 *   3. in the TUI, typed `Run the shell command printf 'tool-%s-V' 42, then reply with only the
 *      word done.`;
 *   4. on 0.172.0 and 0.174.0, in a window in `<run>/overview`,
 *      `codex agents -c 'model="gpt-6.2-astra"'` (0.172.0 first offered an update, which was
 *      skipped), pressed `n` once and typed `Reply with the single word overview-V.`: the command
 *      center started that task in the directory of the selected task, `<run>/work`;
 *   5. in a window in `<run>/exec`, with the second home as CODEX_HOME,
 *      `codex exec --skip-git-repo-check --dangerously-bypass-hook-trust -m gpt-6.2-astra
 *      'Reply with the single word exec-V.'`;
 *   6. `/quit` in the TUI, and `codex app-server daemon stop` in each home.
 *
 * Each fixture is the whole rollout of one thread, every record kept, with two changes only: each
 * path lost the run directory (`<run>/work` reads `/work`), and instruction text was cut to its
 * first 200 characters and `…` (the base instructions of `session_meta`, and each part longer than
 * that of a developer message of more than 2,000 characters). The TUI's title requests wrote no
 * rollout. Each rollout is `history_mode` `paginated` with `thread_source` `user`, so none holds a
 * legacy `agent_message` or `user_message` event.
 */
const CAPTURES = resolve(import.meta.dir, "fixtures", "codex", "smoke")
const VERSIONS: readonly string[] = [
  "0.164.0",
  "0.170.0",
  "0.171.0",
  "0.172.0",
  "0.173.0",
  "0.174.0",
]
/** The versions whose captures hold a task that the `codex agents` command center started. */
const AGENTS_VERSIONS: readonly string[] = ["0.172.0", "0.174.0"]

type Surface = "tui" | "exec" | "agents"

interface Capture {
  readonly name: string
  readonly path: string
  readonly version: string
  readonly surface: Surface
  /** The words the thread was asked to reply with, each of which it replied with. */
  readonly words: readonly string[]
}

function capture(version: string, surface: Surface): Capture {
  const name = `rollout-${version}-${surface}.jsonl`
  const words: Record<Surface, readonly string[]> = {
    agents: [`overview-${version}`],
    exec: [`exec-${version}`],
    tui: [`typed-${version}`, `queued-${version}`],
  }
  return { name, path: join(CAPTURES, name), surface, version, words: words[surface] }
}

const CAPTURED: readonly Capture[] = VERSIONS.flatMap((version) => [
  capture(version, "tui"),
  capture(version, "exec"),
  ...(AGENTS_VERSIONS.includes(version) ? [capture(version, "agents")] : []),
])
const TUI_CAPTURES = CAPTURED.filter(({ surface }) => surface === "tui")

/**
 * The kinds of record that hold a reply: what the assistant wrote to the thread. A kind is the
 * record's `type`, its payload's `type`, and then an event's item's `type` or a message's `role`,
 * where the record has them. Codex's rollout policy (`persisted_rollout_item` in
 * `codex-rs/rollout/src/policy.rs` of openai/codex, alike in this on 0.164.0 to 0.174.0) writes an
 * assistant message as a `response_item` in every history mode, an `agent_message` event only in a
 * legacy rollout, and an `item_completed` event for each item of a paginated one. The reply is the
 * message's `output_text` parts, the event's `message` and the item's `Text` parts.
 */
const REPLY_KINDS: readonly string[] = [
  "response_item:message:assistant",
  "event_msg:agent_message", // a legacy rollout's; no capture holds one
  "event_msg:item_completed:AgentMessage",
]
/** The reply kinds of a paginated rollout, which writes each reply once as each of them. */
const PAGINATED_REPLY_KINDS: readonly string[] = [
  "event_msg:item_completed:AgentMessage",
  "response_item:message:assistant",
]

/**
 * Every other kind Codex writes to a rollout that the captures or the made-up rows below hold, and
 * `response_item:message:system`, which neither a capture nor a made-up row holds.
 */
const NOT_REPLY_KINDS: readonly string[] = [
  // What the user wrote, and the context Codex adds to the user's turn.
  "response_item:message:user",
  "event_msg:item_completed:UserMessage",
  "event_msg:user_message", // a legacy rollout's; no capture holds one
  // The instructions Codex gives the model.
  "response_item:message:developer",
  "response_item:additional_tools:developer",
  "response_item:message:system", // no capture holds one
  // A tool call and what the tool printed.
  "response_item:function_call",
  "response_item:function_call_output",
  "response_item:custom_tool_call",
  "response_item:custom_tool_call_output",
  "event_msg:item_completed:CommandExecution",
  // The model's reasoning, and a message one agent sends another: no capture holds one.
  "response_item:reasoning",
  "event_msg:agent_reasoning", // a legacy rollout's
  "response_item:agent_message",
  // What Codex records of the thread and its turns. The `last_agent_message` of task_complete
  // repeats the turn's last reply, which a reply record holds.
  "session_meta",
  "turn_context",
  "world_state",
  "token_usage_record",
  "event_msg:task_started",
  "event_msg:task_complete",
  "event_msg:token_count",
  "event_msg:thread_settings_applied",
]

interface RolloutRecord {
  readonly type?: unknown
  readonly payload?: {
    readonly content?: unknown
    readonly item?: { readonly type?: unknown }
    readonly role?: unknown
    readonly type?: unknown
  }
}

/** The records of rollout PATH, one JSON line each. */
function recordLines(path: string): string[] {
  const lines = readFileSync(path, "utf8").split("\n")
  if (lines.at(-1) === "") lines.pop()
  return lines
}

/** The record of a rollout line, or null for a line that is no JSON object. */
function parse(line: string): RolloutRecord | null {
  try {
    const value: unknown = JSON.parse(line)
    return typeof value === "object" && value !== null ? (value as RolloutRecord) : null
  } catch {
    return null
  }
}

function kindOf(line: string): string {
  const record = parse(line)
  if (record === null) return "a line that is no JSON object"
  const { payload } = record
  return [record.type, payload?.type, payload?.item?.type ?? payload?.role]
    .filter((part): part is string => typeof part === "string")
    .join(":")
}

/** The records of a capture before its first reply record: its thread before it has replied. */
function beforeFirstReply(captured: Capture): string[] {
  const lines = recordLines(captured.path)
  const first = lines.findIndex((line) => REPLY_KINDS.includes(kindOf(line)))
  if (first < 0) throw new Error(`${captured.name} holds no reply record`)
  return lines.slice(0, first)
}

/**
 * The kinds of the records of a capture whose line holds PHRASE, each once: a negative row's
 * precondition, that the phrase is in the records it says hold it and in no other.
 */
function holders(captured: Capture, phrase: string): string[] {
  const lines = recordLines(captured.path).filter((line) => line.includes(phrase))
  return [...new Set(lines.map(kindOf))].sort()
}

/** The kinds that hold a prompt the user typed or queued: its message and its completed item. */
const PROMPT_HOLDERS: readonly string[] = [
  "event_msg:item_completed:UserMessage",
  "response_item:message:user",
]

/**
 * The kinds that hold what the shell printed in the TUI capture of VERSION: the completed command,
 * and the output of the `function_call` that ran it on 0.164.0, or of the custom tool `exec` that
 * ran it from 0.170.0 on.
 */
function toolHolders(version: string): string[] {
  const output = version === "0.164.0" ? "function_call_output" : "custom_tool_call_output"
  return ["event_msg:item_completed:CommandExecution", `response_item:${output}`]
}

/**
 * The first sentence of the permissions instructions, which Codex gives the model in a developer
 * message of each capture, read from that record.
 */
function developerPhrase(captured: Capture): string {
  for (const line of recordLines(captured.path)) {
    if (kindOf(line) !== "response_item:message:developer") continue
    const content = parse(line)?.payload?.content
    if (!Array.isArray(content)) continue
    for (const part of content as readonly unknown[]) {
      if (typeof part !== "object" || part === null || !("text" in part)) continue
      if (typeof part.text !== "string") continue
      const [heading, sentence = ""] = part.text.split("\n")
      if (heading === "<permissions instructions>") {
        return sentence.slice(0, sentence.indexOf(".") + 1)
      }
    }
  }
  throw new Error(`${captured.name} holds no permissions instructions`)
}

/** Writes LINES, each ended by a newline, as the rollout PATH, and returns PATH. */
function writeRollout(path: string, lines: readonly string[]): string {
  writeFileSync(path, lines.map((line) => `${line}\n`).join(""))
  return path
}

describe("the captures", () => {
  const agents = AGENTS_VERSIONS.join(" and ")
  test(`are a tui and an exec rollout of each version, and an agents rollout of ${agents}`, () => {
    expect(readdirSync(CAPTURES).sort()).toEqual(CAPTURED.map(({ name }) => name).sort())
  })

  // Every record holds text, an id or a timestamp at least, so every record must be of a kind
  // that exactly one list names. A kind a later capture brings fails here until it is named.
  for (const name of readdirSync(CAPTURES).sort()) {
    test(`every record of ${name} is of a kind named either a reply or not a reply`, () => {
      const misnamed = recordLines(join(CAPTURES, name)).flatMap((line, index) => {
        const kind = kindOf(line)
        const lists = [REPLY_KINDS, NOT_REPLY_KINDS].filter((kinds) => kinds.includes(kind))
        if (lists.length === 1) return []
        const why = lists.length === 0 ? "named in neither list" : "named in both lists"
        return [`${name}:${index + 1}: ${kind}, ${why}`]
      })
      expect(misnamed).toEqual([])
    })
  }
})

describe.skipIf(withoutShell)("heard on the captures", () => {
  const root = temporaryDirectory("smoke-codex-shared-heard")

  for (const captured of CAPTURED) {
    const { name, path, version, words } = captured

    test(`hears ${words.join(" and ")} in ${name}`, () => {
      for (const word of words) expect([word, heard(path, word)]).toEqual([word, true])
    })

    for (const kind of PAGINATED_REPLY_KINDS) {
      test(`hears each reply word of ${name} in its ${kind} records alone`, () => {
        const [meta = "", ...records] = recordLines(path)
        const replies = records.filter((line) => kindOf(line) === kind)
        const log = writeRollout(join(root, `${kind}-${name}`), [meta, ...replies])
        for (const word of words) expect([word, heard(log, word)]).toEqual([word, true])
      })
    }

    test(`reads no reply in ${name} once its reply records are taken out`, () => {
      const rest = recordLines(path).filter((line) => !REPLY_KINDS.includes(kindOf(line)))
      // The user's messages and task_complete's last_agent_message still hold each word.
      for (const word of words) expect(rest.some((line) => line.includes(word))).toBe(true)
      const log = writeRollout(join(root, `no-replies-${name}`), rest)
      expect(heard(log, "")).toBe(false)
      for (const word of words) expect([word, heard(log, word)]).toEqual([word, false])
    })

    if (captured.surface !== "tui") continue

    test(`does not hear in ${name} what only the user wrote`, () => {
      const phrase = `Reply with the single word typed-${version}`
      expect(holders(captured, phrase)).toEqual([...PROMPT_HOLDERS])
      expect(heard(path, phrase)).toBe(false)
    })

    test(`does not hear in ${name} what only the tool printed`, () => {
      const phrase = `tool-42-${version}`
      expect(holders(captured, phrase)).toEqual(toolHolders(version))
      expect(heard(path, phrase)).toBe(false)
    })

    test(`does not hear in ${name} what only a developer message holds`, () => {
      const phrase = developerPhrase(captured)
      expect(holders(captured, phrase)).toEqual(["response_item:message:developer"])
      expect(heard(path, phrase)).toBe(false)
    })

    test(`hears each reply word of ${name} cut inside its last record, as Codex writes it`, () => {
      const lines = recordLines(path)
      const last = lines.pop() ?? ""
      const log = join(root, `torn-${name}`)
      writeFileSync(log, [...lines, last.slice(0, Math.floor(last.length / 2))].join("\n"))
      for (const word of words) expect([word, heard(log, word)]).toEqual([word, true])
    })
  }
})

function record(type: string, payload: Record<string, unknown>): string {
  return JSON.stringify({ payload, timestamp: "2026-12-07T10:00:00.000Z", type })
}

function assistantMessage(...parts: string[]): string {
  return record("response_item", {
    content: parts.map((text) => ({ text, type: "output_text" })),
    role: "assistant",
    type: "message",
  })
}

// Each row here makes up the record of a shape that no capture holds.
describe.skipIf(withoutShell)("heard on shapes no capture holds", () => {
  const root = temporaryDirectory("smoke-codex-shared-made-up")
  let count = 0

  /** Whether the smoke hears NONCE in a rollout of only these made-up records. */
  function heardIn(...records: string[]): boolean {
    const log = join(root, `rollout-${count++}.jsonl`)
    writeFileSync(log, `${records.join("\n")}\n`)
    return heard(log, NONCE)
  }

  test("hears the nonce in a legacy agent_message event, which no paginated capture holds", () => {
    const reply = record("event_msg", { message: `Here it is: ${NONCE}`, type: "agent_message" })
    expect(heardIn(reply)).toBe(true)
  })

  test("hears a nonce split over two output_text parts, which no capture's reply has", () => {
    expect(heardIn(assistantMessage(`Here it is: ${NONCE.slice(0, 9)}`, NONCE.slice(9)))).toBe(true)
  })

  // The Envoy message that carries the nonce reaches the thread as a user message, so only text
  // the assistant wrote shows that the thread answered it.
  const notReplies: readonly (readonly [string, string])[] = [
    [
      "a legacy user_message event",
      record("event_msg", { images: [], message: `Reply with ${NONCE}`, type: "user_message" }),
    ],
    [
      "a reasoning item",
      record("response_item", {
        content: [{ text: `I should answer ${NONCE}`, type: "reasoning_text" }],
        id: "rs_1",
        summary: [{ text: `Answering ${NONCE}`, type: "summary_text" }],
        type: "reasoning",
      }),
    ],
    [
      "a legacy agent_reasoning event",
      record("event_msg", { text: `I should answer ${NONCE}`, type: "agent_reasoning" }),
    ],
    [
      "a response_item agent_message between agents",
      record("response_item", {
        author: "/root",
        content: [{ text: `Reply with ${NONCE}`, type: "input_text" }],
        recipient: "/root/worker",
        type: "agent_message",
      }),
    ],
  ]
  for (const [shape, carrier] of notReplies) {
    test(`does not hear a nonce that only ${shape} holds, a shape no capture has`, () => {
      expect(heardIn(carrier, assistantMessage("I did not see a nonce."))).toBe(false)
    })
  }
})

// Rows 1 to 8 below are cases of a reply row and the verdict `reply_verdict` gives each, run once
// for the TUI capture of each version. A thread's rollout always holds a reply once its first
// prompt is answered, so a row reads UNKNOWN only where no reply can be read.
describe.skipIf(withoutShell)("reply_verdict", () => {
  const root = temporaryDirectory("smoke-codex-shared-verdict")

  for (const tui of TUI_CAPTURES) {
    const { name, path, version } = tui
    const queued = `queued-${version}`

    describe(`on ${name}`, () => {
      test(`row 1: own ${queued}, no other nonce: PASS`, () => {
        expect(verdict(path, queued)).toBe("PASS\n")
      })

      test(`row 2: own ${queued}, another nonce that no record holds: PASS`, () => {
        expect(readFileSync(path, "utf8")).not.toContain(OTHER_NONCE)
        expect(verdict(path, queued, OTHER_NONCE)).toBe("PASS\n")
      })

      test("row 3: own nonce that no record holds: FAIL, no reply holds it", () => {
        expect(readFileSync(path, "utf8")).not.toContain(NONCE)
        expect(verdict(path, NONCE)).toBe("FAIL\n")
      })

      test(`row 4: own ${queued}, other typed-${version}: FAIL, a reply holds the other's`, () => {
        expect(verdict(path, queued, `typed-${version}`)).toBe("FAIL\n")
      })

      test("row 5: own text that only the user's message holds: FAIL", () => {
        const phrase = `Reply with the single word ${queued}`
        expect(holders(tui, phrase)).toEqual([...PROMPT_HOLDERS])
        expect(verdict(path, phrase)).toBe("FAIL\n")
      })

      test(`row 6: own tool-42-${version}, which only the tool's output holds: FAIL`, () => {
        const tool = `tool-42-${version}`
        expect(holders(tui, tool)).toEqual(toolHolders(version))
        expect(verdict(path, tool)).toBe("FAIL\n")
      })

      test(`row 7: own ${queued} in the rollout cut before its first reply: UNKNOWN`, () => {
        const log = writeRollout(join(root, `before-reply-${name}`), beforeFirstReply(tui))
        expect(verdict(log, queued)).toBe("UNKNOWN\n")
      })

      test(`row 8: own ${queued} at a path that holds no file: UNKNOWN`, () => {
        expect(verdict(join(root, "missing", name), queued)).toBe("UNKNOWN\n")
      })
    })
  }
})

// Each pair of the two thread verdicts of L2 and the verdict `pair_verdict` gives it: one thread's
// FAIL wins over the other's UNKNOWN, and UNKNOWN names the threads whose reply could not be read.
describe.skipIf(withoutShell)("pair_verdict", () => {
  const pairs: readonly (readonly [first: string, second: string, expected: string])[] = [
    ["PASS", "PASS", "PASS"],
    ["PASS", "FAIL", "FAIL"],
    ["PASS", "UNKNOWN", "UNKNOWN second"],
    ["FAIL", "PASS", "FAIL"],
    ["FAIL", "FAIL", "FAIL"],
    ["FAIL", "UNKNOWN", "FAIL"],
    ["UNKNOWN", "PASS", "UNKNOWN first"],
    ["UNKNOWN", "FAIL", "FAIL"],
    ["UNKNOWN", "UNKNOWN", "UNKNOWN both"],
  ]

  for (const [first, second, expected] of pairs) {
    test(`first ${first}, second ${second}: ${expected}`, () => {
      const run = smoke(["pair_verdict", first, second])
      expect({ code: run.code, stdout: run.stdout }).toEqual({ code: 0, stdout: `${expected}\n` })
    })
  }
})

describe.skipIf(withoutShell)("new_thread on the captures", () => {
  const homes = temporaryDirectories("smoke-codex-shared-new-thread")

  /**
   * Puts a capture's rollout under the sessions directory of HOME, on the day Codex wrote it,
   * whole or as LINES, and returns its path.
   */
  function place(home: string, captured: Capture, lines?: readonly string[]): string {
    const day = join(home, "sessions", "2026", "12", "07")
    mkdirSync(day, { recursive: true })
    const path = join(day, captured.name)
    if (lines === undefined) copyFileSync(captured.path, path)
    else writeRollout(path, lines)
    return path
  }

  /** The thread ids the smoke records just before the overview window opens. */
  function threadIds(home: string): string {
    const run = smoke(["thread_ids"], { CODEX_HOME: home })
    expect(run.stderr).toBe("")
    expect(run.code).toBe(0)
    return run.stdout
  }

  function newThread(home: string, known: string): { code: number; stdout: string } {
    const run = smoke(["new_thread", known], { CODEX_HOME: home })
    expect(run.stderr).toBe("")
    return { code: run.code, stdout: run.stdout }
  }

  for (const version of AGENTS_VERSIONS) {
    const tui = capture(version, "tui")
    const exec = capture(version, "exec")
    const agents = capture(version, "agents")

    test(`${version}: with the tui and exec threads known, prints the agents rollout`, () => {
      const home = homes()
      place(home, tui)
      place(home, exec)
      const known = threadIds(home)
      const started = place(home, agents)
      expect(newThread(home, known)).toEqual({ code: 0, stdout: `${started}\n` })
    })

    test(`${version}: with the agents thread known too, answers 1`, () => {
      const home = homes()
      for (const captured of [tui, exec, agents]) place(home, captured)
      const known = threadIds(home)
      expect(newThread(home, known)).toEqual({ code: 1, stdout: "" })
    })

    test(`${version}: skips a new thread with no reply yet, exec cut before its reply`, () => {
      const home = homes()
      place(home, tui)
      const known = threadIds(home)
      place(home, exec, beforeFirstReply(exec))
      const started = place(home, agents)
      expect(newThread(home, known)).toEqual({ code: 0, stdout: `${started}\n` })
    })
  }

  test(`with the agents threads of ${AGENTS_VERSIONS.join(" and ")} both new, answers 2`, () => {
    const home = homes()
    const before = AGENTS_VERSIONS.flatMap((version) => [
      capture(version, "tui"),
      capture(version, "exec"),
    ])
    for (const captured of before) place(home, captured)
    const known = threadIds(home)
    for (const version of AGENTS_VERSIONS) place(home, capture(version, "agents"))
    expect(newThread(home, known)).toEqual({ code: 2, stdout: "" })
  })
})

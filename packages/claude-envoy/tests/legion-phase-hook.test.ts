import { expect, jest, test } from "bun:test"
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { daemonContract } from "@legion/contracts/daemon-contract"
import {
  EnvoyApiError,
  type PublishInput,
  type PublishResult,
} from "@legion/envoy-client/transport"
import { type ActivityInput, createLegionDaemonClient } from "@legion/pi-shared/daemon-client"
import type { ClaimCapability } from "@legion/pi-shared/legion-phase-ops"
import { OWED_READ_BOUND_MS } from "@legion/pi-shared/phase-reminder"
import { owedReminder } from "@legion/pi-shared/phase-stall"
import { ACTIVITY_REPORT_BOUND_MS } from "@legion/pi-shared/session-activity"
import { answersNever } from "@legion/pi-shared/test/daemon-state"
import pkg from "../package.json" with { type: "json" }
import {
  createPhaseHookEndpoint,
  PHASE_HOOK_REFUSAL,
  PHASE_HOOK_TOOL_NAME,
  type PhaseHookEndpoint,
  paneReminderLog,
  phaseHookToolDefinition,
  phaseStallFile,
} from "../src/legion-phase-hook"
import { waitFor } from "./channel-session-harness"

const SESSION = "6f1c2d3e-4a5b-4c6d-8e7f-9a0b1c2d3e4f"
/** The contract this build speaks, as `legion-claim.ts` reads it (`daemonContract`): this
 * checkout's. */
const PLUGIN_CONTRACT = daemonContract(pkg, import.meta.dir)

const implementer: ClaimCapability = {
  sessionID: SESSION,
  tree: "LEGION-208",
  issue: "LEGION-208",
  role: "implementer",
  secret: "U2VjcmV0",
  claimToken: "legion-legion-legion-208-implementer",
  generation: 1,
}

const WORK = "the implementing phase of LEGION-208"
const REMINDER = owedReminder(WORK)
/** The stand-in daemon's answers to `POST /legion/v1/claims/owed`. */
const owesWork = () => Response.json({ owes: true, work: WORK })
const owesNothing = () => Response.json({ owes: false, work: "" })

/**
 * The four numbers every case runs on, through the environment the endpoint is given: no test
 * waits a production interval. The architect is held off at nine reminders so only the case that
 * drives the notice reaches it.
 *
 * The clock is the real one, as `waitFor`'s is: what the cases drive is the endpoint's own
 * `setTimeout`, whose callback then awaits a daemon read, so advancing a fake clock would settle
 * nothing on its own. Every case waits for the condition it is about; the few fixed waits are the
 * ones asserting that nothing happens, which have no condition to wait for, and each is a small
 * multiple of the interval above.
 */
const QUICK_LIMITS: Record<string, string> = {
  LEGION_STALL_REMINDER_MS: "20",
  LEGION_STALL_WAITING_MS: "80",
  LEGION_STALL_RESUME_MS: "20",
  LEGION_STALL_ARCHITECT_AFTER: "9",
}

/** One record on disk, as an earlier run of this server, or an earlier release, left it. */
function recorded(state: string, count: number, extra: Record<string, unknown> = {}): string {
  return JSON.stringify({ state, count, reported: false, ...extra })
}

interface Harness {
  readonly endpoint: PhaseHookEndpoint
  readonly file: string
  /** The record on disk, or undefined when nothing has been written. */
  readonly record: () => Promise<unknown>
  /** The record as it stood when the daemon was asked what the claim owes. */
  readonly recordAtDaemonRead: () => unknown
  /** Every route this endpoint asked the daemon for, in order. */
  readonly daemonPaths: readonly string[]
  /** The lines this endpoint wrote into the bridge's inbox, in order. */
  readonly inbox: readonly string[]
  readonly published: readonly PublishInput[]
  readonly reports: readonly ActivityInput[]
  /** Every question this endpoint asked the daemon about what the claim owes, in order. */
  readonly asked: readonly unknown[]
  /** What the daemon answers `claims/owed` from now on: its record has moved. */
  readonly answersOwed: (answer: () => Response) => void
  /** Settles the claim's boot, as `startLegionClaim`'s `booted` does. */
  readonly boot: () => void
  /** How often the endpoint has said a turn of this session started (`firstTurnStarted`). */
  readonly turnsStarted: () => number
  readonly lines: readonly string[]
  readonly close: () => Promise<void>
}

async function harness(
  options: {
    readonly record?: string
    readonly claim?: ClaimCapability
    readonly env?: Record<string, string | undefined>
    /** False for a session outside a Legion pane, which has no inbox at all. */
    readonly inbox?: boolean
    /** What the bridge answers the `attempt`th inbox write; queued by default. */
    readonly inboxAnswer?: (attempt: number) => Promise<void>
    /** What the listener answers the `attempt`th publish; accepted by default. */
    readonly publish?: (
      input: PublishInput,
      attempt: number,
    ) => Promise<Pick<PublishResult, "kept">>
    /** Whether the daemon refuses every activity report: the hook still answers its worker. */
    readonly reportActivityFails?: boolean
    /** What the daemon answers `claims/owed`: that the claim owes `WORK`, unless given. */
    readonly owed?: (init: RequestInit | undefined) => Response | Promise<Response>
    /** What the daemon answers `claims/activity`: the empty 204, unless given. */
    readonly activity?: (init: RequestInit | undefined) => Response | Promise<Response>
  } = {},
): Promise<Harness> {
  const directory = await mkdtemp(join(tmpdir(), "claude-envoy-phase-hook-"))
  const file = phaseStallFile(directory, SESSION)
  if (options.record !== undefined) await writeFile(file, options.record)
  const record = async (): Promise<unknown> => {
    const raw = await readFile(file, "utf8").catch(() => undefined)
    return raw === undefined ? undefined : JSON.parse(raw)
  }
  let atRead: unknown
  let owed = options.owed ?? owesWork
  const asked: unknown[] = []
  const paths: string[] = []
  // The reminder's owed check asks one route, never the whole project (dispatch://INFRA-2694).
  const fetchStub = (async (input, init) => {
    const { pathname } = new URL(input.toString())
    paths.push(pathname)
    if (pathname === "/legion/v1/claims/owed") {
      atRead = await record()
      asked.push(JSON.parse(String(init?.body)))
      return owed(init)
    }
    if (pathname === "/legion/v1/claims/activity") {
      return options.activity?.(init) ?? new Response(null, { status: 204 })
    }
    return Response.json({ error: "no stand-in route" }, { status: 404 })
  }) as typeof fetch
  const daemon = createLegionDaemonClient("http://daemon.test", {
    pluginContract: PLUGIN_CONTRACT,
    fetch: fetchStub,
  })
  const lines: string[] = []
  const inbox: string[] = []
  const published: PublishInput[] = []
  const reports: ActivityInput[] = []
  let turnsStarted = 0
  const booted = Promise.withResolvers<void>()
  const endpoint = createPhaseHookEndpoint({
    stateFile: file,
    claim: () => options.claim,
    booted: booted.promise,
    firstTurnStarted: () => {
      turnsStarted += 1
    },
    readOwed: (question, signal) => daemon.owed(question, { signal }),
    // Through the daemon client, as the channel server sends it, so the signal the bound aborts
    // reaches the stand-in daemon's request.
    reportActivity: async (input, signal) => {
      reports.push(input)
      if (options.reportActivityFails === true) throw new Error("the daemon refused the report")
      await daemon.activity(input, { signal })
    },
    inbox:
      options.inbox === false
        ? undefined
        : async (text) => {
            inbox.push(text)
            if (options.inboxAnswer !== undefined) await options.inboxAnswer(inbox.length)
          },
    publish: async (input) => {
      published.push(input)
      return options.publish === undefined ? {} : options.publish(input, published.length)
    },
    env: { LEGION_PROJECT: "legion", ...QUICK_LIMITS, ...options.env },
    log: paneReminderLog((line) => lines.push(line)),
  })
  return {
    endpoint,
    file,
    record,
    recordAtDaemonRead: () => atRead,
    inbox,
    daemonPaths: paths,
    published,
    reports,
    asked,
    answersOwed: (answer) => {
      owed = answer
    },
    boot: booted.resolve,
    turnsStarted: () => turnsStarted,
    lines,
    close: async () => {
      // As the server's own `stop` does: no armed timer outlives the case that armed it.
      endpoint.stop()
      await rm(directory, { recursive: true, force: true })
    },
  }
}

test("the tool is declared under its own name, describes itself with the refusal a model's call gets, and takes the hook events", () => {
  const definition = phaseHookToolDefinition()
  expect(definition.name).toBe(PHASE_HOOK_TOOL_NAME)
  expect(definition.description).toBe(PHASE_HOOK_REFUSAL)
  expect(definition.inputSchema).toMatchObject({
    properties: {
      event: {
        enum: ["Stop", "StopFailure", "PostToolUse", "PostToolUseFailure", "UserPromptSubmit"],
      },
    },
    required: ["event"],
  })
})

test("a turn settling while the daemon says the claim owes work is blocked once, with the reminder naming that work, and the count is recorded before the answer", async () => {
  const { endpoint, record, recordAtDaemonRead, inbox, asked, daemonPaths, close } = await harness({
    record: recorded("active", 0),
    claim: implementer,
  })
  try {
    expect(
      await endpoint.handle({
        event: "Stop",
        lastAssistantMessage: "I pushed the branch.",
        stopHookActive: "false",
      }),
    ).toEqual({ decision: "block", reason: REMINDER })
    expect(REMINDER).toContain(`Your turn ended with ${WORK} still owed`)
    expect(asked).toEqual([
      { claimToken: implementer.claimToken, sessionId: SESSION, secret: implementer.secret },
    ])
    // The daemon is asked before the reminder is counted, and the count is on disk by the time
    // the hook answers: a reminder the worker has been given is never uncounted. What the worker
    // said rides the record with it, for a relaunch's architect notice to quote.
    const said = { reported: false, lastMessage: "I pushed the branch." }
    expect(recordAtDaemonRead()).toEqual({ state: "active", count: 0, ...said })
    expect(await record()).toEqual({ state: "active", count: 1, ...said })
    expect([...daemonPaths].sort()).toEqual([
      "/legion/v1/claims/activity",
      "/legion/v1/claims/owed",
    ])

    // The second settle of the run lets the turn end and carries its reminder from the timer, so
    // the daemon sees the turn end and can deliver a queued task.
    expect(
      await endpoint.handle({
        event: "Stop",
        lastAssistantMessage: "Still here.",
        stopHookActive: "true",
      }),
    ).toEqual({})
    expect(inbox).toEqual([])
    await waitFor(async () => inbox.length > 0, "the timer's reminder to reach the inbox")
    expect(inbox).toEqual([REMINDER])
    expect(await record()).toEqual({
      state: "active",
      count: 2,
      reported: false,
      lastMessage: "Still here.",
    })
  } finally {
    await close()
  }
})

// Both ways on this host: the daemon's answer that the claim owes nothing blocks no `Stop`,
// and its timer, which asks again when it is due, writes nothing into the session.
test("a turn the daemon says owes nothing is blocked by nothing, from the Stop or its timer", async () => {
  const { endpoint, record, inbox, asked, close } = await harness({
    record: recorded("active", 1),
    claim: implementer,
    owed: owesNothing,
  })
  try {
    expect(
      await endpoint.handle({ event: "Stop", lastAssistantMessage: "Completed the phase." }),
    ).toEqual({})
    // The restored count makes this settle's reminder a timer's; it asks the daemon when it is
    // due, and the answer is the same. A case asserting that nothing happens has no condition to
    // wait for, so this is one of the file's fixed waits, three times the reminder interval.
    await waitFor(async () => asked.length === 1, "the timer to ask the daemon")
    await Bun.sleep(60)
    expect(inbox).toEqual([])
    expect(await record()).toEqual({
      state: "active",
      count: 1,
      reported: false,
      lastMessage: "Completed the phase.",
    })
  } finally {
    await close()
  }
})

test("a daemon that does not say what the claim owes blocks no Stop and sends no reminder", async () => {
  for (const [failure, answer] of [
    ["a refusal", () => Response.json({ error: "the daemon is restarting" }, { status: 503 })],
    ["an answer the contract refuses", () => Response.json({ owes: true, work: "" })],
  ] as const) {
    const { endpoint, inbox, asked, boot, lines, close } = await harness({
      record: recorded("active", 0),
      claim: implementer,
      owed: answer,
    })
    try {
      expect(
        await endpoint.handle({ event: "Stop", lastAssistantMessage: "Pushed." }),
        failure,
      ).toEqual({})
      boot()
      await waitFor(async () => asked.length === 2, "the resume timer to ask the daemon")
      // A case asserting that nothing happens has no condition to wait for: one of the file's
      // fixed waits, three times the reminder interval.
      await Bun.sleep(60)
      expect(inbox, failure).toEqual([])
      expect(
        lines.filter((line) =>
          line.startsWith(
            "warn: legion: the daemon did not say what this claim owes; no reminder is sent",
          ),
        ),
        failure,
      ).toHaveLength(1)
    } finally {
      await close()
    }
  }
})

// A timer whose check decides not to remind clears the wake it armed, and this host, which
// otherwise reports only at `Stop`, reports that at once: a reported wake that is due and past
// holds the pod from its idle release.
test("a timer that decides not to remind clears the wake and sends a report", async () => {
  for (const [label, answer] of [
    ["an answer that the claim owes nothing", owesNothing],
    ["a refusal", () => Response.json({ error: "the daemon is restarting" }, { status: 503 })],
  ] as const) {
    const { endpoint, inbox, reports, close } = await harness({
      record: recorded("active", 1),
      claim: implementer,
      owed: answer,
    })
    try {
      expect(
        await endpoint.handle({ event: "Stop", lastAssistantMessage: "Pushed." }),
        label,
      ).toEqual({})
      expect(reports, label).toHaveLength(1)
      expect(
        Date.parse(String(reports[0]?.activity.phase.nextReminderAt)),
        "the settle's report carries the wake its timer is due at",
      ).not.toBeNaN()

      await waitFor(async () => reports.length === 2, "the timer's report")
      expect(reports[1]?.activity.phase, label).toEqual({ nextReminderAt: null })
      expect(reports[1]?.activity.backgroundWork, label).toEqual({ running: false, kinds: [] })
      expect(inbox, label).toEqual([])
    } finally {
      await close()
    }
  }
})

// The report a timer sends after it clears the wake says what this launch's own background work
// is, from the reading the record keeps of it (`backgroundReading`). A launch moves the claim's
// generation and clears the daemon's stored report, and no task of the process it replaced
// outlives that process, so a fresh launch reports no background work, and reports it even when
// its first turn ended in a `StopFailure`, which reports nothing itself: a claim never reported
// holds its pod. A server Claude Code restarts inside one `claude` process keeps the claim's
// generation and repeats that generation's reading, since a task the last `Stop` saw may still be
// running. `StopFailure` carries no `${background_tasks}`, so a refused turn that ran a tool
// counts as leaving background work. Every case here ends on a timer whose check finds nothing
// owed.

function backgroundReading(
  backgroundWork: boolean,
  toolSince: boolean,
  generation = implementer.generation,
): Record<string, unknown> {
  return { backgroundReading: { generation, backgroundWork, toolSince } }
}

test("a fresh launch whose first turn ends in StopFailure is reported by the timer that follows, with no background work", async () => {
  const { endpoint, record, reports, asked, boot, close } = await harness({
    record: recorded("active", 0),
    claim: implementer,
    owed: owesNothing,
  })
  try {
    boot()
    await endpoint.handle({ event: "UserPromptSubmit", prompt: "Implement LEGION-208." })
    expect(
      await endpoint.handle({
        event: "StopFailure",
        lastAssistantMessage: "API Error: Overloaded",
      }),
    ).toEqual({})
    expect(reports).toEqual([])
    expect(await record()).toEqual({ state: "active", count: 0, reported: false })

    await waitFor(async () => reports.length === 1, "the refused turn's timer's report")
    expect(asked).toHaveLength(1)
    expect(reports[0]?.activity.phase).toEqual({ nextReminderAt: null })
    expect(reports[0]?.activity.backgroundWork).toEqual({ running: false, kinds: [] })
  } finally {
    await close()
  }
})

test("a fresh launch whose refused turn ran a tool is reported by the timer as background work", async () => {
  const { endpoint, record, reports, boot, close } = await harness({
    record: recorded("active", 0),
    claim: implementer,
    owed: owesNothing,
  })
  try {
    boot()
    await endpoint.handle({ event: "UserPromptSubmit", prompt: "Implement LEGION-208." })
    // The tool may have started a background task, and the `StopFailure` that ends the turn
    // cannot say whether it did.
    await endpoint.handle({ event: "PostToolUse", toolName: "Bash", agentId: "" })
    expect(await record()).toMatchObject(backgroundReading(false, true))
    expect(
      await endpoint.handle({
        event: "StopFailure",
        lastAssistantMessage: "API Error: Overloaded",
      }),
    ).toEqual({})
    await waitFor(async () => reports.length === 1, "the refused turn's timer's report")
    expect(reports[0]?.activity.phase).toEqual({ nextReminderAt: null })
    expect(reports[0]?.activity.backgroundWork).toEqual({
      running: true,
      kinds: ["claude-background-task"],
    })
    // The record keeps it, so a server restarted before the next `Stop` reports it too.
    expect(await record()).toMatchObject(backgroundReading(true, false))
  } finally {
    await close()
  }
})

test("a server restarted inside its launch repeats that launch's background work from its first timer", async () => {
  const { reports, boot, close } = await harness({
    record: recorded("active", 0, backgroundReading(true, false)),
    claim: implementer,
    owed: owesNothing,
  })
  try {
    // No `Stop` has reached this server: the resume timer's report is all it sends.
    boot()
    await waitFor(async () => reports.length === 1, "the resume timer's report")
    expect(reports[0]?.activity.phase).toEqual({ nextReminderAt: null })
    expect(reports[0]?.activity.backgroundWork).toEqual({
      running: true,
      kinds: ["claude-background-task"],
    })
  } finally {
    await close()
  }
})

test("a relaunch whose record holds the background work of the launch before it reports none", async () => {
  const relaunched: ClaimCapability = { ...implementer, generation: implementer.generation + 1 }
  const { reports, boot, close } = await harness({
    record: recorded("active", 0, backgroundReading(true, false, implementer.generation)),
    claim: relaunched,
    owed: owesNothing,
  })
  try {
    boot()
    await waitFor(async () => reports.length === 1, "the resume timer's report")
    expect(reports[0]?.activity.phase).toEqual({ nextReminderAt: null })
    expect(reports[0]?.activity.backgroundWork).toEqual({ running: false, kinds: [] })
  } finally {
    await close()
  }
})

test("a timer that clears the wake after a Stop repeats the background work that Stop saw", async () => {
  const { endpoint, record, reports, close } = await harness({
    record: recorded("active", 0),
    claim: implementer,
    owed: owesNothing,
  })
  try {
    await endpoint.handle({
      event: "Stop",
      lastAssistantMessage: "Waiting for the build.",
      backgroundTasks: JSON.stringify([{ id: "bg_1", status: "running" }]),
    })
    expect(reports).toHaveLength(1)
    expect(reports[0]?.activity.backgroundWork).toEqual({
      running: true,
      kinds: ["claude-background-task"],
    })
    // The reading a server restarted after this `Stop` repeats.
    expect(await record()).toMatchObject(backgroundReading(true, false))
    await waitFor(async () => reports.length === 2, "the timer's report")
    expect(reports[1]?.activity.phase).toEqual({ nextReminderAt: null })
    expect(reports[1]?.activity.backgroundWork).toEqual({
      running: true,
      kinds: ["claude-background-task"],
    })
  } finally {
    await close()
  }
})

// No handler waits for the report a timer sends after it clears the wake, so the `Stop`'s 3 s
// bound does not cut it off: a daemon slower than that still takes it.
test(
  "the report a timer sends after clearing the wake is not cut off at the turn-end bound",
  async () => {
    // The `Stop`'s report is answered at once. The timer's is held until the case releases it,
    // and fails as `fetch` does if its caller aborts it.
    const signals: (AbortSignal | undefined)[] = []
    let release: ((answer: Response) => void) | undefined
    const activity = (init: RequestInit | undefined): Response | Promise<Response> => {
      const signal = init?.signal ?? undefined
      signals.push(signal)
      if (signals.length === 1) return new Response(null, { status: 204 })
      const answer = Promise.withResolvers<Response>()
      signal?.addEventListener("abort", () => answer.reject(signal.reason), { once: true })
      release = answer.resolve
      return answer.promise
    }
    // The restored count makes the settle's reminder a timer's.
    const { endpoint, reports, lines, close } = await harness({
      record: recorded("active", 1),
      claim: implementer,
      owed: owesNothing,
      activity,
    })
    try {
      expect(await endpoint.handle({ event: "Stop", lastAssistantMessage: "Pushed." })).toEqual({})
      await waitFor(async () => reports.length === 2, "the timer's report")
      expect(reports[1]?.activity.phase).toEqual({ nextReminderAt: null })

      // A real wait past the turn-end bound: the bound is a real `setTimeout` inside
      // `withBound`, and a bound that does not fire gives nothing to await.
      await Bun.sleep(ACTIVITY_REPORT_BOUND_MS + 300)
      expect(signals).toHaveLength(2)
      expect(signals[1]?.aborted).toBe(false)

      release?.(new Response(null, { status: 204 }))
      // A report that lands writes nothing, so this is one of the file's fixed waits.
      await Bun.sleep(20)
      expect(
        lines.filter((line) => line.includes("activity report did not reach the daemon")),
      ).toEqual([])
    } finally {
      await close()
    }
  },
  ACTIVITY_REPORT_BOUND_MS + 10_000,
)

// INFRA-945: every settle tells the daemon what this session is doing, so the idle rule can
// decide whether the pane's pod may be released. A turn ending with a background task of the
// worker's own still running names it; a report the daemon refuses costs the worker nothing.
test("the Stop hook reports what this session is doing to the daemon", async () => {
  const { endpoint, reports, close } = await harness({
    record: recorded("active", 0),
    claim: implementer,
  })
  try {
    await endpoint.handle({
      event: "Stop",
      lastAssistantMessage: "Waiting for the build.",
      backgroundTasks: JSON.stringify([{ id: "bg_1", status: "running" }]),
    })
    expect(reports).toHaveLength(1)
    expect(reports[0]).toMatchObject({
      claimToken: "legion-legion-legion-208-implementer",
      sessionId: SESSION,
      secret: implementer.secret,
      activity: {
        backgroundWork: { running: true, kinds: ["claude-background-task"] },
      },
    })
    expect(Date.parse(String(reports[0]?.activity.at))).not.toBeNaN()

    // The task has ended: the next settle says so, and reports again even though the turn
    // earned no reminder — a claim with no report after its last turn is never released.
    await endpoint.handle({ event: "Stop", lastAssistantMessage: "Done.", backgroundTasks: "[]" })
    expect(reports).toHaveLength(2)
    expect(reports[1]?.activity.backgroundWork).toEqual({ running: false, kinds: [] })
    expect(
      Date.parse(String(reports[1]?.activity.phase.nextReminderAt)),
      "the second settle's reminder is armed on a timer, and the report says when",
    ).not.toBeNaN()
  } finally {
    await close()
  }
})

test("a report the daemon refuses still leaves the worker its reminder", async () => {
  const { endpoint, reports, lines, close } = await harness({
    record: recorded("active", 0),
    claim: implementer,
    reportActivityFails: true,
  })
  try {
    expect(await endpoint.handle({ event: "Stop", lastAssistantMessage: "Pushed." })).toEqual({
      decision: "block",
      reason: REMINDER,
    })
    expect(reports).toHaveLength(1)
    expect(
      lines.some((line) => line.includes("activity report did not reach the daemon")),
    ).toBeTrue()
  } finally {
    await close()
  }
})

// INFRA-2746 R7: the `Stop` hook awaits the owed read and then the activity report, and Claude
// Code ends the hook at 30 s. Each wait has its bound, so a daemon that answers neither route costs
// the turn end the two bounds, about 6 s, and is left no open request.
test(
  "a Stop finishes inside its bound when the daemon answers no route",
  async () => {
    const owed = answersNever()
    const activity = answersNever()
    const { endpoint, inbox, lines, close } = await harness({
      record: recorded("active", 0),
      claim: implementer,
      owed: owed.route,
      activity: activity.route,
    })
    try {
      const started = performance.now()
      const answer = await endpoint.handle({ event: "Stop", lastAssistantMessage: "Pushed." })
      const elapsed = performance.now() - started

      // R7's literal bound, well inside Claude Code's 30 s hook limit, so a raised bound fails.
      expect(elapsed).toBeLessThan(7_000)
      expect(answer).toEqual({})
      expect(inbox).toEqual([])
      expect(owed.signals).toHaveLength(1)
      expect(owed.signals[0]?.aborted).toBe(true)
      expect(activity.signals).toHaveLength(1)
      expect(activity.signals[0]?.aborted).toBe(true)
      expect(
        lines.filter(
          (line) =>
            line.startsWith(
              "warn: legion: the daemon did not say what this claim owes; no reminder is sent",
            ) && line.includes(`"cause":"no answer within ${OWED_READ_BOUND_MS}ms"`),
        ),
      ).toHaveLength(1)
      expect(
        lines.filter(
          (line) =>
            line.startsWith(
              "warn: legion: this session's activity report did not reach the daemon",
            ) && line.includes(`"error":"no answer within ${ACTIVITY_REPORT_BOUND_MS}ms"`),
        ),
      ).toHaveLength(1)
    } finally {
      await close()
    }
  },
  OWED_READ_BOUND_MS + ACTIVITY_REPORT_BOUND_MS + 10_000,
)

test("a session holding no claim reports nothing", async () => {
  const { endpoint, reports, close } = await harness({ record: recorded("active", 0) })
  try {
    expect(await endpoint.handle({ event: "Stop", lastAssistantMessage: "Pushed." })).toEqual({})
    expect(reports).toEqual([])
  } finally {
    await close()
  }
})

test("a settle that says what it waits on buys the quiet wait, and is reminded once after it", async () => {
  const { endpoint, record, inbox, close } = await harness({
    record: recorded("active", 0),
    claim: implementer,
  })
  try {
    expect(
      await endpoint.handle({
        event: "Stop",
        lastAssistantMessage: "WAITING on CI to go green on the branch.",
      }),
    ).toEqual({})
    const waiting = { reported: false, lastMessage: "WAITING on CI to go green on the branch." }
    expect(await record()).toEqual({ state: "waiting", count: 0, ...waiting })
    // Nothing is sent into the wait itself.
    await Bun.sleep(30)
    expect(inbox).toEqual([])
    await waitFor(async () => inbox.length > 0, "the reminder the wait earned")
    expect(inbox).toEqual([REMINDER])
    expect(await record()).toEqual({ state: "active", count: 1, ...waiting })
    // One reminder, not a second from the same wait.
    await Bun.sleep(60)
    expect(inbox).toEqual([REMINDER])
  } finally {
    await close()
  }
})

// `StopFailure` runs instead of `Stop` when the turn ended on an API error, and its
// `${last_assistant_message}` is the error text rather than anything the worker said ("Hooks
// reference", code.claude.com/docs/en/hooks). That is the provider refusing the turn, so the
// answer carries no continuation: the host would turn one into another turn at once and the
// provider would refuse that one the same way, as it did for dispatch://INFRA-264's implementer.
// One timer is armed all the same, because the task that refused turn carried ended with it and
// nothing else would wake this worker: a single transient refusal would otherwise leave the issue
// idle. A refusal that can clear fails no claim (dispatch://INFRA-4508), so the reminders keep
// their pace; the daemon fails the claim at once for a refusal whose status cannot clear, a
// reminder's own turn included, which it judges from the bridge's turn-outcome report, and
// answers then that it owes nothing, and the test below this one holds that a failed claim's
// session is reminded of nothing.
test("a turn that ended on an API error carries no continuation, and is woken once by its timer", async () => {
  const { endpoint, record, inbox, close } = await harness({
    record: recorded("active", 0, { lastMessage: "I pushed the branch." }),
    claim: implementer,
  })
  try {
    expect(
      await endpoint.handle({
        event: "StopFailure",
        lastAssistantMessage: "API Error: Rate limit reached",
      }),
    ).toEqual({})
    // The words the worker last said stand: the provider's error text is not one of them, and a
    // turn the worker never read moves nothing.
    expect(await record()).toEqual({
      state: "active",
      count: 0,
      reported: false,
      lastMessage: "I pushed the branch.",
    })
    // Nothing is sent as the turn ends; the reminder comes from the timer instead.
    expect(inbox).toEqual([])
    await waitFor(async () => inbox.length > 0, "the reminder the refused turn's timer carries")
    expect(inbox).toEqual([REMINDER])
    // One wake, not a run of them: the next refusal arms the next one. An assertion that nothing
    // more arrives has no signal to await, so this is one of the file's fixed waits, three times
    // the reminder interval the harness sets above.
    await Bun.sleep(60)
    expect(inbox).toEqual([REMINDER])
    expect(await record()).toEqual({
      state: "active",
      count: 1,
      reported: false,
      lastMessage: "I pushed the branch.",
    })
  } finally {
    await close()
  }
})

test("a stop that ends a worker's turn reports its activity and arms the reminder at its pace, as StopFailure does", async () => {
  const daemon = Promise.withResolvers<Response>()
  const reportStarted = Promise.withResolvers<void>()
  const { endpoint, reports, asked, inbox, close } = await harness({
    claim: implementer,
    activity: () => {
      reportStarted.resolve()
      return daemon.promise
    },
  })
  try {
    await endpoint.handle({ event: "UserPromptSubmit", prompt: "Implement LEGION-208." })
    jest.useFakeTimers()
    const stoppedAt = Date.now()
    expect(endpoint.bridgeStopSettled("stopped")).toBeUndefined()
    await reportStarted.promise
    const wake = Date.parse(reports[0]?.activity.phase.nextReminderAt ?? "")
    const pace = Number(QUICK_LIMITS["LEGION_STALL_REMINDER_MS"])
    expect(wake).toBe(stoppedAt + pace)
    jest.advanceTimersByTime(pace)
    jest.useRealTimers()
    await waitFor(async () => inbox.length === 1, "the usual reminder while activity is unanswered")
    expect(inbox).toEqual([REMINDER])
    expect(asked).toHaveLength(1)
  } finally {
    jest.useRealTimers()
    daemon.resolve(new Response(null, { status: 204 }))
    await close()
  }
})

test("a stop that ends a worker's turn gives no Stop continuation", async () => {
  const { endpoint, record, asked, inbox, close } = await harness({
    claim: implementer,
    record: recorded("active", 0),
  })
  try {
    await endpoint.handle({ event: "UserPromptSubmit", prompt: "Implement LEGION-208." })
    jest.useFakeTimers()
    expect(endpoint.bridgeStopSettled("stopped")).toBeUndefined()
    await Promise.resolve()
    expect(asked).toEqual([])
    expect(inbox).toEqual([])
    expect(await record()).toMatchObject({ count: 0 })
    jest.advanceTimersByTime(Number(QUICK_LIMITS["LEGION_STALL_REMINDER_MS"]))
    jest.useRealTimers()
    await waitFor(async () => inbox.length === 1, "the timer's own delivery")
    expect(inbox).toEqual([REMINDER])
  } finally {
    jest.useRealTimers()
    await close()
  }
})

test("a stop answered nothing to stop, or one that did not take, changes nothing in the reminder", async () => {
  const { endpoint, record, reports, asked, inbox, close } = await harness({ claim: implementer })
  try {
    await endpoint.handle({ event: "UserPromptSubmit", prompt: "Implement LEGION-208." })
    const before = await record()
    jest.useFakeTimers()
    endpoint.bridgeStopSettled("nothing")
    endpoint.bridgeStopSettled("not_taken")
    jest.advanceTimersByTime(3 * Number(QUICK_LIMITS["LEGION_STALL_REMINDER_MS"]))
    await Promise.resolve()
    expect(await record()).toEqual(before)
    expect(reports).toEqual([])
    expect(asked).toEqual([])
    expect(inbox).toEqual([])
    jest.useRealTimers()
    expect(await endpoint.handle({ event: "Stop", lastAssistantMessage: "Pushed." })).toEqual({
      decision: "block",
      reason: REMINDER,
    })
  } finally {
    jest.useRealTimers()
    await close()
  }
})

// The daemon failing this role's claim is its word that this session is finished, and the daemon
// answers that the failed claim owes nothing.
// It is what ends the reminding here, since this host sees a refused turn only as the
// `StopFailure` of the turn it refused: the timer that turn arms asks the daemon, and reminds
// nothing.
test("a refused turn whose claim the daemon has failed is reminded of nothing", async () => {
  const { endpoint, record, inbox, asked, lines, close } = await harness({
    record: recorded("active", 1),
    claim: implementer,
    owed: owesNothing,
  })
  try {
    expect(
      await endpoint.handle({
        event: "StopFailure",
        lastAssistantMessage: "API Error: Refusal (reasoning_extraction)",
      }),
    ).toEqual({})
    await waitFor(async () => asked.length > 0, "the owed check the refused turn's timer runs")
    // A case asserting that nothing happens has no condition to wait for, so this is one of the
    // file's fixed waits (its header says why a fake clock settles nothing here), three times
    // the reminder interval above.
    await Bun.sleep(60)
    expect(inbox).toEqual([])
    expect(await record()).toEqual({ state: "active", count: 1, reported: false })
    expect(lines.some((line) => line.includes("the daemon says this claim owes nothing"))).toBe(
      true,
    )
  } finally {
    await close()
  }
})

// INFRA-484: the update message reaches Claude Code as an inbound message, and
// `ready_for_update` finishes nothing the daemon records. The `Stop` of the turn the worker
// answers in must still block nothing: a blocked `Stop` continues that same turn, so the work it
// did would go with the pod, and before the round's bound the daemon waits for every turn to end.
test("a ready_for_update answer blocks no Stop: the answering turn ends, and nothing is armed in the wait", async () => {
  const { endpoint, record, inbox, close } = await harness({
    record: recorded("active", 1),
    claim: implementer,
  })
  try {
    // What the server's CallTool handler does once `ready_for_update` returned without throwing
    // (`./src/envoy-channel-server`): the worker has pushed what it wants kept and waits for its
    // process to be replaced.
    endpoint.updateAnswered()
    expect(await record()).toEqual({ state: "waiting", count: 0, reported: false })
    // Claude Code's own `PostToolUse` for the call that answered: the worker ran a real tool
    // call, which does not take the wait back.
    expect(await endpoint.handle({ event: "PostToolUse" })).toEqual({})
    // It may have started a background task, so the launch's reading notes a tool since.
    expect(await record()).toEqual({
      state: "waiting",
      count: 0,
      reported: false,
      ...backgroundReading(false, true),
    })

    const answered = "Pushed everything and answered; waiting for the new pod."
    expect(await endpoint.handle({ event: "Stop", lastAssistantMessage: answered })).toEqual({})
    const said = { reported: false, lastMessage: answered }
    expect(await record()).toEqual({ state: "waiting", count: 0, ...said })
    // Nothing is written into the wait the answer created, and nothing ever will be: it arms no
    // timer at all. The daemon's update round is its watchdog, and a reminder fired here would be
    // a prompt, which starts a turn of work the replacement throws away, and before the round's
    // bound a running turn holds that replacement back (INFRA-484, the `awaiting-update` state of
    // `@legion/pi-shared/phase-stall`, which a record holds as the plain `waiting`). A case
    // asserting that nothing happens has no condition to wait for, so this is one of the file's
    // fixed waits, over the quiet wait itself and so over every wait this endpoint arms, and the
    // endpoint's own `setTimeout` is what runs on the real clock. The WAITING reply's own wait
    // keeps its reminder, which its own case holds.
    await Bun.sleep(200)
    expect(inbox).toEqual([])
    expect(await record()).toEqual({ state: "waiting", count: 0, ...said })
  } finally {
    await close()
  }
})

test("the prompt that carries this endpoint's own reminder does not reset its count", async () => {
  const { endpoint, record, inbox, close } = await harness({
    record: recorded("active", 1),
    claim: implementer,
  })
  try {
    expect(await endpoint.handle({ event: "Stop", lastAssistantMessage: "Still here." })).toEqual(
      {},
    )
    await waitFor(async () => inbox.length > 0, "the timer's reminder to reach the inbox")
    const said = { reported: false, lastMessage: "Still here." }
    expect(await record()).toEqual({ state: "active", count: 2, ...said })
    expect(await endpoint.handle({ event: "UserPromptSubmit", prompt: inbox[0] ?? "" })).toEqual({})
    expect(await record()).toEqual({ state: "active", count: 2, ...said })
  } finally {
    await close()
  }
})

test("every prompt submitted says a turn of this session has started, before the phase gate", async () => {
  // The claim's first-turn signal, which the channel server answers by taking this session's
  // Envoy name when its claim boot has registered the step by then, and by nothing when it has
  // not (`onFirstTurn`, `src/envoy-channel-server.ts`). This endpoint draws no such line: it
  // fires the signal before the gate below, for the bridge's seeding `/rename` turn — which
  // runs before any claim exists, since it writes the transcript the boot waits for — as for
  // an architect's turn, and the server decides what each comes to.
  const seeding = await harness()
  expect(await seeding.endpoint.handle({ event: "UserPromptSubmit", prompt: "/rename" })).toEqual(
    {},
  )
  expect(seeding.turnsStarted()).toBe(1)
  await seeding.close()

  const architect = await harness({ claim: { ...implementer, role: "architect" } })
  await architect.endpoint.handle({ event: "UserPromptSubmit", prompt: "plan it" })
  expect(architect.turnsStarted()).toBe(1)
  await architect.close()

  const worker = await harness({ record: recorded("active", 0), claim: implementer })
  await worker.endpoint.handle({ event: "PostToolUse", toolName: "Bash" })
  await worker.endpoint.handle({ event: "Stop" })
  expect(worker.turnsStarted()).toBe(0)
  await worker.endpoint.handle({ event: "UserPromptSubmit", prompt: "implement it" })
  await worker.endpoint.handle({ event: "UserPromptSubmit", prompt: "and again" })
  // Once per prompt: the step behind the signal claims once however often it is run
  // (`claimRoleAtFirstTurn`, `@legion/pi-shared/legion-claim-core`).
  expect(worker.turnsStarted()).toBe(2)
  // A call the model made itself is refused before anything moves, this signal included.
  expect(await worker.endpoint.handle({ event: "WhateverIsThis" })).toEqual({
    error: PHASE_HOOK_REFUSAL,
  })
  expect(worker.turnsStarted()).toBe(2)
  await worker.close()
})

// Every prompt but this endpoint's own reminder is an inbound message — the daemon's task, an
// Envoy delivery this server wrote, a person's message — and moves the rhythm's count and
// nothing else.
test("every other prompt is an inbound message, which starts the count again", async () => {
  const { endpoint, record, close } = await harness({
    record: recorded("active", 2),
    claim: implementer,
  })
  try {
    for (const prompt of [
      "Envoy delivery from the architect: the architect asks for a status",
      "Implement INFRA-220.",
    ]) {
      expect(await endpoint.handle({ event: "UserPromptSubmit", prompt })).toEqual({})
      expect(await record()).toEqual({ state: "active", count: 0, reported: false })
    }
  } finally {
    await close()
  }
})

// The daemon's own update message reaches a role whose phase has closed as a prompt like any
// other, an Envoy delivery this server wrote. With no model of the phase, nothing a prompt moves
// can decide that a reminder goes out, so the daemon's answer that the claim owes nothing keeps it
// quiet: no guard says so, the construction does.
test("an update message sent to a role whose phase is closed produces no reminder", async () => {
  const { endpoint, inbox, asked, close } = await harness({
    record: recorded("active", 0),
    claim: implementer,
    owed: owesNothing,
  })
  try {
    expect(
      await endpoint.handle({ event: "PostToolUse", toolName: "mcp__legion__legion" }),
    ).toEqual({})
    expect(await endpoint.handle({ event: "Stop", lastAssistantMessage: "Handed off." })).toEqual(
      {},
    )

    expect(
      await endpoint.handle({
        event: "UserPromptSubmit",
        prompt: "Your pod is being updated: push what you keep.",
      }),
    ).toEqual({})
    expect(
      await endpoint.handle({ event: "Stop", lastAssistantMessage: "Nothing of mine to push." }),
    ).toEqual({})
    expect(
      await endpoint.handle({ event: "Stop", lastAssistantMessage: "Still nothing." }),
    ).toEqual({})
    expect(asked).toHaveLength(3)
    // A case asserting that nothing happens has no condition to wait for.
    await Bun.sleep(60)
    expect(inbox).toEqual([])
  } finally {
    await close()
  }
})

test("a helper agent's tool call is not the worker working, and does not reset the count", async () => {
  const { endpoint, record, close } = await harness({
    record: recorded("active", 2),
    claim: implementer,
  })
  try {
    // A helper's call is noted in the launch's background reading all the same: it may have
    // started a background task too.
    for (const event of ["PostToolUse", "PostToolUseFailure"]) {
      expect(await endpoint.handle({ event, toolName: "Bash", agentId: "agent-7" })).toEqual({})
      expect(await record()).toEqual({
        state: "active",
        count: 2,
        reported: false,
        ...backgroundReading(false, true),
      })
    }
    expect(await endpoint.handle({ event: "PostToolUse", toolName: "Bash", agentId: "" })).toEqual(
      {},
    )
    expect(await record()).toEqual({
      state: "active",
      count: 0,
      reported: false,
      ...backgroundReading(false, true),
    })
  } finally {
    await close()
  }
})

test("a tool call that failed is work too, and resets the count", async () => {
  const { endpoint, record, close } = await harness({
    record: recorded("active", 2),
    claim: implementer,
  })
  try {
    expect(
      await endpoint.handle({ event: "PostToolUseFailure", toolName: "Bash", agentId: "" }),
    ).toEqual({})
    expect(await record()).toEqual({
      state: "active",
      count: 0,
      reported: false,
      ...backgroundReading(false, true),
    })
  } finally {
    await close()
  }
})

test("the architect is told at the threshold, asked again when the listener kept nothing, and never twice", async () => {
  const { endpoint, record, inbox, published, close } = await harness({
    record: recorded("active", 1),
    claim: implementer,
    env: { LEGION_STALL_ARCHITECT_AFTER: "2" },
    publish: async (_input, attempt) => {
      if (attempt > 1) return {}
      // The listener's "nothing was kept for that role". The notice is the shared one
      // (`createPhaseReminder`, packages/pi-shared/src/phase-reminder.ts), which sends no `keep`
      // field, so a listener keeps it for an architect role no live session holds and answers
      // 202. It answers this 404 when its keep failed, and a listener of an earlier release
      // answers it for a holder that is not live. Either way the architect was not told, and the
      // next delivered reminder publishes again under the same key.
      throw new EnvoyApiError({
        method: "POST",
        url: "http://listener.test/v1/messages/publish",
        status: 404,
        responseBody: JSON.stringify({ error: "no holder", reason: "unclaimed" }),
      })
    },
  })
  try {
    expect(await endpoint.handle({ event: "Stop", lastAssistantMessage: "Still here." })).toEqual(
      {},
    )
    await waitFor(async () => published.length === 1, "the architect to be told")
    const refused = (await record()) as { reported: boolean; reportKey: string }
    expect(refused.reported).toBe(false)
    expect(refused.reportKey).toMatch(/^[0-9a-f-]{36}$/)
    expect(published[0]?.topic).toContain("architect")
    expect(published[0]?.message).toContain(
      `has let 2 reminders go unanswered: its turns keep ending with ${WORK} still owed`,
    )
    expect(JSON.parse(String(published[0]?.payload)).work).toBe(WORK)

    expect(await endpoint.handle({ event: "Stop", lastAssistantMessage: "Still here." })).toEqual(
      {},
    )
    await waitFor(async () => published.length === 2, "the architect to be told again")
    expect(published[1]?.idempotencyKey).toBe(refused.reportKey)
    expect(await record()).toEqual({
      state: "active",
      count: 3,
      reported: true,
      reportKey: refused.reportKey,
      lastMessage: "Still here.",
    })

    expect(await endpoint.handle({ event: "Stop", lastAssistantMessage: "Still here." })).toEqual(
      {},
    )
    await waitFor(async () => inbox.length === 3, "the third reminder of the run")
    expect(published.length).toBe(2)
  } finally {
    await close()
  }
})

// The notice goes to the architect the daemon names as the claim's owner in its owed answer: a
// child's own architect while that claim holds its role, the tree's once the daemon names it in
// its stead, and the tree's, named from the claim, when the answer names none.
test("the architect notice of a child goes to the architect the daemon names as its owner, else to the tree's", async () => {
  const child: ClaimCapability = {
    ...implementer,
    issue: "LEGION-209",
    claimToken: "legion-legion-legion-209-implementer",
  }
  const work = "the implementing phase of LEGION-209"
  for (const [named, topic] of [
    ["legion-legion-legion-209-architect", "notifications.role.legion-legion-legion-209-architect"],
    ["legion-legion-legion-208-architect", "notifications.role.legion-legion-legion-208-architect"],
    [undefined, "notifications.role.legion-legion-legion-208-architect"],
  ] as const) {
    const { endpoint, published, close } = await harness({
      record: recorded("active", 1),
      claim: child,
      env: { LEGION_STALL_ARCHITECT_AFTER: "2" },
      owed: () =>
        Response.json({ owes: true, work, ...(named === undefined ? {} : { architect: named }) }),
    })
    try {
      expect(await endpoint.handle({ event: "Stop", lastAssistantMessage: "Still here." })).toEqual(
        {},
      )
      await waitFor(async () => published.length === 1, "the architect to be told")
      expect(published[0]?.topic, String(named)).toBe(topic)
      expect(published[0]?.message).toContain("The implementer of LEGION-209")
    } finally {
      await close()
    }
  }
})

test("a timer whose turn has started again writes nothing", async () => {
  const { endpoint, record, inbox, close } = await harness({
    record: recorded("active", 1),
    claim: implementer,
  })
  try {
    expect(await endpoint.handle({ event: "Stop", lastAssistantMessage: "Still here." })).toEqual(
      {},
    )
    expect(
      await endpoint.handle({ event: "UserPromptSubmit", prompt: "Carry on with INFRA-220." }),
    ).toEqual({})
    // Three times the 20 ms the armed reminder was waiting for.
    await Bun.sleep(60)
    expect(inbox).toEqual([])
    expect(await record()).toEqual({
      state: "active",
      count: 0,
      reported: false,
      lastMessage: "Still here.",
    })
  } finally {
    await close()
  }
})

test("a resumed session the daemon says owes work is reminded once its claim has booted", async () => {
  const { record, inbox, boot, close } = await harness({
    record: recorded("active", 0),
    claim: implementer,
  })
  try {
    // Nothing is armed before the claim has booted: the reminder needs the claim it gates on.
    await Bun.sleep(40)
    expect(inbox).toEqual([])
    boot()
    await waitFor(async () => inbox.length > 0, "the resume reminder")
    expect(inbox).toEqual([REMINDER])
    expect(await record()).toEqual({ state: "active", count: 1, reported: false })
  } finally {
    await close()
  }
})

test("a resumed session whose task arrives first is not reminded on top of it", async () => {
  const { endpoint, inbox, boot, close } = await harness({
    record: recorded("active", 0),
    claim: implementer,
  })
  try {
    // The daemon re-sending an interrupted task arrives as a prompt, and drops the resume
    // reminder through the same generation guard.
    expect(
      await endpoint.handle({ event: "UserPromptSubmit", prompt: "Carry on with INFRA-220." }),
    ).toEqual({})
    boot()
    await Bun.sleep(60)
    expect(inbox).toEqual([])
  } finally {
    await close()
  }
})

test("a worker whose workspace was recreated is told once, as a turn of its own", async () => {
  const { endpoint, record, inbox, boot, close } = await harness({
    record: recorded("active", 0),
    claim: implementer,
    env: { LEGION_WORKSPACE_RECREATED: "true" },
    owed: owesNothing,
  })
  try {
    boot()
    await waitFor(async () => inbox.length > 0, "the recreated-workspace notice")
    expect(inbox[0]).toContain("from what was pushed to legion/LEGION-208")
    // Recorded in the record the rhythm and count live in, so a server Claude Code restarts
    // inside the same process does not repeat it.
    expect(await record()).toEqual({
      state: "active",
      count: 0,
      reported: false,
      recreatedNoticeSent: true,
    })
    // The turn it starts is an inbound message like any other: it says nothing of what is owed.
    await endpoint.handle({ event: "UserPromptSubmit", prompt: inbox[0] ?? "" })
    expect(await record()).toEqual({
      state: "active",
      count: 0,
      reported: false,
      recreatedNoticeSent: true,
    })
    await Bun.sleep(40)
    expect(inbox.length).toBe(1)
  } finally {
    await close()
  }
})

test("a record that already says the recreated-workspace notice was sent earns no second one", async () => {
  const { inbox, boot, close } = await harness({
    record: recorded("active", 0, { recreatedNoticeSent: true }),
    claim: implementer,
    env: { LEGION_WORKSPACE_RECREATED: "true" },
    owed: owesNothing,
  })
  try {
    boot()
    await Bun.sleep(40)
    expect(inbox).toEqual([])
  } finally {
    await close()
  }
})

test("a workspace recreated again, after a launch that recreated nothing, is told again", async () => {
  // Three launches of one session, each a server reading the record the one before it left: the
  // first recreated the workspace, the second did not, and the third recreated it again. The
  // launcher decides `LEGION_WORKSPACE_RECREATED` afresh for every launch, so the third is a new
  // recreation the worker has not been told of.
  const launch = async (record: string, recreated: "true" | "false") => {
    const {
      inbox,
      boot,
      record: written,
      close,
    } = await harness({
      record,
      claim: implementer,
      env: { LEGION_WORKSPACE_RECREATED: recreated, LEGION_STALL_RESUME_MS: "600000" },
    })
    try {
      boot()
      if (recreated === "true") {
        await waitFor(async () => inbox.length > 0, "the recreated-workspace notice")
      } else {
        // Nothing is to happen, so there is no condition to wait for: the file's own small
        // multiple of the 20 ms interval, as its other nothing-happens cases use.
        await Bun.sleep(40)
      }
      return { told: inbox.length, record: JSON.stringify(await written()) }
    } finally {
      await close()
    }
  }
  const first = await launch(recorded("active", 0), "true")
  expect(first.told).toBe(1)
  const second = await launch(first.record, "false")
  expect(second.told).toBe(0)
  const third = await launch(second.record, "true")
  expect(third.told).toBe(1)
  // Three launches, each of which may wait out `waitFor`'s own 5 s deadline.
}, 20_000)

test("the architect notice a resumed worker's reminder earns names what the worker last said before its relaunch", async () => {
  const before = await harness({
    record: recorded("active", 0),
    claim: implementer,
    env: { LEGION_STALL_ARCHITECT_AFTER: "3" },
  })
  let carried: string
  try {
    expect(
      await before.endpoint.handle({ event: "Stop", lastAssistantMessage: "Pushed the change." }),
    ).toEqual({ decision: "block", reason: REMINDER })
    expect(
      await before.endpoint.handle({
        event: "Stop",
        lastAssistantMessage: "Still pushing the change.",
      }),
    ).toEqual({})
    await waitFor(async () => before.inbox.length === 1, "the timer's reminder")
    carried = JSON.stringify(await before.record())
  } finally {
    await before.close()
  }

  const after = await harness({
    record: carried,
    claim: implementer,
    env: { LEGION_STALL_ARCHITECT_AFTER: "3" },
  })
  try {
    after.boot()
    await waitFor(async () => after.published.length === 1, "the architect notice")
    const notice = after.published[0]
    expect(notice?.message).toContain("Still pushing the change.")
    expect(JSON.parse(String(notice?.payload)).lastMessage).toBe("Still pushing the change.")
  } finally {
    await after.close()
  }
})

test("a launcher that recreated nothing sends no notice and records no key", async () => {
  const { record, inbox, boot, close } = await harness({
    record: recorded("active", 0),
    claim: implementer,
    owed: owesNothing,
  })
  try {
    boot()
    await Bun.sleep(40)
    expect(inbox).toEqual([])
    expect(await record()).toEqual({ state: "active", count: 0, reported: false })
  } finally {
    await close()
  }
})

// A restarted server reminds no role the daemon says owes nothing (dispatch://INFRA-2746): a
// server made afresh — with no record, or with one an earlier release wrote, its phase
// closed or open — holds nothing a restart could reset. While the daemon answers that the claim
// owes nothing it reports nothing, from its resume timer or from a `Stop`; once it answers that
// the work is owed, the same fresh server reminds.
test("a reminder made afresh reports nothing while the daemon answers that the claim owes nothing", async () => {
  for (const record of [undefined, recorded("closed", 0), recorded("open", 3)]) {
    const label = record ?? "no record"
    const { endpoint, inbox, asked, boot, answersOwed, close } = await harness({
      ...(record === undefined ? {} : { record }),
      claim: implementer,
      owed: owesNothing,
    })
    try {
      boot()
      await waitFor(async () => asked.length === 1, `the resume timer to ask the daemon (${label})`)
      expect(
        await endpoint.handle({ event: "Stop", lastAssistantMessage: "Idle." }),
        label,
      ).toEqual({})
      await Bun.sleep(60)
      expect(inbox, label).toEqual([])

      answersOwed(owesWork)
      expect(
        await endpoint.handle({ event: "UserPromptSubmit", prompt: "Implement it." }),
        label,
      ).toEqual({})
      expect(
        await endpoint.handle({ event: "Stop", lastAssistantMessage: "Started." }),
        label,
      ).toEqual({ decision: "block", reason: REMINDER })
    } finally {
      await close()
    }
  }
})

for (const deployed of ["quiet", "text-call"]) {
  test(`a record an earlier build wrote as ${deployed} reads as the rhythm's start, with no reminders yet`, async () => {
    const { endpoint, record, close } = await harness({
      record: JSON.stringify({ state: deployed }),
      claim: implementer,
    })
    try {
      expect(await endpoint.handle({ event: "Stop", lastAssistantMessage: "" })).toEqual({
        decision: "block",
        reason: REMINDER,
      })
      expect(await record()).toEqual({ state: "active", count: 1, reported: false })
    } finally {
      await close()
    }
  })
}

test("a session holding no claim, as the bridge's seeding /rename turn does, is never reminded", async () => {
  const { endpoint, record, close } = await harness({ record: recorded("active", 0) })
  try {
    expect(await endpoint.handle({ event: "Stop", lastAssistantMessage: "Renamed." })).toEqual({})
    expect(await record()).toEqual({ state: "active", count: 0, reported: false })
  } finally {
    await close()
  }
})

test("an architect's session runs no phase reminder", async () => {
  const { endpoint, record, asked, close } = await harness({
    record: recorded("active", 0),
    claim: { ...implementer, role: "architect" },
  })
  try {
    expect(
      await endpoint.handle({ event: "Stop", lastAssistantMessage: "Started the tester." }),
    ).toEqual({})
    expect(await record()).toEqual({ state: "active", count: 0, reported: false })
    expect(asked).toEqual([])
  } finally {
    await close()
  }
})

test("a call naming no event, or one this endpoint does not know, is refused and moves nothing", async () => {
  const { endpoint, record, close } = await harness({
    record: recorded("active", 2),
    claim: implementer,
  })
  try {
    for (const call of [{}, { event: "SessionEnd" }, "Stop", undefined]) {
      expect(await endpoint.handle(call)).toEqual({ error: PHASE_HOOK_REFUSAL })
    }
    expect(await record()).toEqual({ state: "active", count: 2, reported: false })
  } finally {
    await close()
  }
})

test("a session outside a Legion pane has no inbox, and says so rather than losing the reminder", async () => {
  const { endpoint, lines, close } = await harness({
    record: recorded("active", 1),
    claim: implementer,
    inbox: false,
  })
  try {
    expect(await endpoint.handle({ event: "Stop", lastAssistantMessage: "Still here." })).toEqual(
      {},
    )
    await waitFor(
      async () => lines.some((line) => line.includes("has no way to reach this worker")),
      "the log line naming the missing inbox",
    )
  } finally {
    await close()
  }
})

// No turn starts on a line the bridge did not queue, so no `Stop` would arm the next reminder: the
// failed one is not counted, and the reminder is written again from the timer.
test("an inbox write the bridge refused is not counted, and the reminder comes again", async () => {
  const { endpoint, record, inbox, lines, close } = await harness({
    record: recorded("active", 1),
    claim: implementer,
    inboxAnswer: async (attempt) => {
      if (attempt === 1) throw new Error("the bridge did not queue the line")
    },
  })
  try {
    expect(await endpoint.handle({ event: "Stop", lastAssistantMessage: "Still here." })).toEqual(
      {},
    )
    await waitFor(async () => inbox.length === 2, "the refused reminder to be written again")
    expect(inbox).toEqual([REMINDER, REMINDER])
    expect(lines.some((line) => line.includes("a phase reminder did not reach this worker"))).toBe(
      true,
    )
    expect(await record()).toEqual({
      state: "active",
      count: 2,
      reported: false,
      lastMessage: "Still here.",
    })
  } finally {
    await close()
  }
})

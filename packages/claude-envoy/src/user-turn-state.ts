// What this session did with the direct messages Dispatch sent it, in one file per session id
// under `CLAUDE_PLUGIN_DATA` (INFRA-1026), beside the `replay-*.json` files and the `roles/`
// records.
//
// The Oh My Pi plugin keeps both of these in its host's transcript
// (`@legion/pi-shared/dispatch-user-turn`, `HANDLED_ATTEMPT_ENTRY`); Claude Code gives this server
// no transcript to write, so they live here:
//
//   - the attempts this session has already handled, as a card or as a turn. The accept route may
//     be asked for an attempt once, so the record goes in before Dispatch is asked, and a frame
//     naming a recorded attempt normally becomes a card with no accept call - a replay, or one
//     forged inside the accept's minute. The record has to outlive the process, because a restart
//     must not accept an attempt the process before it already spent.
//   - receipts for Dispatch-confirmed slash commands, without their text. A returned command
//     must not become a card or run again, even if the process stopped before handing it off.
//   - the Dispatch message each delivered row of the conversation is, which is what tags the row
//     on the live view's frames so a person's own message shows once rather than twice
//     (`packages/dispatch/web/src/features/agent-view/conversation.ts`). A row is recorded only
//     once it exists, which is the point of the write order the router keeps.
//
// These records are bounded, by the rule the package writes once (`rememberBounded` and
// `rememberBoundedEntry` in `./bounded-set`): a session that runs for weeks must not grow a file
// without end, and entries thousands of messages old no longer help.
import { join } from "node:path"
import { writeAtomically } from "@legion/envoy-client/dispatch-session-directory"
import { z } from "zod"
import { rememberBounded, rememberBoundedEntry } from "./bounded-set"
import { pruneStateDirectory, writeAtomicStateFile, writtenLongAgo } from "./session-state"
import { readStateFile } from "./state-file"

const TURNS_DIRECTORY = "turns"

/** The most handled attempts one session's file keeps, oldest dropped first. A person sends far
 *  fewer than this to one session, and an attempt this old can no longer be accepted: Dispatch
 *  accepts only an attempt a person asked for within the last minute. */
const HANDLED_ATTEMPTS_MAX = 1_000

/** The most delivered rows one session's file keeps. It only has to outlive the live view's own
 *  ring, which holds far fewer messages than this. */
const DELIVERED_ROWS_MAX = 1_000

const DeliveredRowSchema = z.object({ row: z.string(), message_id: z.string() })
const CommandReceiptSchema = z.enum(["queued", "started", "answered"])
type CommandReceipt = z.infer<typeof CommandReceiptSchema>

/**
 * A session's file. The lists are oldest first, and a reader of a file written by another
 * release takes what it knows: an unknown key is left alone, and a missing one is empty.
 */
export const UserTurnStateSchema = z.object({
  handled: z.array(z.string()).default([]),
  commands: z.array(z.tuple([z.string(), CommandReceiptSchema])).default([]),
  rows: z.array(DeliveredRowSchema).default([]),
})

export type UserTurnStateFile = z.infer<typeof UserTurnStateSchema>

/** The `.json` suffix is what keeps a session id of `.` or `..` a file of the directory itself,
 *  since `encodeURIComponent` leaves a dot alone. */
export function userTurnStateFile(stateDirectory: string, sessionId: string): string {
  return join(stateDirectory, TURNS_DIRECTORY, `${encodeURIComponent(sessionId)}.json`)
}

/**
 * What a session's file holds; nothing when there is no file, which is a session that has taken
 * no direct message yet. A file that cannot be read, or holds something else, rejects, and the
 * caller then builds no router for the session id (`restoreTurns`): every message arrives as a
 * card, since a record it could not read may hold an attempt already spent.
 */
export async function readUserTurnState(file: string): Promise<UserTurnStateFile> {
  return await readStateFile(
    file,
    UserTurnStateSchema,
    { handled: [], commands: [], rows: [] },
    "holds no record of this session's turns",
  )
}

export interface UserTurnState {
  handled(key: string): boolean
  /**
   * Records the attempt `key` as handled, and resolves once the file holding it is in place. The
   * router awaits this before it asks Dispatch to accept: an attempt whose record did not reach
   * the disk must not be spent.
   */
  handle(key: string): Promise<void>
  /** The Dispatch-confirmed command this attempt names, if any. */
  command(key: string): CommandReceipt | undefined
  /** Records a confirmed command before the channel releases the next accept. */
  queueCommand(key: string): Promise<void>
  /** Waits for `guardStart`, then checks the relay, records the start and hands off without yielding. */
  startCommand(
    key: string,
    checkRecipient: () => void,
    handoff: () => void,
    guardStart: (start: () => void) => Promise<void>,
  ): Promise<void>
  /** Resolves true for a started or answered command, or once Dispatch confirms the refusal of
   *  a queued one and the file records that fact. A replay can retry the same first reply. */
  settleCommand(key: string, reply: () => Promise<boolean>): Promise<boolean>
  /** The Dispatch message a delivered row is, or undefined for a row of the session's own. */
  messageOf(row: string): string | undefined
  delivered(row: string, messageId: string): Promise<void>
  idle(): Promise<void>
}

export function userTurnState(file: string, restored: UserTurnStateFile): UserTurnState {
  const handled = new Set(restored.handled)
  const commands = new Map(restored.commands.slice(-HANDLED_ATTEMPTS_MAX))
  const refusing = new Map<string, Promise<boolean>>()
  const rows = new Map(restored.rows.map(({ row, message_id }) => [row, message_id]))
  let lastWrite: Promise<void> = Promise.resolve()
  let settled = lastWrite

  const snapshot = (): string => {
    const state: UserTurnStateFile = {
      handled: [...handled].slice(-HANDLED_ATTEMPTS_MAX),
      commands: [...commands],
      rows: [...rows].slice(-DELIVERED_ROWS_MAX).map(([row, message_id]) => ({ row, message_id })),
    }
    return `${JSON.stringify(state)}\n`
  }

  const afterWrites = (persist: () => void | Promise<void>): Promise<void> => {
    const run = settled.then(persist)
    lastWrite = run
    settled = run.catch(() => undefined)
    return run
  }
  const write = (): Promise<void> => afterWrites(() => writeAtomicStateFile(file, snapshot()))

  return {
    handled: (key) => handled.has(key),
    handle(key) {
      rememberBounded(handled, key, HANDLED_ATTEMPTS_MAX)
      return write()
    },
    command: (key) => commands.get(key),
    queueCommand(key) {
      rememberBoundedEntry(commands, key, "queued", HANDLED_ATTEMPTS_MAX)
      return write()
    },
    startCommand(key, checkRecipient, handoff, guardStart) {
      return afterWrites(() =>
        guardStart(() => {
          checkRecipient()
          rememberBoundedEntry(commands, key, "started", HANDLED_ATTEMPTS_MAX)
          try {
            // Do not yield between recording the start and handing the command to the host.
            writeAtomically(file, snapshot())
          } catch (error) {
            commands.set(key, "queued")
            throw error
          }
          handoff()
        }),
      )
    },
    settleCommand(key, reply) {
      const pending = refusing.get(key)
      if (pending !== undefined) return pending
      const refusal = (async () => {
        const status = commands.get(key)
        if (status === "started" || status === "answered") return true
        rememberBoundedEntry(commands, key, "queued", HANDLED_ATTEMPTS_MAX)
        // The previous queue write may have failed after recording the receipt in memory.
        await write()
        if (!(await reply())) return false
        rememberBoundedEntry(commands, key, "answered", HANDLED_ATTEMPTS_MAX)
        try {
          await write()
        } catch (error) {
          if (commands.has(key)) commands.set(key, "queued")
          throw error
        }
        return true
      })().finally(() => refusing.delete(key))
      refusing.set(key, refusal)
      return refusal
    },
    messageOf: (row) => rows.get(row),
    delivered(row, messageId) {
      // The router records the same pair twice by design - the append event the session reported
      // and the call that delivered it, whichever wins - and the second call has nothing to add.
      // Both callers see the actual write result, including a failure to persist the row.
      if (rows.get(row) === messageId) return lastWrite
      rememberBoundedEntry(rows, row, messageId, DELIVERED_ROWS_MAX)
      return write()
    },
    idle: () => settled,
  }
}

/** Drop `turns/` records nothing has touched in `STATE_FILE_MAX_AGE_MS`, as the titles are
 *  dropped: a session's id dies with it, so nothing else ever removes one. */
export async function pruneStaleSessionTurns(stateDirectory: string): Promise<void> {
  await pruneStateDirectory(join(stateDirectory, TURNS_DIRECTORY), writtenLongAgo)
}

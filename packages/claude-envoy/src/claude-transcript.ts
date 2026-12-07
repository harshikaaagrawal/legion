import { createHash } from "node:crypto"
import { constants, type Stats } from "node:fs"
import { type FileHandle, lstat, open, readdir, stat, unlink } from "node:fs/promises"
import { join } from "node:path"
import { AGENT_STREAM_LIMITS } from "@legion/contracts"
import { messageFor } from "@legion/envoy-client/errors"
import type { AgentStreamHistoryRead } from "@legion/pi-shared/agent-stream"
import type { ModContentBlock, ModEvent } from "../hooks/mod-protocol"
import {
  CLAUDE_PROVIDER,
  CLAUDE_THINKING_HIDDEN,
  type ClaudeAgentStream,
  type ClaudeRowIdentity,
  type ClaudeStreamMessage,
  partOf,
} from "./agent-stream-claude"
import { claudeEchoedCommandLine, claudeMidTurnMessage, isCommandBookkeeping } from "./claude-rows"
import { findClaudeTranscript, isNativeClaudeSessionId, readClaudeProject } from "./claude-session"

/** The transcript-read warning before the error detail. */
export const TRANSCRIPT_READ_FAILED =
  "the live view could not read this Claude session's transcript"

interface TranscriptOptions {
  readonly configDir: string
  readonly sessionId: string
  readonly appendMessages: ClaudeAgentStream["appendMessages"]
  readonly canShowNativeAppend: ClaudeAgentStream["canShowNativeAppend"]
  readonly tagFor?: (uuid: string) => string | undefined
  readonly warn: (text: string) => void
}

type TranscriptRead = AgentStreamHistoryRead<NativeMessage, ClaudeStreamMessage>

export interface ClaudeTranscript {
  read(): Promise<TranscriptRead | undefined>
  noteRow(identity: ClaudeRowIdentity): void
}

type JsonObject = Record<string, unknown>

function isObject(value: unknown): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value)
}

function isBlock(value: unknown): value is ModContentBlock {
  return isObject(value) && typeof value["type"] === "string"
}

function contentOf(value: unknown): ModContentBlock[] {
  if (typeof value === "string") return [{ text: value, type: "text" }]
  return Array.isArray(value) ? value.filter(isBlock) : []
}

interface RowRange {
  readonly start: number
  readonly bytes: number
}

const READ_FLAGS = constants.O_RDONLY | constants.O_NONBLOCK
const ANNOTATION_WRITE_FLAGS =
  constants.O_WRONLY |
  constants.O_APPEND |
  constants.O_CREAT |
  constants.O_NOFOLLOW |
  constants.O_NONBLOCK
const ANCHOR_BYTES = 4 * 1024
const ANNOTATION_SUFFIX = ".envoy-stream.jsonl"

interface ByteAnchor {
  readonly start: number
  readonly data: Buffer
}

interface FileVersion {
  readonly stamp: Stats
  readonly anchors: readonly ByteAnchor[]
}

interface JsonlIndex<Row> extends FileVersion {
  readonly complete: number
  readonly rows: Map<string, Row>
  readonly leaf: string | undefined
}

async function bytesAt(file: FileHandle, { start, bytes }: RowRange): Promise<Buffer> {
  const buffer = Buffer.allocUnsafe(bytes)
  let used = 0
  while (used < bytes) {
    const { bytesRead } = await file.read(buffer, used, bytes - used, start + used)
    if (bytesRead === 0) throw new Error("the transcript ended during a read")
    used += bytesRead
  }
  return buffer
}

/** Appends are the steady path. Sample the head, middle and old end to detect common
 * rewrites without re-reading the prefix. These samples cannot prove the whole prefix matched. */
async function captureAnchors(file: FileHandle, size: number): Promise<ByteAnchor[]> {
  const bytes = Math.min(size, ANCHOR_BYTES * 3)
  if (bytes === 0) return []
  if (size === bytes) return [{ data: await bytesAt(file, { bytes, start: 0 }), start: 0 }]
  const end = size - ANCHOR_BYTES
  const anchors: ByteAnchor[] = []
  for (const start of [0, Math.floor(end / 2), end]) {
    anchors.push({ data: await bytesAt(file, { bytes: ANCHOR_BYTES, start }), start })
  }
  return anchors
}

async function matchesAnchors(file: FileHandle, anchors: readonly ByteAnchor[]): Promise<boolean> {
  for (const { start, data } of anchors) {
    if (!data.equals(await bytesAt(file, { bytes: data.length, start }))) return false
  }
  return true
}

function rowDigest(body: Buffer): string {
  return createHash("sha256").update(body).digest("base64")
}

function sameFile(left: Stats, right: Stats): boolean {
  return left.dev === right.dev && left.ino === right.ino
}

function sameSizeAndTimes(left: Stats, right: Stats): boolean {
  return (
    left.size === right.size && left.mtimeMs === right.mtimeMs && left.ctimeMs === right.ctimeMs
  )
}

/** A snapshot stays readable during an append, but not after replacement or truncation. */
async function stillCurrent(
  path: string,
  { stamp, anchors }: FileVersion,
  file?: FileHandle,
  previous?: FileVersion,
): Promise<boolean> {
  const current = await stat(path)
  if (!sameFile(current, stamp)) return false
  if (sameSizeAndTimes(current, stamp)) return true
  if (current.size <= stamp.size) return false
  const handle = file ?? (await open(path, READ_FLAGS))
  try {
    if (file === undefined && !sameFile(await handle.stat(), stamp)) return false
    if (!(await matchesAnchors(handle, anchors))) return false
    if (previous !== undefined && !(await matchesAnchors(handle, previous.anchors))) return false
    const after = await stat(path)
    // The anchors are within the captured cutoff, so growth during the check is fine.
    if (!sameFile(after, current)) return false
    return after.size > current.size || sameSizeAndTimes(after, current)
  } finally {
    if (file === undefined) await handle.close()
  }
}

function parseRow(line: string): JsonObject | undefined {
  try {
    const row: unknown = JSON.parse(line)
    if (isObject(row)) return row
  } catch {
    // A malformed complete line cannot identify a turn.
  }
  return undefined
}

async function refreshIndex<Row>(
  path: string,
  cached: JsonlIndex<Row> | undefined,
  describe: (data: JsonObject, range: RowRange, body: Buffer) => readonly [string, Row] | undefined,
): Promise<JsonlIndex<Row>> {
  // The mod writes regular files. Do not wait for a writer if a path now names a pipe.
  const file = await open(path, READ_FLAGS)
  try {
    const stamp = await file.stat()
    if (!stamp.isFile()) throw new Error("the transcript is not a regular file")
    let previous: JsonlIndex<Row> | undefined
    if (cached !== undefined && sameFile(stamp, cached.stamp)) {
      if (sameSizeAndTimes(stamp, cached.stamp)) {
        if (await stillCurrent(path, cached, file)) return cached
        throw new Error("the transcript changed during indexing")
      }
      if (stamp.size > cached.stamp.size && (await matchesAnchors(file, cached.anchors))) {
        previous = cached
      }
    }
    const anchors = await captureAnchors(file, stamp.size)
    const updates = new Map<string, Row>()
    let leaf = previous?.leaf
    let complete = previous?.complete ?? 0
    let offset = previous?.stamp.size ?? 0
    if (offset < stamp.size) {
      const buffer = Buffer.allocUnsafe(Math.min(256 * 1024, stamp.size - offset))
      while (offset < stamp.size) {
        const { bytesRead } = await file.read(
          buffer,
          0,
          Math.min(buffer.length, stamp.size - offset),
          offset,
        )
        if (bytesRead === 0) break
        const chunk = buffer.subarray(0, bytesRead)
        let from = 0
        for (let end = chunk.indexOf(10); end !== -1; end = chunk.indexOf(10, from)) {
          const range = { bytes: offset + end - complete, start: complete }
          complete = offset + end + 1
          // A split line is fetched once when its newline arrives. No raw tail is retained or
          // scanned again as another chunk (or a later append) extends it.
          const body = range.start < offset ? await bytesAt(file, range) : chunk.subarray(from, end)
          from = end + 1
          const data = parseRow(body.toString("utf8"))
          if (data === undefined) continue
          const row = describe(data, range, body)
          if (row === undefined) continue
          updates.set(row[0], row[1])
          leaf = row[0]
        }
        offset += bytesRead
      }
    }
    const version = { anchors, stamp }
    if (offset !== stamp.size || !(await stillCurrent(path, version, file, previous))) {
      throw new Error("the transcript changed during indexing")
    }
    // Readers take their own message metadata before an await; no reader keeps this map.
    const rows = previous?.rows
    if (rows === undefined) return { ...version, complete, leaf, rows: updates }
    for (const [uuid, row] of updates) rows.set(uuid, row)
    return { ...version, complete, leaf, rows }
  } finally {
    await file.close()
  }
}

type AppendEvent = Extract<ModEvent, { kind: "append" }>
type AppendType = "user" | "attachment" | "system"

interface IndexedAssistant {
  readonly id: string
  readonly model: string | undefined
  readonly index: number | undefined
  readonly summarized: boolean
  readonly shows: boolean
  readonly calls?: readonly (readonly [id: string, name: string | undefined])[]
}

interface IndexedAppend {
  readonly type: AppendType
  readonly door: AppendEvent["door"]
  readonly isMeta: boolean
  readonly requiresVisibility: boolean
  readonly results?: readonly { readonly index: number; readonly toolCallId: string }[]
  readonly sourceToolAssistantUuid?: string
}

interface NativeRow extends RowRange {
  readonly uuid: string
  readonly digest: string
  readonly at: number
  readonly parent: string | undefined
  readonly assistant?: IndexedAssistant
  readonly append?: IndexedAppend
}

interface ResponseGroup {
  readonly id: string
  readonly model: string | undefined
  readonly rows: { readonly row: NativeRow; readonly index: number; readonly summarized: boolean }[]
  shows: boolean
  identity?: ClaudeRowIdentity
}

type NativeMessage = { readonly timestamp: number } & (
  | { readonly role: "assistant"; readonly streamId: string; readonly group: ResponseGroup }
  | {
      readonly role: "user"
      readonly streamId: string
      readonly tag: string
      readonly row: NativeRow
    }
  | {
      readonly role: "toolResult"
      readonly row: NativeRow
      readonly toolCallId: string
      readonly toolName: string | undefined
      readonly index: number
    }
)

function nativeAppend(
  data: JsonObject,
  type: AppendType,
  uuid: string,
): { readonly event: AppendEvent; readonly requiresVisibility: boolean } | undefined {
  if (data["isCompactSummary"] === true) return undefined
  const isMeta = data["isMeta"] === true
  let content: ModContentBlock[]
  let door: AppendEvent["door"]
  let requiresVisibility = false
  if (type === "user") {
    const message = data["message"]
    if (!isObject(message) || message["role"] !== "user") return undefined
    content = contentOf(message["content"])
    const results = content.filter((block) => block.type === "tool_result")
    if (results.length > 0) {
      content = results
      door = "tool-result"
    } else {
      const command = claudeEchoedCommandLine(content)
      if (command === undefined && isCommandBookkeeping(content)) return undefined
      const standaloneText = content.length === 1 ? content[0]?.["text"] : undefined
      const source = data["promptSource"]
      requiresVisibility =
        source === "plugin" ||
        (source === undefined &&
          typeof standaloneText === "string" &&
          standaloneText.trimStart().startsWith("<system-reminder>") &&
          claudeMidTurnMessage(standaloneText) === undefined)
      door = command === undefined ? "prompt" : "command"
    }
  } else if (type === "system" && data["subtype"] === "local_command") {
    content = contentOf(data["content"])
    if (claudeEchoedCommandLine(content) === undefined) return undefined
    door = "command"
  } else if (type === "attachment") {
    const attachment = data["attachment"]
    if (!isObject(attachment) || attachment["type"] !== "queued_command") return undefined
    // The native rendered entry wraps a queued user message in Claude Code's reminder.
    const rendered = data["rendered"]
    const first: unknown = Array.isArray(rendered) ? rendered[0] : undefined
    content = isObject(first) ? contentOf(first["content"]) : []
    const text = content[0]?.["text"]
    if (typeof text !== "string" || claudeMidTurnMessage(text) === undefined) return undefined
    door = "delivery"
  } else {
    return undefined
  }
  return {
    event: {
      door,
      kind: "append",
      message: { ...(isMeta && { isMeta }), content, role: "user", type },
      origin: { kind: "unclassified" },
      uuid,
    },
    requiresVisibility,
  }
}

function describeAssistant(data: JsonObject): IndexedAssistant | undefined {
  if (data["isMeta"] === true) return undefined
  const message = data["message"]
  if (!isObject(message) || message["role"] !== "assistant") return undefined
  const { id, model } = message
  if (typeof id !== "string" || id === "" || model === "<synthetic>") return undefined
  let shows = false
  let calls: [string, string | undefined][] | undefined
  for (const block of contentOf(message["content"])) {
    if (block.type === "tool_use" && typeof block["id"] === "string") {
      shows = true
      const name = block["name"]
      calls ??= []
      calls.push([block["id"], typeof name === "string" ? name : undefined])
    } else if (
      block.type === "thinking" ||
      block.type === "redacted_thinking" ||
      (block.type === "text" && typeof block["text"] === "string" && block["text"] !== "")
    ) {
      shows = true
    }
  }
  return {
    ...(calls === undefined ? {} : { calls }),
    id,
    index: typeof data["apiBlockIndex"] === "number" ? data["apiBlockIndex"] : undefined,
    model: typeof model === "string" ? model : undefined,
    shows,
    summarized: data["thinkingDisplay"] === "summarized",
  }
}

function describeNativeRow(
  data: JsonObject,
  range: RowRange,
  body: Buffer,
  options: TranscriptOptions,
): readonly [string, NativeRow] | undefined {
  const { isSidechain, parentUuid, logicalParentUuid, timestamp, type, uuid } = data
  if (
    data["sessionId"] !== options.sessionId ||
    isSidechain === true ||
    data["agentId"] !== undefined
  ) {
    return undefined
  }
  if (type !== "assistant" && type !== "user" && type !== "attachment" && type !== "system") {
    return undefined
  }
  if (typeof uuid !== "string" || typeof timestamp !== "string") return undefined
  if (
    parentUuid !== null &&
    typeof parentUuid !== "string" &&
    typeof logicalParentUuid !== "string"
  ) {
    return undefined
  }
  const at = Date.parse(timestamp)
  if (!Number.isFinite(at)) return undefined
  // A compaction starts a new physical chain but still links to its older conversation.
  const parent =
    typeof parentUuid === "string"
      ? parentUuid
      : typeof logicalParentUuid === "string"
        ? logicalParentUuid
        : undefined
  const row = { ...range, at, digest: rowDigest(body), parent, uuid }
  if (type === "assistant") {
    const assistant = describeAssistant(data)
    return [uuid, assistant === undefined ? row : { ...row, assistant }]
  }
  const input = nativeAppend(data, type, uuid)
  if (input === undefined) return [uuid, row]
  const { event, requiresVisibility } = input
  const append: IndexedAppend = {
    door: event.door,
    isMeta: event.message.isMeta === true,
    requiresVisibility,
    type,
  }
  if (event.door !== "tool-result") {
    for (const message of options.appendMessages(event, at, "metadata")) {
      if (message.role === "user") return [uuid, { ...row, append }]
    }
    return [uuid, row]
  }
  const results = event.message.content.flatMap((block, index) => {
    for (const message of options.appendMessages(
      { ...event, message: { ...event.message, content: [block] } },
      at,
      "metadata",
    )) {
      if (message.toolCallId !== undefined) return [{ index, toolCallId: message.toolCallId }]
    }
    return []
  })
  if (results.length === 0) return [uuid, row]
  const source = data["sourceToolAssistantUUID"]
  const sourceToolAssistantUuid =
    typeof source === "string" && source === parentUuid ? source : undefined
  return [
    uuid,
    {
      ...row,
      append: {
        ...append,
        results,
        ...(sourceToolAssistantUuid !== undefined && { sourceToolAssistantUuid }),
      },
    },
  ]
}

function activeRows(native: JsonlIndex<NativeRow>): NativeRow[] {
  const chain: NativeRow[] = []
  const visited = new Set<string>()
  const seenResults = new Set<string>()
  let leaf = native.leaf
  while (leaf !== undefined && !visited.has(leaf)) {
    const row = native.rows.get(leaf)
    if (row === undefined) break
    visited.add(leaf)
    chain.push(row)
    for (const result of row.append?.results ?? []) seenResults.add(result.toolCallId)
    leaf = row.parent
  }
  // Only results the active chain continued from can close a parallel batch.
  const lastBatchResult = new Map<string, number>()
  for (const row of chain) {
    const source = row.append?.sourceToolAssistantUuid
    if (source === undefined || !visited.has(source)) continue
    const call = native.rows.get(source)?.assistant
    if (call === undefined) continue
    lastBatchResult.set(call.id, Math.max(lastBatchResult.get(call.id) ?? 0, row.start))
  }
  if (lastBatchResult.size === 0) return chain.reverse()

  // A result can branch off its own call. Add it only before the active batch's last result.
  const chainLength = chain.length
  for (const row of native.rows.values()) {
    const { append } = row
    const source = append?.sourceToolAssistantUuid
    if (append?.results === undefined || source === undefined || !visited.has(source)) continue
    if (visited.has(row.uuid)) continue
    const call = native.rows.get(source)
    if (call === undefined || call.start >= row.start) continue
    const response = call.assistant
    if (response?.calls === undefined || row.start >= (lastBatchResult.get(response.id) ?? 0)) {
      continue
    }
    const { calls } = response
    const results = append.results.filter(({ toolCallId }) => {
      if (seenResults.has(toolCallId) || !calls.some(([id]) => id === toolCallId)) return false
      seenResults.add(toolCallId)
      return true
    })
    if (results.length === 0) continue
    chain.push(
      results.length === append.results.length ? row : { ...row, append: { ...append, results } },
    )
  }
  if (chain.length === chainLength) return chain.reverse()
  return chain.sort((left, right) => left.start - right.start)
}

function transcriptMessages(
  native: JsonlIndex<NativeRow>,
  identityOf: (uuid: string) => ClaudeRowIdentity | undefined,
  options: TranscriptOptions,
): NativeMessage[] {
  const chain = activeRows(native)
  const groups = new Map<string, ResponseGroup>()
  const responses = new Map<string, ResponseGroup>()
  const tools = new Map<string, string>()
  for (const row of chain) {
    const assistant = row.assistant
    if (assistant === undefined) continue
    const { calls, id, index, model, shows, summarized } = assistant
    let group = groups.get(id)
    if (group === undefined) {
      group = { id, model, rows: [], shows }
      groups.set(id, group)
      responses.set(row.uuid, group)
    }
    group.shows ||= shows
    const identity = identityOf(row.uuid)
    if (group.identity === undefined && identity?.stepId !== undefined) group.identity = identity
    for (const [call, name] of calls ?? []) {
      if (name !== undefined) tools.set(call, name)
    }
    group.rows.push({ index: index ?? group.rows.length, row, summarized })
  }

  const messages: NativeMessage[] = []
  const usedSteps = new Set<string>()
  let lastAt = 0
  for (const row of chain) {
    const group = responses.get(row.uuid)
    const append = row.append
    if (group === undefined && append === undefined) continue
    const stepId = group?.identity?.stepId
    const kept = stepId !== undefined && !usedSteps.has(stepId) ? group?.identity : undefined
    const identity = group === undefined ? identityOf(row.uuid) : kept
    // Keep native append order for records stamped in the same millisecond.
    const timestamp = identity?.at ?? Math.max(row.at, lastAt + 0.001)
    if (group !== undefined) {
      if (!group.shows) continue
      if (kept?.stepId !== undefined) usedSteps.add(kept.stepId)
      messages.push({
        group,
        role: "assistant",
        streamId: kept?.stepId ?? `native:${group.id}`,
        timestamp,
      })
    } else if (append !== undefined) {
      const visible =
        identity?.visible ?? (options.tagFor?.(row.uuid) === undefined ? undefined : true)
      if (
        (append.requiresVisibility && visible !== true) ||
        !options.canShowNativeAppend(row.uuid, append.door, append.isMeta, visible)
      ) {
        continue
      }
      if (append.results === undefined) {
        messages.push({ role: "user", row, streamId: row.uuid, tag: row.uuid, timestamp })
      } else {
        for (const { index, toolCallId } of append.results) {
          messages.push({
            index,
            role: "toolResult",
            row,
            timestamp,
            toolCallId,
            toolName: tools.get(toolCallId),
          })
        }
      }
    }
    lastAt = Math.max(lastAt, timestamp)
  }
  return messages
}

class IndexedRowChanged extends Error {}

async function readRow(file: FileHandle, row: NativeRow): Promise<JsonObject> {
  const body = await bytesAt(file, row)
  // An edit outside the sampled ranges must not send a changed body under old metadata.
  if (rowDigest(body) !== row.digest) throw new IndexedRowChanged()
  const data = parseRow(body.toString("utf8"))
  if (data === undefined) throw new Error("an indexed row could not be read")
  return data
}

/** The API response, not a JSONL row, is the assistant's message. */
async function assistantParts(
  file: FileHandle,
  group: ResponseGroup,
): Promise<ClaudeStreamMessage["content"]> {
  const content: Exclude<ClaudeStreamMessage["content"], string>[number][] = []
  let hiddenThinkingShown = false
  for (const { row, summarized } of group.rows.toSorted(
    (left, right) => left.index - right.index,
  )) {
    const data = await readRow(file, row)
    const message = data["message"]
    if (!isObject(message) || data["uuid"] !== row.uuid || message["id"] !== group.id) {
      throw new Error("an indexed response could not be read")
    }
    for (const block of contentOf(message["content"])) {
      if (block.type === "text" && typeof block["text"] === "string") {
        if (block["text"] !== "") content.push({ text: block["text"], type: "text" })
      } else if (block.type === "thinking" || block.type === "redacted_thinking") {
        const thinking = summarized && block["thinking"]
        if (typeof thinking === "string" && thinking !== "") {
          content.push({ thinking, type: "thinking" })
        } else if (!hiddenThinkingShown) {
          hiddenThinkingShown = true
          content.push({ thinking: CLAUDE_THINKING_HIDDEN, type: "thinking" })
        }
      } else if (block.type === "tool_use" && typeof block["id"] === "string") {
        content.push(partOf(block))
      }
    }
  }
  return content
}

/** Materialize only the selected records. A row with several tool results is read just once. */
function indexedBodies(file: FileHandle, options: TranscriptOptions) {
  let lastAppend: { readonly row: NativeRow; readonly event: AppendEvent } | undefined
  return async (message: NativeMessage): Promise<ClaudeStreamMessage> => {
    if (message.role === "assistant") {
      const { group, role, streamId, timestamp } = message
      return {
        content: await assistantParts(file, group),
        ...(group.model === undefined ? {} : { model: group.model }),
        provider: CLAUDE_PROVIDER,
        role,
        streamId,
        timestamp,
      }
    }
    const { row, timestamp } = message
    const { append } = row
    if (append === undefined) throw new Error("an indexed append has no body")
    if (lastAppend?.row !== row) {
      const data = await readRow(file, row)
      const input = nativeAppend(data, append.type, row.uuid)
      if (data["uuid"] !== row.uuid || input === undefined) {
        throw new Error("an indexed append could not be read")
      }
      lastAppend = { event: input.event, row }
    }
    let { event } = lastAppend
    if (message.role === "toolResult") {
      const block = event.message.content[message.index]
      if (block === undefined || block["tool_use_id"] !== message.toolCallId) {
        throw new Error("an indexed tool result could not be read")
      }
      const tool = message.toolName
      event = {
        ...event,
        message: { ...event.message, content: [block] },
        origin: { kind: "tool", ...(tool === undefined ? {} : { tool }) },
      }
    }
    for (const body of options.appendMessages(event, timestamp)) {
      return body
    }
    throw new Error("an indexed append no longer produces a message")
  }
}

function describeIdentity(data: JsonObject): readonly [string, ClaudeRowIdentity] | undefined {
  const { at, stepId, uuid, visible } = data
  if (typeof uuid !== "string" || typeof at !== "number" || !Number.isFinite(at)) return undefined
  return [
    uuid,
    {
      at,
      ...(typeof stepId === "string" && { stepId }),
      uuid,
      ...(typeof visible === "boolean" && { visible }),
    },
  ]
}

/** Best effort, and only for our regular annotation files whose native owner is absent. */
export async function pruneClaudeTranscriptAnnotations(configDir: string): Promise<void> {
  const projects = join(configDir, "projects")
  const entries = await readdir(projects, { withFileTypes: true })
  const candidates = new Map<string, { index: string; before: Stats }>()
  // Capture each candidate before scanning so a write during the scan keeps the index.
  for (const entry of entries) {
    if (!entry.isFile() || !entry.name.startsWith(".") || !entry.name.endsWith(ANNOTATION_SUFFIX)) {
      continue
    }
    const sessionId = entry.name.slice(1, -ANNOTATION_SUFFIX.length)
    if (!isNativeClaudeSessionId(sessionId)) continue
    const index = join(projects, entry.name)
    const before = await lstat(index).catch(() => undefined)
    if (before?.isFile()) candidates.set(`${sessionId}.jsonl`, { index, before })
  }
  if (candidates.size === 0) return

  for (const entry of entries) {
    try {
      const listing = readClaudeProject<string[]>(projects, entry, readdir)
      if (listing === undefined) continue
      const names = await listing
      if (names === undefined) continue
      // Even a non-regular entry with the exact native filename makes absence uncertain.
      for (const name of names) candidates.delete(name)
    } catch {
      // A partial scan cannot prove that any remaining candidate has no native owner.
      return
    }
    if (candidates.size === 0) return
  }

  for (const { index, before } of candidates.values()) {
    try {
      const after = await lstat(index)
      if (sameFile(before, after) && sameSizeAndTimes(before, after)) await unlink(index)
    } catch {
      // An index may have disappeared during cleanup. Continue with the others.
    }
  }
}

export function createClaudeTranscript(options: TranscriptOptions): ClaudeTranscript {
  const { configDir, sessionId } = options
  const projects = join(configDir, "projects")
  // No text, provider request IDs, or model inputs are written here. One annotation per native
  // row reconciles the ID sent before Claude Code had assigned the response a transcript UUID.
  const index = join(projects, `.${sessionId}${ANNOTATION_SUFFIX}`)
  void pruneClaudeTranscriptAnnotations(configDir).catch(() => {})
  let pending = new Map<string, ClaudeRowIdentity>()
  let writing: ReadonlyMap<string, ClaudeRowIdentity> | undefined
  let reading: Promise<TranscriptRead | undefined> | undefined
  let seenTranscript = false
  let path: string | undefined
  let native: JsonlIndex<NativeRow> | undefined
  let identities: JsonlIndex<ClaudeRowIdentity> | undefined

  async function locateTranscript(): Promise<string | undefined> {
    if (path !== undefined) return path
    const found = await findClaudeTranscript(configDir, sessionId, true)
    path ??= found
    return path
  }

  const flush = async (): Promise<void> => {
    const batch = pending
    pending = new Map()
    writing = batch
    let waitingForOwner = false
    try {
      const source = await locateTranscript()
      const owner =
        source === undefined
          ? undefined
          : await stat(source).catch((error: NodeJS.ErrnoException) => {
              if (error.code !== "ENOENT") throw error
              if (path === source) path = undefined
              return undefined
            })
      if (owner === undefined) {
        waitingForOwner = true
      } else {
        if (!owner.isFile()) throw new Error("the native transcript is not a regular file")
        const lines = [...batch.values()].map((entry) => JSON.stringify(entry)).join("\n")
        const file = await open(index, ANNOTATION_WRITE_FLAGS, 0o600)
        try {
          await file.writeFile(`${lines}\n`)
        } finally {
          await file.close()
        }
      }
    } catch {
      options.warn("the live view could not write this Claude session's row identities")
    } finally {
      writing = undefined
    }
    const moreArrived = pending.size > 0
    if (waitingForOwner) {
      // The mod reports session.append before the host writes it. Keep the latest replay's
      // identities until another row or a reader sees the native transcript; do not spin.
      for (const [uuid, identity] of pending) batch.set(uuid, identity)
      while (batch.size > AGENT_STREAM_LIMITS.historyMessages) {
        const oldest = batch.keys().next()
        if (oldest.done) break
        batch.delete(oldest.value)
      }
      pending = batch
    }
    if (moreArrived) void flush()
  }

  const warnRead = (error: unknown): undefined => {
    options.warn(`${TRANSCRIPT_READ_FAILED} — ${messageFor(error)}`)
    return undefined
  }

  async function read(): Promise<TranscriptRead | undefined> {
    const source = await locateTranscript()
    if (source === undefined) {
      if (seenTranscript) throw new Error("the native transcript is missing")
      return {
        messages: [],
        withMessageBodies: (use) =>
          use(async () => {
            throw new Error("an empty transcript has no indexed body")
          }),
      }
    }
    seenTranscript = true
    if (writing === undefined && pending.size > 0) void flush()
    const snapshot = await refreshIndex(source, native, (data, range, body) =>
      describeNativeRow(data, range, body, options),
    ).catch((error: NodeJS.ErrnoException) => {
      if (error.code === "ENOENT") path = undefined
      native = undefined
      throw error
    })
    native = snapshot
    const inFlight = writing
    try {
      identities = await refreshIndex(index, identities, describeIdentity)
    } catch (error) {
      // Old transcripts may have no annotations. A failure reading a known file is not that.
      const failure = error as NodeJS.ErrnoException
      if (failure.code !== "ENOENT" || identities !== undefined) throw error
    }
    const annotations = identities
    const rejectSnapshot = (): undefined => {
      // A later read may already have rebuilt its offsets on a different file version.
      if (native?.rows === snapshot.rows) native = undefined
      return undefined
    }
    return {
      dispatchMessageIdOf: (message) =>
        message.tag === undefined ? undefined : options.tagFor?.(message.tag),
      messages: transcriptMessages(
        snapshot,
        (uuid) =>
          pending.get(uuid) ??
          writing?.get(uuid) ??
          inFlight?.get(uuid) ??
          annotations?.rows.get(uuid),
        options,
      ),
      async withMessageBodies(use) {
        try {
          const file = await open(source, READ_FLAGS)
          try {
            if (
              !sameFile(await file.stat(), snapshot.stamp) ||
              !(await stillCurrent(source, snapshot, file))
            ) {
              return rejectSnapshot()
            }
            const result = await use(indexedBodies(file, options))
            if (annotations !== undefined && !(await stillCurrent(index, annotations))) {
              return undefined
            }
            return (await stillCurrent(source, snapshot, file)) ? result : rejectSnapshot()
          } finally {
            await file.close()
          }
        } catch (error) {
          if (error instanceof IndexedRowChanged) return rejectSnapshot()
          return warnRead(error)
        }
      },
    }
  }

  return {
    noteRow(identity) {
      if (!isNativeClaudeSessionId(sessionId)) return
      pending.set(identity.uuid, identity)
      // A concurrent transcript read must also see rows whose identity is still on its way to disk.
      if (writing === undefined) void flush()
    },
    read() {
      if (reading !== undefined) return reading
      reading = read()
        .catch(warnRead)
        .finally(() => {
          reading = undefined
        })
      return reading
    },
  }
}

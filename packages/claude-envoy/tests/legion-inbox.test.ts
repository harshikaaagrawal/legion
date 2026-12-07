import { afterEach, expect, jest, test } from "bun:test"
import { once } from "node:events"
import { createServer, type Server, type Socket } from "node:net"
import { join } from "node:path"
import { temporaryDirectories } from "@legion/test-fixtures/temporary-directories"
import { createInboxNotifier, stopTurn, watchTurns } from "../src/legion-inbox"
import { waitFor } from "./channel-session-harness"

const scratch = temporaryDirectories("claude-inbox")
const servers: Server[] = []
const sockets = new Set<Socket>()
afterEach(() => {
  for (const socket of sockets) socket.destroy()
  sockets.clear()
  for (const server of servers.splice(0)) server.close()
})

interface InboxLine {
  readonly id: string
  readonly content?: string
  readonly message?: string
  readonly kind?: "stop" | "turns"
  readonly turn?: string
}

/** A stand-in for the bridge's inbox (`claudebridge/inbox.go`): it records each line and answers
 * it with `answer`. */
async function inbox(answer: (line: InboxLine, socket: Socket) => object | undefined) {
  const dir = scratch()
  const socketPath = join(dir, "inbox.sock")
  const lines: InboxLine[] = []
  const server = createServer((socket) => {
    sockets.add(socket)
    let buffered = ""
    socket.setEncoding("utf8")
    socket.on("data", (chunk: string) => {
      buffered += chunk
      for (let end = buffered.indexOf("\n"); end >= 0; end = buffered.indexOf("\n")) {
        const delivery = JSON.parse(buffered.slice(0, end)) as InboxLine
        buffered = buffered.slice(end + 1)
        lines.push(delivery)
        const response = answer(delivery, socket)
        if (response !== undefined) send(socket, response)
      }
    })
  })
  servers.push(server)
  server.listen(socketPath)
  await once(server, "listening")
  return { socketPath, lines }
}

function send(socket: Socket, line: object): void {
  socket.write(`${JSON.stringify(line)}\n`)
}

function notification(content: string, eventID?: string) {
  return { content, ...(eventID === undefined ? {} : { eventId: eventID }) }
}

test("writes each delivery as one line keyed by its event id and resolves on the bridge's ok", async () => {
  const { socketPath, lines } = await inbox(({ id }) => ({ id, ok: true }))
  const notifier = createInboxNotifier(socketPath)
  await notifier.notification(notification("envoy:\n  id: evt-1", "evt-1"))
  await notifier.notification(notification("envoy:\n  id: evt-2", "evt-2"))
  expect(lines).toEqual([
    { id: "evt-1", content: "envoy:\n  id: evt-1" },
    { id: "evt-2", content: "envoy:\n  id: evt-2" },
  ])
})

test("a delivery without an event id still gets an id of its own", async () => {
  const { socketPath, lines } = await inbox(({ id }) => ({ id, ok: true }))
  await createInboxNotifier(socketPath).notification(notification("plain"))
  expect(lines).toHaveLength(1)
  expect(lines[0]?.id).not.toBe("")
})

test("rejects a delivery the bridge refuses, naming its error", async () => {
  const { socketPath } = await inbox(({ id }) => ({ id, error: "the bridge is stopping" }))
  await expect(
    createInboxNotifier(socketPath).notification(notification("x", "evt-3")),
  ).rejects.toThrow("the Legion inbox refused delivery evt-3: the bridge is stopping")
})

test("rejects when no bridge listens at the socket", async () => {
  const dir = scratch()
  await expect(
    createInboxNotifier(join(dir, "absent.sock")).notification(notification("x", "evt-4")),
  ).rejects.toThrow("the Legion inbox")
})

test("a person's message names its Dispatch message on its line", async () => {
  const { socketPath, lines } = await inbox(({ id }) => ({ id, ok: true }))
  await createInboxNotifier(socketPath).notification({
    content: "person's own words",
    eventId: "evt-person",
    messageId: "dispatch-person",
  })
  expect(lines).toEqual([
    { id: "evt-person", content: "person's own words", message: "dispatch-person" },
  ])
})

test("a stop goes on a connection of its own and resolves with the bridge's outcome", async () => {
  const delivery = Promise.withResolvers<Socket>()
  const stopped = Promise.withResolvers<Socket>()
  const { socketPath, lines } = await inbox((line, socket) => {
    if (line.kind === "stop") {
      stopped.resolve(socket)
      return { id: line.id, ok: true, outcome: "stopped", withdrawn: ["dispatch-person"] }
    }
    delivery.resolve(socket)
    return undefined
  })
  const pending = createInboxNotifier(socketPath).notification(notification("waiting", "evt-held"))
  const deliverySocket = await delivery.promise
  const result = stopTurn(socketPath, "bridge-turn")
  const stopSocket = await stopped.promise
  const closed = once(stopSocket, "close")
  expect(stopSocket).not.toBe(deliverySocket)
  expect(lines[1]).toMatchObject({ kind: "stop", turn: "bridge-turn" })
  expect(await result).toEqual({ outcome: "stopped", withdrawn: ["dispatch-person"] })
  await closed
  send(deliverySocket, { id: "evt-held", ok: true })
  expect(await pending).toBe("taken")
})

test("a delivery the bridge withdrew resolves as withdrawn with the bridge's reason, not as a refusal", async () => {
  const { socketPath } = await inbox(({ id }) => ({
    id,
    ok: false,
    code: "withdrawn",
    error: "withdrawn by a stop of turn bridge-turn",
  }))
  expect(await createInboxNotifier(socketPath).notification(notification("held"))).toEqual({
    outcome: "withdrawn",
    reason: "withdrawn by a stop of turn bridge-turn",
  })
})

test("the turns watch reports each turn the bridge names", async () => {
  const connected = Promise.withResolvers<Socket>()
  const { socketPath, lines } = await inbox((line, socket) => {
    connected.resolve(socket)
    return { id: line.id, running: false }
  })
  const updates: unknown[] = []
  const unwatch = watchTurns(socketPath, (update) => {
    updates.push(update)
  })
  try {
    const socket = await connected.promise
    const id = lines[0]?.id
    expect(lines).toEqual([{ id: expect.any(String), kind: "turns" }])
    send(socket, { id, running: true, turn: "first" })
    send(socket, { id, running: false })
    send(socket, { id, running: true, turn: "second" })
    await waitFor(async () => updates.length === 4, "the bridge turn states")
    expect(updates).toEqual([
      { running: false },
      { running: true, turn: "first" },
      { running: false },
      { running: true, turn: "second" },
    ])
    const closed = once(socket, "close")
    unwatch()
    await closed
  } finally {
    unwatch()
  }
})

test("an answer for another id still rejects", async () => {
  const { socketPath } = await inbox((line) => ({
    id: "someone-else",
    ...(line.kind === "stop"
      ? { ok: true, outcome: "stopped", withdrawn: [] }
      : { ok: false, code: "withdrawn" }),
  }))
  const notifier = createInboxNotifier(socketPath)
  await expect(notifier.notification(notification("held", "evt-me"))).rejects.toThrow("evt-me")
  await expect(stopTurn(socketPath, "bridge-turn")).rejects.toThrow("id")
})

test("a turns watch drops a wrong id, reconnects with a new id, and clears a lost turn", async () => {
  const { socketPath, lines } = await inbox((line, socket) => {
    switch (lines.length) {
      case 1:
        return { id: "wrong-id", running: true, turn: "wrong-turn" }
      case 2:
        socket.end(`${JSON.stringify({ id: line.id, running: true, turn: "lost" })}\n`)
        return undefined
      default:
        return { id: line.id, running: false }
    }
  })
  const updates: unknown[] = []
  const unwatch = watchTurns(socketPath, (update) => {
    updates.push(update)
  })
  try {
    await waitFor(async () => updates.length === 3, "the watch reconnect")
    expect(updates).toEqual([{ running: true, turn: "lost" }, undefined, { running: false }])
    expect(new Set(lines.map((line) => line.id)).size).toBe(3)
  } finally {
    unwatch()
  }
})

test("a silent watch is closed at its first-answer deadline and disposal cancels its retry", async () => {
  const connected = Promise.withResolvers<Socket>()
  const { socketPath, lines } = await inbox((_line, socket) => {
    connected.resolve(socket)
    return undefined
  })
  jest.useFakeTimers()
  const updates: unknown[] = []
  const unwatch = watchTurns(socketPath, (update) => updates.push(update))
  try {
    const socket = await connected.promise
    let closed = false
    const ended = once(socket, "close").then(() => {
      closed = true
    })
    jest.advanceTimersByTime(3_499)
    expect(closed).toBe(false)
    jest.advanceTimersByTime(1)
    await ended
    unwatch()
    jest.advanceTimersByTime(1_000)
    expect(lines).toHaveLength(1)
    expect(updates).toEqual([])
  } finally {
    unwatch()
    jest.useRealTimers()
  }
})

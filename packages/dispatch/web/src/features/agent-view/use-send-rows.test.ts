import { expect, test } from "bun:test";

import { sendRowId } from "../../lib/dispatch-turn-id";
import { dispatchMetadata, type KeyedMessage, messageKey } from "./dispatch-marks";
import { placeSendRows, type TranscriptMessage, type TranscriptSend } from "./use-send-rows";

function* permutations<T>(items: readonly T[]): Generator<T[]> {
  if (items.length === 0) yield [];
  for (const [index, item] of items.entries()) {
    for (const rest of permutations(items.filter((_, i) => i !== index))) {
      yield [item, ...rest];
    }
  }
}

const start = Date.parse("2026-09-27T21:17:00Z");

function streamed(
  id: string,
  ms: number,
  sequence: number,
  role: "assistant" | "user" = "user"
): TranscriptMessage {
  const at = start + ms;
  return { content: id, createdAt: new Date(at), id, role, stream: { at, id, sequence } };
}

test.each([
  ["echo in the reconnect replay", 588],
  ["echo before the reconnect replay", 2_400],
] as const)("a Send preserves every surviving row's side with %s", (echoArrival, orderCount) => {
  const events = [
    "stored read",
    "initial replay",
    "press",
    "POST",
    "echo",
    "answer",
    "MID",
    "reconnect replay",
  ] as const;
  type Event = (typeof events)[number];
  const echoInReplay = echoArrival === "echo in the reconnect replay";
  const steps: readonly Event[] = echoInReplay ? events.filter((step) => step !== "echo") : events;
  const beforePress = streamed("before press", 10, 1);
  const lateStored: TranscriptMessage = {
    content: "older stored row",
    createdAt: new Date(start + 15),
    id: "dispatch:stored-older",
    role: "user",
    storedAt: "2026-09-27T21:17:00.015Z",
  };
  const storedEcho = {
    ...streamed("streamed copy of the older stored row", 15, 2),
    metadata: dispatchMetadata({ turn: lateStored.id }),
  };
  const lateReplay = streamed("older row from replay", 20, 3);
  const pressed: KeyedMessage = { content: "Send", id: sendRowId("press"), role: "user" };
  const storedAt = "2026-09-27T21:17:00.030001Z";
  const reconnected = streamed("older row from reconnect", 25, 4);
  const middle = streamed("MID", 40, 5);
  const echo = { at: start + 50, id: "echo of the Send", sequence: 6 };
  const answer = streamed("answer to the Send", 50, 7, "assistant");

  let orders = 0;
  for (const order of permutations(steps)) {
    const pressStep = order.indexOf("press");
    const reconnectStep = order.indexOf("reconnect replay");
    const echoStep = echoInReplay ? reconnectStep : order.indexOf("echo");
    // The reconnect follows the first replay and supplies the older row with or after the echo.
    // MID was emitted after the press but before its echo; either can reach the view first.
    if (
      reconnectStep < order.indexOf("initial replay") ||
      reconnectStep < echoStep ||
      echoStep < pressStep ||
      order.indexOf("POST") < pressStep ||
      order.indexOf("answer") < pressStep ||
      order.indexOf("MID") < pressStep
    ) {
      continue;
    }
    // A read that finished before the press cannot already contain the Send.
    const readIncludesSend = order.indexOf("stored read") > pressStep;
    orders++;
    const arrived = new Set<Event>();
    const replayedIds = new Set<string>();
    let previous = placeSendRows(null, [beforePress], new Map(), replayedIds, false);
    let previousSides = new Map<string, boolean>();
    for (const [step, event] of order.entries()) {
      arrived.add(event);
      if (event === "initial replay" || event === "reconnect replay") {
        for (const row of [beforePress, lateReplay, storedEcho]) replayedIds.add(row.id);
        if (arrived.has("MID")) replayedIds.add(middle.id);
        if (arrived.has("answer")) replayedIds.add(answer.id);
        if (event === "reconnect replay") replayedIds.add(reconnected.id);
      }

      const read = arrived.has("stored read");
      const replay = arrived.has("initial replay");
      const knownTime = (read && readIncludesSend) || arrived.has("POST") ? storedAt : undefined;
      const stream = step >= echoStep ? echo : undefined;
      const candidates = [beforePress];
      if (read) candidates.push(replay ? storedEcho : lateStored);
      if (replay) candidates.push(lateReplay);
      if (arrived.has("reconnect replay")) candidates.push(reconnected);
      if (arrived.has("MID")) candidates.push(middle);
      if (arrived.has("answer")) candidates.push(answer);
      const local = new Map<string, TranscriptSend>();
      if (arrived.has("press")) {
        const message =
          knownTime === undefined ? pressed : { ...pressed, createdAt: new Date(knownTime) };
        local.set(pressed.id, { message, storedAt: knownTime, stream });
      }
      previous = placeSendRows(previous, candidates, local, replayedIds, read && replay);

      const context = `${order.join(" → ")}; after ${event}`;
      expect(
        previous.messages.filter(({ id }) => id === pressed.id),
        context
      ).toHaveLength(local.size);
      const keys = previous.messages.map(messageKey);
      expect(keys, context).toHaveLength(candidates.length + local.size);
      const sendIndex = keys.indexOf(pressed.id);
      const sides = new Map(keys.map((key, index) => [key, index < sendIndex]));
      sides.delete(pressed.id);
      expect(sides.size, context).toBe(candidates.length);
      for (const candidate of candidates) {
        expect(sides.has(messageKey(candidate)), context).toBe(true);
      }
      if (local.size === 0) continue;
      for (const [key, above] of previousSides) {
        if (sides.has(key)) expect(sides.get(key), `${context}: ${key}`).toBe(above);
      }
      expect(sides.get(beforePress.id), context).toBe(true);
      if (read) expect(sides.get(lateStored.id), context).toBe(true);
      if (replay) expect(sides.get(lateReplay.id), context).toBe(true);
      if (arrived.has("reconnect replay")) expect(sides.get(reconnected.id), context).toBe(true);
      if (arrived.has("answer")) expect(sides.get(answer.id), context).toBe(false);
      if (event === "MID") expect(sides.get(middle.id), context).toBe(stream !== undefined);
      previousSides = sides;
    }
  }
  expect(orders).toBe(orderCount);
});

test("an empty ready press uses its echo before falling back to the empty anchor", () => {
  const message: KeyedMessage = { content: "Send", id: sendRowId("press"), role: "user" };
  const older = streamed("older row from reconnect", 25, 1);
  const echo = { at: start + 50, id: "echo of the Send", sequence: 2 };
  const replayedIds = new Set([older.id]);
  const local = new Map([[message.id, { message }]]);
  const ready = placeSendRows(null, [], new Map(), new Set(), true);
  const pressed = placeSendRows(ready, [], local, new Set(), true);

  const withoutEcho = placeSendRows(pressed, [older], local, replayedIds, true);
  expect(withoutEcho.messages.map(messageKey)).toEqual([message.id, older.id]);
  const withEcho = placeSendRows(
    pressed,
    [older],
    new Map([[message.id, { message, stream: echo }]]),
    replayedIds,
    true
  );
  expect(withEcho.messages.map(messageKey)).toEqual([older.id, message.id]);
});

test("turns of one host time keep the host's tie order, and a Send's echo takes its place in it", () => {
  // The turns of the branch case in e2e/agent-view-history.e2e.ts: their ties order them neither
  // by id nor by the sequence the view first saw each at.
  const at = start + 50;
  const tied = (id: string, sequence: number, tie: string): TranscriptMessage => ({
    content: id,
    createdAt: new Date(at),
    id,
    role: "assistant",
    stream: { at, historyTie: `${tie.repeat(42)}A`, id, sequence },
  });
  const turns = [
    tied("turn-20", 110, "B"),
    tied("turn-21", 111, "b"),
    tied("turn-22", 112, "a"),
    tied("turn-24", 114, "A"),
  ];
  const message: KeyedMessage = { content: "Send", id: sendRowId("press"), role: "user" };
  const echo = { at, historyTie: `${"M".repeat(42)}A`, id: "echo of the Send", sequence: 113 };
  const local = new Map([[message.id, { message, stream: echo }]]);
  for (const order of permutations(turns)) {
    const context = order.map(({ id }) => id).join(", ");
    const placed = placeSendRows(null, order, new Map(), new Set(), true);
    expect(placed.messages.map(messageKey), context).toEqual([
      "turn-24",
      "turn-20",
      "turn-22",
      "turn-21",
    ]);
    const sent = placeSendRows(null, order, local, new Set(), true);
    expect(sent.messages.map(messageKey), context).toEqual([
      "turn-24",
      "turn-20",
      message.id,
      "turn-22",
      "turn-21",
    ]);
  }
});

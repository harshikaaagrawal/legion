import { describe, expect, test } from "bun:test";

import {
  AGENT_STREAM_LIMITS,
  AGENT_STREAM_PROTOCOL,
  AGENT_STREAM_TRUNCATION_SUFFIX,
  AGENT_STREAM_WATCH_TTL_MS,
  type AgentStreamFrame,
  type AgentStreamReplayNeededFrame,
  agentStreamFramesSubject,
  PICTURE_PLACEHOLDER,
} from "@legion/contracts";
import { renderInbound } from "@legion/envoy-client/delivery";

import {
  type AgentStreamContextTiming,
  AgentStreamPublisher,
  type AgentStreamSettingsState,
} from "./agent-stream";
import { LOCAL_ENVOY_NOTICE } from "./envoy-notice";
import { messageTag } from "./injected-user-turns";

/** The caller's record of a reading in its `interval`th interval: read a millisecond before it
 *  went out, a second of the caller's clock to each interval. */
function timed(interval: number): AgentStreamContextTiming {
  return { interval, at: interval * 1_000, readAt: interval * 1_000 - 1 };
}

const SUBJECT = "agentstream.s1.frames";

type LiveFrame = AgentStreamFrame | AgentStreamReplayNeededFrame;

/** The sequence number a `harness()` publisher counts on from: its clock's milliseconds at
 *  construction, a thousand to each. */
const SEQ_START = 1_000 * 1_000;

function harness(startAt = 1_000) {
  const published: LiveFrame[] = [];
  let clock = startAt;
  const publisher = new AgentStreamPublisher({
    now: () => clock,
    publish: (_subject, payload) => {
      published.push(JSON.parse(payload) as LiveFrame);
    },
  });
  return {
    advance: (ms: number) => {
      clock += ms;
    },
    published,
    publisher,
  };
}

/** An assistant message as the host hands it over: `timestamp` is stable for its whole stream. */
function assistant(timestamp: number, content: unknown[]) {
  return { content, role: "assistant", timestamp };
}

describe("AgentStreamPublisher", () => {
  test("a streamed assistant reply is one message the viewer can key by id", () => {
    const startAt = 1_000;
    const interval = AGENT_STREAM_LIMITS.snapshotIntervalMs;
    const { advance, published, publisher } = harness(startAt);
    publisher.noteViewer();
    publisher.record(SUBJECT, assistant(50, []), true);
    advance(1);
    publisher.record(SUBJECT, assistant(50, [{ text: "H", type: "text" }]), true);
    advance(interval - 1);
    publisher.record(SUBJECT, assistant(50, [{ text: "Hel", type: "text" }]), true);
    advance(interval);
    publisher.record(SUBJECT, assistant(50, [{ text: "Hello", type: "text" }]), false);

    const ids = new Set(
      published.map((frame) => (frame.kind === "message" ? frame.message.id : "tool"))
    );
    expect(ids.size).toBe(1);
    expect(published.map((frame) => (frame.kind === "message" ? frame.message.at : null))).toEqual([
      50, 50, 50,
    ]);
    expect(published.map((frame) => (frame.kind === "message" ? frame.publishedAt : null))).toEqual(
      [startAt, startAt + interval, startAt + 2 * interval]
    );
    expect(published.map((frame) => frame.seq)).toEqual([
      SEQ_START + 1,
      SEQ_START + 3,
      SEQ_START + 4,
    ]);
    const last = published.at(-1);
    expect(last?.kind === "message" && last.message.streaming).toBe(false);
    expect(last?.kind === "message" && last.message.parts).toEqual([
      { text: "Hello", type: "text" },
    ]);

    advance(interval);
    const [replayed] = publisher.replay("s1").frames;
    expect(replayed).toMatchObject({ kind: "message", message: { at: 50 }, seq: last?.seq });
    expect(replayed).not.toHaveProperty("publishedAt");
  });

  // The Agents page's guard on what a streamed row may say of a person's message reads this one
  // spelling (`turnSaysBody`, `packages/dispatch/web/src/features/agent-view/conversation.ts`),
  // so the writer and the guard take it from `@legion/contracts`. Spelled in both files, a
  // change to the writer refused every honest picture row and the message showed twice, with no
  // error anywhere (INFRA-1026 review).
  test("a picture a person's message carried is the shared placeholder, never its bytes", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.record(
      SUBJECT,
      {
        content: [
          { text: "Look at this", type: "text" },
          { data: "the picture's bytes", mime: "image/png", type: "image" },
        ],
        role: "user",
        timestamp: 50,
      },
      false
    );

    const last = published.at(-1);
    expect(last?.kind === "message" && last.message.parts).toEqual([
      { text: "Look at this", type: "text" },
      { text: PICTURE_PLACEHOLDER, type: "text" },
    ]);
  });

  test("an unwatched session neither publishes nor answers a replay, and answers once armed", () => {
    const { published, publisher } = harness();
    publisher.record(SUBJECT, { content: "hi", role: "user", timestamp: 10 }, false);
    publisher.record(SUBJECT, assistant(20, [{ text: "there", type: "text" }]), false);
    expect(published).toEqual([]);
    // Handing the ring to a caller is publishing too: one bare replay request must not draw
    // the conversation out of a session nobody has opened.
    expect(publisher.replay("s1")).toEqual({ frames: [], session_id: "s1", v: 1 });

    // The ring kept filling while nobody watched, which is what lets the first viewer to open
    // this session see the turn it is already in.
    publisher.noteViewer();
    const replay = publisher.replay("s1");
    expect(
      replay.frames.map((frame) => (frame.kind === "message" ? frame.message.role : "tool"))
    ).toEqual(["user", "assistant"]);
    // Hosts without a history source keep the prior watch and replay behavior.
    expect(replay).not.toHaveProperty("unwatchedThrough");
    publisher.publishState(SUBJECT);
    expect(published).toEqual([]);
  });

  test("the watch window expires, and a fresh viewer re-arms it", () => {
    const { advance, published, publisher } = harness();
    publisher.attachHistory("s1", { read: () => undefined });
    publisher.restore([assistant(5, [{ text: "native restore", type: "text" }])]);
    publisher.record(agentStreamFramesSubject("other"), assistant(6, []), false);
    publisher.noteViewer();
    publisher.publishState(SUBJECT);
    expect(published).toEqual([{ kind: "replay-needed", seq: SEQ_START + 1, v: 1 }]);
    // A restore or a write to another session did not advance the attachment's notice.
    expect(publisher.replay("s1").unwatchedThrough).toBe(SEQ_START + 1);
    publisher.record(SUBJECT, assistant(10, [{ text: "one", type: "text" }]), false);
    advance(AGENT_STREAM_WATCH_TTL_MS);
    publisher.record(SUBJECT, assistant(20, [{ text: "two", type: "text" }]), false);
    publisher.record(SUBJECT, assistant(25, [{ text: "also unwatched", type: "text" }]), false);
    expect(published).toHaveLength(2);
    expect(publisher.replay("s1")).toEqual({ frames: [], session_id: "s1", v: 1 });

    publisher.noteViewer();
    expect(publisher.replay("s1").unwatchedThrough).toBe(SEQ_START + 6);
    // The same watch can accompany an explicit replay; its queued notice carries no turn bodies.
    publisher.publishState(SUBJECT);
    publisher.publishState(SUBJECT);
    expect(published.slice(2)).toEqual([{ kind: "replay-needed", seq: SEQ_START + 6, v: 1 }]);
    publisher.record(SUBJECT, assistant(30, [{ text: "three", type: "text" }]), false);
    expect(published.map(({ kind }) => kind)).toEqual([
      "replay-needed",
      "message",
      "replay-needed",
      "message",
    ]);
    expect(publisher.replay("s1").unwatchedThrough).toBe(published[2]?.seq);

    advance(AGENT_STREAM_WATCH_TTL_MS);
    publisher.noteViewer();
    publisher.publishState(SUBJECT);
    expect(published).toHaveLength(4);
  });

  test("token deltas coalesce, and the settled message is always published", () => {
    const { advance, published, publisher } = harness();
    publisher.noteViewer();
    publisher.record(SUBJECT, assistant(50, [{ text: "a", type: "text" }]), true);
    advance(1);
    publisher.record(SUBJECT, assistant(50, [{ text: "ab", type: "text" }]), true);
    advance(1);
    publisher.record(SUBJECT, assistant(50, [{ text: "abc", type: "text" }]), true);
    expect(published).toHaveLength(1);

    publisher.record(SUBJECT, assistant(50, [{ text: "abcd", type: "text" }]), false);
    expect(published).toHaveLength(2);
    const last = published.at(-1);
    expect(last?.kind === "message" && last.message.parts).toEqual([
      { text: "abcd", type: "text" },
    ]);
  });

  test("a tool call and its result travel as separate frames sharing a tool call id", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.record(
      SUBJECT,
      assistant(50, [
        { arguments: { command: "ls" }, id: "call-1", name: "bash", type: "toolCall" },
      ]),
      false
    );
    publisher.record(
      SUBJECT,
      {
        content: [{ text: "permission denied", type: "text" }],
        isError: true,
        role: "toolResult",
        timestamp: 60,
        toolCallId: "call-1",
        toolName: "bash",
      },
      false
    );

    const [call, result] = published;
    expect(call?.kind === "message" && call.message.parts).toEqual([
      {
        argsText: '{\n  "command": "ls"\n}',
        toolCallId: "call-1",
        toolName: "bash",
        type: "tool-call",
      },
    ]);
    expect(result?.kind === "tool-result" && result.result).toEqual({
      at: 60,
      isError: true,
      output: "permission denied",
      toolCallId: "call-1",
      toolName: "bash",
    });
    expect(result?.kind === "tool-result" && result.publishedAt).toBe(1_000);
  });

  test("a huge tool output is cut to the cap before it leaves the session", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.record(
      SUBJECT,
      {
        content: [{ text: "x".repeat(200_000), type: "text" }],
        role: "toolResult",
        timestamp: 60,
        toolCallId: "call-1",
        toolName: "read",
      },
      false
    );
    const frame = published[0];
    expect(frame?.kind === "tool-result" && frame.result.output).toBe(
      "x".repeat(AGENT_STREAM_LIMITS.toolChars) + AGENT_STREAM_TRUNCATION_SUFFIX
    );
  });

  test("replay keeps the newest frames inside its byte budget, oldest first", () => {
    const { publisher } = harness();
    const body = "y".repeat(AGENT_STREAM_LIMITS.partChars);
    for (let index = 0; index < 60; index += 1) {
      publisher.record(SUBJECT, assistant(index + 1, [{ text: body, type: "text" }]), false);
    }
    publisher.noteViewer();
    const replay = publisher.replay("s1");
    const bytes = JSON.stringify(replay.frames).length;
    expect(bytes).toBeLessThanOrEqual(AGENT_STREAM_LIMITS.historyBytes);
    expect(replay.frames.length).toBeGreaterThan(0);
    expect(replay.frames.length).toBeLessThan(60);
    const times = replay.frames.flatMap((frame) =>
      frame.kind === "message"
        ? [frame.message.at]
        : frame.kind === "tool-result"
          ? [frame.result.at]
          : []
    );
    expect(times).toEqual([...times].sort((left, right) => left - right));
    expect(times.at(-1)).toBe(60);
  });

  test("a message the host did not stamp carries no identity and is dropped", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    expect(publisher.record(SUBJECT, { content: "hi", role: "user" }, false)).toBe(false);
    expect(publisher.record(SUBJECT, "not a message", false)).toBe(false);
    expect(published).toEqual([]);
  });

  // The composer offers what the last commands frame lists: it must reach a viewer who opens the
  // session after the list was set, survive a full history, and change only when the list does.
  test("the session's commands are the last frame of a replay inside its UTF-8 budget", () => {
    const { publisher } = harness();
    const body = "🚀".repeat(AGENT_STREAM_LIMITS.partChars);
    for (let index = 0; index < 60; index += 1) {
      publisher.record(SUBJECT, assistant(index + 1, [{ text: body, type: "text" }]), false);
    }
    publisher.setCommands(
      SUBJECT,
      Array.from({ length: AGENT_STREAM_LIMITS.commands }, (_, index) => ({
        description: "界".repeat(AGENT_STREAM_LIMITS.commandDescriptionChars),
        name: `command-${index}`,
        source: "extension" as const,
      }))
    );
    publisher.noteViewer();

    const { frames } = publisher.replay("s1");
    const last = frames.at(-1);
    expect(last).toMatchObject({
      kind: "commands",
    });
    expect(new TextEncoder().encode(JSON.stringify(frames)).length).toBeLessThanOrEqual(
      AGENT_STREAM_LIMITS.historyBytes
    );
    expect(last?.kind === "commands" && last.commands).toHaveLength(AGENT_STREAM_LIMITS.commands);
  });

  // The caps count characters, but the replay's budget is UTF-8 bytes of JSON: a control character
  // is one character and a six-byte `\u0000` escape. A list at every cap made of escaped text must
  // still leave the whole replay inside the budget, ending in the host-order prefix that fits.
  test("the session's commands keep the replay inside its byte budget however their text escapes", () => {
    const { publisher } = harness();
    const body = "🚀".repeat(AGENT_STREAM_LIMITS.partChars);
    for (let index = 0; index < 60; index += 1) {
      publisher.record(SUBJECT, assistant(index + 1, [{ text: body, type: "text" }]), false);
    }
    const escaped = "\u0001".repeat(AGENT_STREAM_LIMITS.commandDescriptionChars);
    const commands = Array.from({ length: AGENT_STREAM_LIMITS.commands }, (_, index) => ({
      description: escaped,
      name: `c-${index}-${"\\".repeat(AGENT_STREAM_LIMITS.commandNameChars - 8)}`.slice(
        0,
        AGENT_STREAM_LIMITS.commandNameChars
      ),
      source: "extension" as const,
    }));
    publisher.setCommands(SUBJECT, commands);
    publisher.noteViewer();

    const { frames } = publisher.replay("s1");
    const last = frames.at(-1);
    expect(new TextEncoder().encode(JSON.stringify(frames)).length).toBeLessThanOrEqual(
      AGENT_STREAM_LIMITS.historyBytes
    );
    expect(last?.kind).toBe("commands");
    const listed = last?.kind === "commands" ? last.commands.map((command) => command.name) : [];
    expect(listed.length).toBeGreaterThan(0);
    expect(listed.length).toBeLessThan(commands.length);
    expect(listed).toEqual(commands.slice(0, listed.length).map((command) => command.name));
  });

  test("a command name holding a control character is not offered", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.setCommands(SUBJECT, [
      { name: "nul\u0000name", source: "extension" },
      { name: "bell\u0007", source: "extension" },
      { name: "del\u007f", source: "extension" },
      { name: "compact", source: "builtin" },
    ]);

    const frame = published.at(-1);
    expect(frame?.kind === "commands" && frame.commands).toEqual([
      { name: "compact", source: "builtin" },
    ]);
  });

  test("a changed command list is published at once, and an unchanged one is not", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.setCommands(SUBJECT, [{ name: "compact", source: "builtin" }]);
    publisher.setCommands(SUBJECT, [{ name: "compact", source: "builtin" }]);
    publisher.setCommands(SUBJECT, [
      { name: "compact", source: "builtin" },
      { name: "skill:dispatch", source: "skill" },
    ]);

    expect(
      published.map((frame) => (frame.kind === "commands" ? frame.commands.length : -1))
    ).toEqual([1, 2]);
  });

  // A person types a command as one token, so a name they could not type is not offered, and a
  // name two sources share is offered once, as the first source lists it.
  test("a command list keeps each typable name once", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.setCommands(SUBJECT, [
      { name: "compact", source: "builtin", terminalOnly: undefined },
      { name: "two words", source: "prompt" },
      { name: "", source: "extension" },
      { name: "compact", source: "extension" },
      { name: "new", source: "builtin", terminalOnly: true },
    ]);

    const frame = published.at(-1);
    expect(frame?.kind === "commands" && frame.commands).toEqual([
      { name: "compact", source: "builtin" },
      { name: "new", source: "builtin", terminalOnly: true },
    ]);
  });

  test("caps the command count and description, and drops a name it would change", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.setCommands(SUBJECT, [
      {
        description: "d".repeat(AGENT_STREAM_LIMITS.commandDescriptionChars + 100),
        name: "n".repeat(AGENT_STREAM_LIMITS.commandNameChars + 1),
        source: "extension" as const,
      },
      ...Array.from({ length: AGENT_STREAM_LIMITS.commands }, (_, index) => ({
        description: "d".repeat(AGENT_STREAM_LIMITS.commandDescriptionChars + 100),
        name: `command-${index}`,
        source: "extension" as const,
      })),
      { name: "after-the-cap", source: "extension" as const },
    ]);

    const frame = published.at(-1);
    expect(frame?.kind === "commands" && frame.commands).toHaveLength(AGENT_STREAM_LIMITS.commands);
    expect(
      frame?.kind === "commands" &&
        frame.commands.every(
          (command) => command.name.length <= AGENT_STREAM_LIMITS.commandNameChars
        )
    ).toBe(true);
    expect(
      frame?.kind === "commands" &&
        frame.commands.every(
          (command) =>
            command.description === undefined ||
            command.description.length <=
              AGENT_STREAM_LIMITS.commandDescriptionChars + AGENT_STREAM_TRUNCATION_SUFFIX.length
        )
    ).toBe(true);
    expect(
      frame?.kind === "commands" &&
        frame.commands.some(
          (command) => command.name === "n".repeat(AGENT_STREAM_LIMITS.commandNameChars)
        )
    ).toBe(false);
    expect(
      frame?.kind === "commands" &&
        frame.commands.some((command) => command.name === "after-the-cap")
    ).toBe(false);
  });
});

describe("the session's turn state", () => {
  const idle = { reason: "No turn is running.", running: false, stoppable: false } as const;
  const running = { running: true, stoppable: true, turnId: "turn-1" } as const;

  test("a turn state opens every replay's tail, before the settings, the context and the commands, which stay last", () => {
    const { publisher } = harness();
    publisher.record(SUBJECT, assistant(50, [{ text: "Working on it.", type: "text" }]), false);
    publisher.setTurn(SUBJECT, idle);
    publisher.setSettings(SUBJECT, { reported: false });
    publisher.setContext(SUBJECT, { contextWindow: 32_768, percent: 25, tokens: 8_192 });
    publisher.setCommands(SUBJECT, [{ name: "compact", source: "builtin" }]);
    publisher.setTurn(SUBJECT, running);
    publisher.noteViewer();

    const { frames } = publisher.replay("s1");
    expect(frames.map((frame) => frame.kind)).toEqual([
      "message",
      "turn",
      "settings",
      "context",
      "commands",
    ]);
    expect(frames[1]).toEqual({
      ...running,
      kind: "turn",
      seq: SEQ_START + 6,
      v: AGENT_STREAM_PROTOCOL,
    });
  });

  test("a turn state that differs is published at once to a watched session, kept unpublished otherwise, and sent to a viewer that arms the publisher", () => {
    const { published, publisher } = harness();
    publisher.setTurn(SUBJECT, running);
    publisher.setTurn(SUBJECT, idle);
    publisher.publishState(SUBJECT);
    expect(published).toEqual([]);
    expect(publisher.replay("s1").frames).toEqual([]);

    publisher.noteViewer();
    publisher.publishState(SUBJECT);
    expect(published).toEqual([
      { ...idle, kind: "turn", seq: SEQ_START + 2, v: AGENT_STREAM_PROTOCOL },
    ]);
    expect<readonly LiveFrame[]>(publisher.replay("s1").frames).toEqual(published);

    const changed = { ...idle, reason: "This session cannot stop turns." };
    publisher.setTurn(SUBJECT, changed);
    expect(published).toHaveLength(2);
    expect(published[1]).toEqual({
      ...changed,
      kind: "turn",
      seq: SEQ_START + 3,
      v: AGENT_STREAM_PROTOCOL,
    });
    expect<readonly LiveFrame[]>(publisher.replay("s1").frames).toEqual(published.slice(1));
  });

  test("a turn state equal to the slot publishes nothing", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.setTurn(SUBJECT, running);
    publisher.setTurn(SUBJECT, { turnId: running.turnId, stoppable: true, running: true });
    expect(published).toHaveLength(1);
    expect<readonly LiveFrame[]>(publisher.replay("s1").frames).toEqual(published);

    publisher.setTurn(SUBJECT, { ...running, turnId: "turn-2" });
    expect(published).toHaveLength(2);
    expect(published[1]).toMatchObject({ seq: SEQ_START + 2, turnId: "turn-2" });
  });

  test("the commands keep the prefix that fits the budget after the turn frame", () => {
    const state = { ...idle, reason: "界".repeat(AGENT_STREAM_LIMITS.stopReasonChars) };
    const settings: AgentStreamSettingsState = {
      models: ["custom/model"],
      reported: true,
      thinking: null,
    };
    const commands = [
      { name: "compact", source: "builtin" },
      { name: "resume", source: "builtin" },
    ] as const;
    const encoder = new TextEncoder();

    const sizing = harness().publisher;
    sizing.noteViewer();
    sizing.setSettings(SUBJECT, settings);
    sizing.setCommands(SUBJECT, commands);
    sizing.setTurn(SUBJECT, state);
    const fullTailBytes = encoder.encode(JSON.stringify(sizing.replay("s1").frames)).length;
    // Pad the settings so the full tail would exceed the budget by exactly one byte.
    const padding = AGENT_STREAM_LIMITS.historyBytes - fullTailBytes + 1;

    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.setSettings(SUBJECT, { ...settings, models: [`custom/model${"x".repeat(padding)}`] });
    publisher.setCommands(SUBJECT, commands);
    publisher.record(SUBJECT, assistant(50, [{ text: "Working on it.", type: "text" }]), false);
    const beforeTurn = publisher.replay("s1").frames;
    expect(beforeTurn.map((frame) => frame.kind)).toEqual(["message", "settings", "commands"]);
    expect(beforeTurn.at(-1)).toMatchObject({ commands });

    publisher.setTurn(SUBJECT, state);
    const { frames } = publisher.replay("s1");
    expect(frames.map((frame) => frame.kind)).toEqual(["turn", "settings", "commands"]);
    const last = frames.at(-1);
    expect(last?.kind === "commands" && last.commands).toEqual(commands.slice(0, 1));
    expect(published.slice(-2)).toEqual([frames[0], frames[2]]);
    expect(encoder.encode(JSON.stringify(frames)).length).toBeLessThanOrEqual(
      AGENT_STREAM_LIMITS.historyBytes
    );

    publisher.setTurn(SUBJECT, running);
    const restored = publisher.replay("s1").frames;
    const restoredTurn = restored.find((frame) => frame.kind === "turn");
    const restoredCommands = restored.at(-1);
    if (restoredTurn === undefined || restoredCommands?.kind !== "commands") {
      throw new Error("The replay lost the turn or command frame");
    }
    expect(restoredCommands.commands).toEqual(commands);
    expect(published.slice(-2)).toEqual([restoredTurn, restoredCommands]);
    expect(encoder.encode(JSON.stringify(restored)).length).toBeLessThanOrEqual(
      AGENT_STREAM_LIMITS.historyBytes
    );

    const beforeIdle = published.length;
    publisher.setTurn(SUBJECT, idle);
    const unchanged = publisher.replay("s1").frames;
    const idleTurn = unchanged.find((frame) => frame.kind === "turn");
    if (idleTurn === undefined) throw new Error("The replay lost the idle turn frame");
    expect(published.slice(beforeIdle)).toEqual([idleTurn]);
    expect(unchanged.at(-1)).toEqual(restoredCommands);
  });

  test("reset forgets the turn state, and the sequence keeps rising", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.setTurn(SUBJECT, running);
    publisher.reset();

    publisher.noteViewer();
    publisher.publishState(SUBJECT);
    expect(publisher.replay("s2").frames).toEqual([]);
    expect(published).toHaveLength(1);

    publisher.setTurn(SUBJECT, running);
    expect(published.map((frame) => frame.seq)).toEqual([SEQ_START + 1, SEQ_START + 2]);
    expect<readonly LiveFrame[]>(publisher.replay("s2").frames).toEqual(published.slice(1));
  });
});

// The live view's header shows what the last `settings` frame says: it must reach a viewer who
// opens the session after the settings were read, survive a full history and the longest command
// list, and change only when the session's model or thinking level does.
describe("the session's settings", () => {
  const settings: AgentStreamSettingsState = {
    model: "anthropic/claude-opus-5",
    models: ["anthropic/claude-opus-5", "openai/gpt-5.5"],
    reported: true,
    thinking: { level: "auto", levels: ["off", "auto", "low", "high"] },
  };

  test("are published only when they change, and only while a viewer is attached", () => {
    const { advance, published, publisher } = harness();
    publisher.setSettings(SUBJECT, settings);
    expect(published).toEqual([]);

    publisher.noteViewer();
    publisher.setSettings(SUBJECT, settings);
    publisher.setSettings(SUBJECT, { ...settings, model: "openai/gpt-5.5" });
    publisher.setSettings(SUBJECT, { ...settings, model: "openai/gpt-5.5" });
    publisher.setSettings(SUBJECT, { ...settings, model: "openai/gpt-5.5", thinking: null });
    expect(published).toEqual([
      {
        kind: "settings",
        model: "openai/gpt-5.5",
        models: ["anthropic/claude-opus-5", "openai/gpt-5.5"],
        reported: true,
        seq: SEQ_START + 2,
        thinking: { level: "auto", levels: ["off", "auto", "low", "high"] },
        v: 1,
      },
      {
        kind: "settings",
        model: "openai/gpt-5.5",
        models: ["anthropic/claude-opus-5", "openai/gpt-5.5"],
        reported: true,
        seq: SEQ_START + 3,
        thinking: null,
        v: 1,
      },
    ]);

    advance(AGENT_STREAM_WATCH_TTL_MS);
    publisher.setSettings(SUBJECT, { reported: false });
    expect(published).toHaveLength(2);
    // What changed unwatched is what the next viewer is answered with.
    publisher.noteViewer();
    expect(publisher.replay("s1").frames).toEqual([
      { kind: "settings", reported: false, seq: SEQ_START + 4, v: 1 },
    ]);
  });

  test("name a model exactly as the host does, however long its id", () => {
    const { published, publisher } = harness();
    const long = `custom/${"x".repeat(AGENT_STREAM_LIMITS.modelChars * 2)}`;
    publisher.noteViewer();
    publisher.setSettings(SUBJECT, { ...settings, model: long, models: [long] });

    expect(published.at(-1)).toMatchObject({ model: long, models: [long] });
  });

  test("ride in every replay after the history and before the commands, which stay last", () => {
    const { publisher } = harness();
    const body = "🚀".repeat(AGENT_STREAM_LIMITS.partChars);
    for (let index = 0; index < 60; index += 1) {
      publisher.record(SUBJECT, assistant(index + 1, [{ text: body, type: "text" }]), false);
    }
    publisher.setCommands(SUBJECT, [{ name: "model", source: "builtin" }]);
    publisher.setSettings(SUBJECT, settings);
    publisher.noteViewer();

    const { frames } = publisher.replay("s1");
    expect(frames.map((frame) => frame.kind).slice(-3)).toEqual([
      "message",
      "settings",
      "commands",
    ]);
    expect(frames.at(-2)).toMatchObject(settings);
    expect(new TextEncoder().encode(JSON.stringify(frames)).length).toBeLessThanOrEqual(
      AGENT_STREAM_LIMITS.historyBytes
    );
  });

  // A deployment's catalog is a few hundred models; 5,000 ids of about fifty bytes each is the
  // bound the replay budget is sized for, beside a command list at every cap made of escaped text.
  test("keep 5,000 models whole beside the longest escaped command list, inside the replay budget", () => {
    const { published, publisher } = harness();
    const body = "🚀".repeat(AGENT_STREAM_LIMITS.partChars);
    for (let index = 0; index < 60; index += 1) {
      publisher.record(SUBJECT, assistant(index + 1, [{ text: body, type: "text" }]), false);
    }
    const escaped = "\u0001".repeat(AGENT_STREAM_LIMITS.commandDescriptionChars);
    const commands = Array.from({ length: AGENT_STREAM_LIMITS.commands }, (_, index) => ({
      description: escaped,
      name: `c-${index}-${"\\".repeat(AGENT_STREAM_LIMITS.commandNameChars - 8)}`.slice(
        0,
        AGENT_STREAM_LIMITS.commandNameChars
      ),
      source: "extension" as const,
    }));
    const models = Array.from(
      { length: 5_000 },
      (_, index) =>
        `provider-${index % 7}/model-${String(index).padStart(5, "0")}-preview-2026-10-25`
    );
    publisher.noteViewer();
    // The commands first, filling the budget alone; the settings then take their room from them.
    publisher.setCommands(SUBJECT, commands);
    publisher.setSettings(SUBJECT, { ...settings, models });

    const { frames } = publisher.replay("s1");
    expect(new TextEncoder().encode(JSON.stringify(frames)).length).toBeLessThanOrEqual(
      AGENT_STREAM_LIMITS.historyBytes
    );
    const replayedSettings = frames.at(-2);
    const replayedCommands = frames.at(-1);
    expect(replayedSettings?.kind === "settings" && replayedSettings.reported).toBe(true);
    expect(
      replayedSettings?.kind === "settings" && replayedSettings.reported && replayedSettings.models
    ).toEqual(models);
    expect(replayedCommands?.kind).toBe("commands");
    const listed =
      replayedCommands?.kind === "commands"
        ? replayedCommands.commands.map((command) => command.name)
        : [];
    expect(listed.length).toBeGreaterThan(0);
    expect(listed).toEqual(commands.slice(0, listed.length).map((command) => command.name));
    // Whole: the replay carries each frame exactly as the viewer was last sent it.
    expect(replayedSettings).toEqual(published.findLast((frame) => frame.kind === "settings"));
    expect(replayedCommands).toEqual(published.findLast((frame) => frame.kind === "commands"));
  });

  test("go with the conversation when the session is replaced", () => {
    const { published, publisher } = harness();
    publisher.setSettings(SUBJECT, settings);
    publisher.reset();
    publisher.noteViewer();
    expect(publisher.replay("s2").frames).toEqual([]);

    // The next session's first reading is news to its viewer, even when it reads the same.
    publisher.setSettings(SUBJECT, settings);
    expect(published.map((frame) => frame.kind)).toEqual(["settings"]);
  });

  // A page held open while its session is relaunched gets no replay from the new process, so a
  // viewer arming it is sent what the process kept before then.
  test("as kept unwatched, go to a viewer once it is attached, with the command list after them", () => {
    const { published, publisher } = harness();
    publisher.setSettings(SUBJECT, settings);
    publisher.setCommands(SUBJECT, [{ name: "compact", source: "builtin" }]);
    publisher.publishState(SUBJECT);
    expect(published).toEqual([]);

    publisher.noteViewer();
    publisher.publishState(SUBJECT);
    expect(published).toEqual([...publisher.replay("s1").frames]);
    expect(published.map((frame) => frame.kind)).toEqual(["settings", "commands"]);
  });
});

// How full the session's context window is, which a viewer draws as a ring (INFRA-812). The
// figures come from the host's own `getContextUsage()`. A reading that would draw a ring at
// nought for a conversation that is nothing of the sort is not sent at all, and an answer of no
// window sends the frame that takes the ring away (INFRA-4325).
describe("the session's context usage", () => {
  const settings: AgentStreamSettingsState = {
    model: "anthropic/claude-opus-5",
    models: ["anthropic/claude-opus-5"],
    reported: true,
    thinking: null,
  };

  test("reaches a viewer as the newest reading, and an unwatched session sends none", () => {
    const { published, publisher } = harness();
    publisher.setContext(SUBJECT, { contextWindow: 200_000, percent: 5, tokens: 10_000 }, timed(1));
    expect(published).toEqual([]);

    publisher.noteViewer();
    publisher.setContext(
      SUBJECT,
      { contextWindow: 200_000, percent: 20, tokens: 40_000 },
      timed(2)
    );
    publisher.setContext(
      SUBJECT,
      { contextWindow: 200_000, percent: 31.5, tokens: 63_000 },
      timed(3)
    );
    expect(published).toEqual([
      {
        contextWindow: 200_000,
        ...timed(2),
        kind: "context",
        seq: SEQ_START + 2,
        tokens: 40_000,
        v: 1,
      },
      {
        contextWindow: 200_000,
        ...timed(3),
        kind: "context",
        seq: SEQ_START + 3,
        tokens: 63_000,
        v: 1,
      },
    ]);
    // The window moves with the model the session switched to, and the frame follows it.
    publisher.setContext(
      SUBJECT,
      { contextWindow: 1_000_000, percent: 6.3, tokens: 63_000 },
      timed(5)
    );
    expect(published.at(-1)).toEqual({
      contextWindow: 1_000_000,
      ...timed(5),
      kind: "context",
      seq: SEQ_START + 4,
      tokens: 63_000,
      v: 1,
    });
    expect(publisher.replay("s1").frames).toEqual([published.at(-1) as AgentStreamFrame]);
  });

  // The interval number is when a reading went out, not what it says: the same figures in a later
  // interval are no news, send nothing, and keep the number they went out with.
  test("keeps the interval an unchanged reading went out in", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    const usage = { contextWindow: 200_000, percent: 25, tokens: 50_000 };
    publisher.setContext(SUBJECT, usage, timed(1));
    publisher.setContext(SUBJECT, usage, timed(2));

    expect(published.map((frame) => (frame.kind === "context" ? frame.interval : 0))).toEqual([1]);
    expect(publisher.replay("s1").frames).toEqual([published[0] as AgentStreamFrame]);
  });

  // A caller that keeps no record of its readings (pi-envoy's at this head) still sends each
  // reading and each clear, each frame with the figures alone.
  test("carries no record of the reading when the caller gives none", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.setContext(SUBJECT, { contextWindow: 200_000, percent: 25, tokens: 50_000 });
    publisher.setContext(SUBJECT, undefined);

    expect(published).toEqual([
      { contextWindow: 200_000, kind: "context", seq: SEQ_START + 1, tokens: 50_000, v: 1 },
      { kind: "context-cleared", seq: SEQ_START + 2, v: 1 },
    ]);
    expect(publisher.replay("s1").frames).toEqual([published.at(-1) as AgentStreamFrame]);
  });

  // An older pinned build's status-line startup wiring answered
  // `{tokens: 0, contextWindow, percent: null}`. Sending it draws a ring at nought per cent over a
  // conversation that is well underway, and it does report a window, so it clears nothing either.
  test("is not sent for a reading a viewer would draw a false ring from", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.setContext(SUBJECT, { contextWindow: 200_000, percent: null, tokens: 0 }, timed(2));
    expect(published).toEqual([]);
    expect(publisher.replay("s1").frames).toEqual([]);

    // A reading the session did send stands: the same answer after it neither replaces it nor
    // clears it.
    publisher.setContext(
      SUBJECT,
      { contextWindow: 200_000, percent: 25, tokens: 50_000 },
      timed(4)
    );
    publisher.setContext(SUBJECT, { contextWindow: 200_000, percent: null, tokens: 0 }, timed(5));
    expect(published).toEqual([
      {
        contextWindow: 200_000,
        ...timed(4),
        kind: "context",
        seq: SEQ_START + 1,
        tokens: 50_000,
        v: 1,
      },
    ]);
    expect(publisher.replay("s1").frames).toEqual([published[0] as AgentStreamFrame]);
  });

  // A model with no window, no model at all, or a host with no usage to answer leaves nothing to
  // draw a share of, and a ring kept from before would claim a share of a window that is gone.
  for (const [answer, usage] of [
    ["a window of zero", { contextWindow: 0, percent: 0, tokens: 8_192 }],
    ["no usage", undefined],
  ] as const) {
    test(`is cleared when the host answers ${answer}`, () => {
      const { published, publisher } = harness();
      publisher.noteViewer();
      publisher.setContext(
        SUBJECT,
        { contextWindow: 32_768, percent: 25, tokens: 8_192 },
        timed(1)
      );
      publisher.setContext(SUBJECT, usage, timed(2));

      // The clearing frame carries the caller's record of the answer of no window, as a reading
      // does.
      expect(published).toEqual([
        {
          contextWindow: 32_768,
          ...timed(1),
          kind: "context",
          seq: SEQ_START + 1,
          tokens: 8_192,
          v: 1,
        },
        { ...timed(2), kind: "context-cleared", seq: SEQ_START + 2, v: 1 },
      ]);
      // The replay holds the clearing frame in the reading's place, and the reading no more.
      expect(publisher.replay("s1").frames).toEqual([published.at(-1) as AgentStreamFrame]);
    });
  }

  test("is cleared once, however many answers of no window follow", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.setContext(SUBJECT, { contextWindow: 32_768, percent: 25, tokens: 8_192 }, timed(1));
    publisher.setContext(SUBJECT, { contextWindow: 0, percent: 0, tokens: 8_192 }, timed(2));
    publisher.setContext(SUBJECT, undefined, timed(3));
    expect(published.map((frame) => frame.kind)).toEqual(["context", "context-cleared"]);
    // The clear kept is the first, with the record it went out with.
    expect(publisher.replay("s1").frames).toEqual([published.at(-1) as AgentStreamFrame]);
    expect(published.at(-1)).toMatchObject(timed(2));

    // The second clear took no sequence number either: the next reading is the one after it.
    publisher.setContext(SUBJECT, { contextWindow: 32_768, percent: 50, tokens: 16_384 }, timed(4));
    expect(published.at(-1)).toMatchObject({ kind: "context", seq: SEQ_START + 3 });
  });

  // The clear forgot the reading, so the same figures after it are news to a viewer whose ring
  // the clear took away.
  test("is sent again after a clear, even when it reads as the reading before the clear", () => {
    const { published, publisher } = harness();
    const usage = { contextWindow: 32_768, percent: 25, tokens: 8_192 };
    publisher.noteViewer();
    publisher.setContext(SUBJECT, usage, timed(1));
    publisher.setContext(SUBJECT, { contextWindow: 0, percent: 0, tokens: 8_192 }, timed(2));
    publisher.setContext(SUBJECT, usage, timed(3));

    expect(published).toEqual([
      {
        contextWindow: 32_768,
        ...timed(1),
        kind: "context",
        seq: SEQ_START + 1,
        tokens: 8_192,
        v: 1,
      },
      { ...timed(2), kind: "context-cleared", seq: SEQ_START + 2, v: 1 },
      {
        contextWindow: 32_768,
        ...timed(3),
        kind: "context",
        seq: SEQ_START + 3,
        tokens: 8_192,
        v: 1,
      },
    ]);
    expect(publisher.replay("s1").frames).toEqual([published.at(-1) as AgentStreamFrame]);
  });

  // A page held open while its session is relaunched with `--resume` still draws the earlier
  // process's ring, and only a clearing frame numbered above that reading takes it away.
  test("is cleared before any reading, since a page may still draw an earlier process's ring", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.setContext(SUBJECT, { contextWindow: 0, percent: 0, tokens: 0 }, timed(1));

    expect(published).toEqual([{ ...timed(1), kind: "context-cleared", seq: SEQ_START + 1, v: 1 }]);
    expect(publisher.replay("s1").frames).toEqual([published[0] as AgentStreamFrame]);
  });

  // A host that reports a window with no percentage of its own is still worth drawing, as long as
  // it names tokens: the share is the viewer's to work out.
  test("is sent for tokens the host reports without a percentage", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.setContext(
      SUBJECT,
      { contextWindow: 200_000, percent: null, tokens: 50_000 },
      timed(1)
    );

    expect(published).toEqual([
      {
        contextWindow: 200_000,
        ...timed(1),
        kind: "context",
        seq: SEQ_START + 1,
        tokens: 50_000,
        v: 1,
      },
    ]);
  });

  test("rides in every replay between the settings and the commands", () => {
    const { publisher } = harness();
    const body = "🚀".repeat(AGENT_STREAM_LIMITS.partChars);
    for (let index = 0; index < 60; index += 1) {
      publisher.record(SUBJECT, assistant(index + 1, [{ text: body, type: "text" }]), false);
    }
    publisher.setCommands(SUBJECT, [{ name: "compact", source: "builtin" }]);
    publisher.setSettings(SUBJECT, settings);
    publisher.setContext(
      SUBJECT,
      { contextWindow: 200_000, percent: 25, tokens: 50_000 },
      timed(1)
    );
    publisher.noteViewer();

    const { frames } = publisher.replay("s1");
    expect(frames.map((frame) => frame.kind).slice(-4)).toEqual([
      "message",
      "settings",
      "context",
      "commands",
    ]);
    expect(frames.at(-2)).toMatchObject({ contextWindow: 200_000, tokens: 50_000, ...timed(1) });
    expect(new TextEncoder().encode(JSON.stringify(frames)).length).toBeLessThanOrEqual(
      AGENT_STREAM_LIMITS.historyBytes
    );
  });

  // A page held open while its session is relaunched gets no replay from the new process: its
  // ring would stay blank until the session's next turn without this.
  test("as kept unwatched, goes to a viewer once it is attached", () => {
    const { published, publisher } = harness();
    publisher.setSettings(SUBJECT, settings);
    publisher.setContext(
      SUBJECT,
      { contextWindow: 200_000, percent: 25, tokens: 50_000 },
      timed(1)
    );
    publisher.setCommands(SUBJECT, [{ name: "compact", source: "builtin" }]);
    publisher.publishState(SUBJECT);
    expect(published).toEqual([]);

    publisher.noteViewer();
    publisher.publishState(SUBJECT);
    expect(published).toEqual([...publisher.replay("s1").frames]);
    expect(published.map((frame) => frame.kind)).toEqual(["settings", "context", "commands"]);
  });

  test("as cleared unwatched, goes to a viewer once it is attached, in the reading's place", () => {
    const { published, publisher } = harness();
    publisher.setSettings(SUBJECT, settings);
    publisher.setContext(
      SUBJECT,
      { contextWindow: 200_000, percent: 25, tokens: 50_000 },
      timed(1)
    );
    publisher.setContext(SUBJECT, undefined, timed(2));
    publisher.setCommands(SUBJECT, [{ name: "compact", source: "builtin" }]);
    publisher.publishState(SUBJECT);
    expect(published).toEqual([]);

    publisher.noteViewer();
    publisher.publishState(SUBJECT);
    expect(published).toEqual([...publisher.replay("s1").frames]);
    expect(published.map((frame) => frame.kind)).toEqual([
      "settings",
      "context-cleared",
      "commands",
    ]);
  });

  // A catalog filling most of the budget, so the command list is cut where it runs out.
  const models = Array.from({ length: 5_000 }, (_, index) =>
    `provider-${index % 7}/model-${String(index).padStart(5, "0")}`.padEnd(100, "-")
  );
  const commands = Array.from({ length: AGENT_STREAM_LIMITS.commands }, (_, index) => ({
    name: `c-${index}`,
    source: "builtin" as const,
  }));
  /** A watched publisher holding that catalog and every command, the list cut to what fits. */
  const crowded = (): AgentStreamPublisher => {
    const { publisher } = harness();
    publisher.noteViewer();
    publisher.setSettings(SUBJECT, { ...settings, models });
    publisher.setCommands(SUBJECT, commands);
    return publisher;
  };
  /** How many commands a replay's last frame lists, or -1 when that frame is no command list. */
  const listed = (publisher: AgentStreamPublisher): number => {
    const last = publisher.replay("s1").frames.at(-1);
    return last?.kind === "commands" ? last.commands.length : -1;
  };

  // The command list is the one frame of the three a replay may cut, so the room the context
  // frame takes is room the list gives up. A replay over the budget is a reply the NATS server
  // refuses, which costs the viewer its whole history.
  test("takes its room from the command list, not from the replay's budget", () => {
    const withoutContext = crowded();
    const publisher = crowded();
    publisher.setContext(
      SUBJECT,
      { contextWindow: 200_000, percent: 25, tokens: 50_000 },
      timed(1)
    );

    const { frames } = publisher.replay("s1");
    expect(frames.map((frame) => frame.kind)).toEqual(["settings", "context", "commands"]);
    expect(new TextEncoder().encode(JSON.stringify(frames)).length).toBeLessThanOrEqual(
      AGENT_STREAM_LIMITS.historyBytes
    );
    // The list was already cut by the catalog, and the context frame cuts it further.
    expect(listed(withoutContext)).toBeGreaterThan(0);
    expect(listed(withoutContext)).toBeLessThan(commands.length);
    expect(listed(publisher)).toBeLessThan(listed(withoutContext));
  });

  // The clearing frame rides in the reading's place, so the list pays for its bytes instead.
  test("takes the clearing frame's room from the command list too", () => {
    const withoutContext = crowded();
    const publisher = crowded();
    publisher.setContext(SUBJECT, undefined, timed(1));

    const { frames } = publisher.replay("s1");
    expect(frames.map((frame) => frame.kind)).toEqual(["settings", "context-cleared", "commands"]);
    expect(new TextEncoder().encode(JSON.stringify(frames)).length).toBeLessThanOrEqual(
      AGENT_STREAM_LIMITS.historyBytes
    );
    expect(listed(withoutContext)).toBeLessThan(commands.length);
    expect(listed(publisher)).toBeLessThan(listed(withoutContext));
  });

  test("goes with the conversation when the session is replaced", () => {
    const { published, publisher } = harness();
    const usage = { contextWindow: 200_000, percent: 25, tokens: 50_000 };
    publisher.noteViewer();
    publisher.setContext(SUBJECT, usage, timed(1));
    publisher.reset();
    publisher.noteViewer();
    expect(publisher.replay("s2").frames).toEqual([]);

    // The next session's first reading is news to its viewer, even when it reads the same.
    publisher.setContext(SUBJECT, usage, timed(2));
    expect(published.map((frame) => frame.kind)).toEqual(["context", "context"]);
    expect(publisher.replay("s2").frames).toEqual([published.at(-1) as AgentStreamFrame]);
  });

  test("a clear goes with the conversation when the session is replaced", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.setContext(SUBJECT, { contextWindow: 32_768, percent: 25, tokens: 8_192 }, timed(1));
    publisher.setContext(SUBJECT, undefined, timed(2));
    publisher.reset();
    publisher.noteViewer();
    expect(publisher.replay("s2").frames).toEqual([]);

    // The next session's first answer is news to its viewer, even when it is another clear.
    publisher.setContext(SUBJECT, undefined, timed(3));
    expect(published.map((frame) => frame.kind)).toEqual([
      "context",
      "context-cleared",
      "context-cleared",
    ]);
    expect(publisher.replay("s2").frames).toEqual([published.at(-1) as AgentStreamFrame]);
  });
});

/**
 * Oh My Pi 18.3.2 hands `message_update` to extensions through its own queue while
 * `message_start` and `message_end` are emitted directly, so a message's last few updates arrive
 * after it has already settled — measured at about three per assistant message. Nothing below
 * may let one of those turn a finished turn back into a running one.
 */
describe("a message the host has settled", () => {
  test("is not reopened by the updates that arrive after its end", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.record(SUBJECT, assistant(50, [{ text: "Hello there", type: "text" }]), false);
    for (let index = 0; index < 3; index += 1) {
      const late = publisher.record(
        SUBJECT,
        assistant(50, [{ text: "Hello", type: "text" }]),
        true
      );
      expect(late).toBe(false);
    }

    // Nothing late reached the wire, and the replay a viewer opening this session gets shows
    // the turn finished. A streaming replay here is what disables assistant-ui's composer.
    expect(published).toHaveLength(1);
    const replayed = publisher.replay("s1").frames;
    expect(replayed).toHaveLength(1);
    const frame = replayed[0];
    expect(frame?.kind === "message" && frame.message.streaming).toBe(false);
    expect(frame?.kind === "message" && frame.message.parts).toEqual([
      { text: "Hello there", type: "text" },
    ]);
  });
});

describe("the session this publisher serves", () => {
  test.each(["branch", "session"])(
    "takes none of the previous conversation into a new %s",
    (change) => {
      const { published, publisher } = harness();
      const history = { read: () => undefined };
      publisher.attachHistory("s1", history);
      publisher.record(SUBJECT, assistant(50, [{ text: "the old session", type: "text" }]), false);
      publisher.noteViewer();
      expect(publisher.replay("s1").frames).toHaveLength(1);
      expect(publisher.replay("s1").unwatchedThrough).toBe(SEQ_START + 2);

      if (change === "session") {
        publisher.reset();
        expect(publisher.watched).toBe(false);
        publisher.noteViewer();
      } else {
        publisher.resetConversation();
        expect(publisher.watched).toBe(true);
      }
      const next = change === "session" ? "s2" : "s1";
      publisher.attachHistory(next, history);
      publisher.publishState(agentStreamFramesSubject(next));
      const notice: AgentStreamReplayNeededFrame = {
        kind: "replay-needed",
        seq: SEQ_START + 3,
        v: 1,
      };
      expect(published).toEqual([notice]);
      expect(publisher.replay(next)).toEqual({
        earlier: null,
        frames: [],
        session_id: next,
        unwatchedThrough: notice.seq,
        v: 1,
      });
    }
  );

  // A page held open while its session is relaunched with `--resume` keeps every frame the earlier
  // process sent, and keeps a later `settings` or `commands` frame only when its `seq` beats the one
  // already applied: the resumed process must number above everything the earlier one reached.
  test("numbers every frame of a later process above every frame of an earlier one, across resets", () => {
    const settings: AgentStreamSettingsState = {
      model: "openai/gpt-5-nano",
      models: ["openai/gpt-5-nano"],
      reported: true,
      thinking: { level: "medium", levels: ["minimal", "medium"] },
    };
    /** One process's life, its clock at `startAt`: a session, then the one `/new`, `/resume`, a
     *  fork or a tree navigation replaces it with; each the seq of every frame it published or
     *  replayed. */
    const run = (startAt: number) => {
      const { published, publisher } = harness(startAt);
      publisher.noteViewer();
      publisher.setSettings(SUBJECT, settings);
      publisher.setCommands(SUBJECT, [{ name: "compact", source: "builtin" }]);
      for (let index = 0; index < 300; index += 1) {
        publisher.record(SUBJECT, assistant(index, [{ text: `${index}`, type: "text" }]), false);
      }
      const before = [...published, ...publisher.replay("s1").frames].map((frame) => frame.seq);
      published.length = 0;
      publisher.reset();
      publisher.noteViewer();
      publisher.setSettings(SUBJECT, {
        ...settings,
        thinking: { level: "minimal", levels: ["minimal", "medium"] },
      });
      publisher.setCommands(SUBJECT, [{ name: "compact", source: "builtin" }]);
      publisher.record(SUBJECT, assistant(1, [{ text: "after", type: "text" }]), false);
      const after = [...published, ...publisher.replay("s1").frames].map((frame) => frame.seq);
      expect(before.length * after.length).toBeGreaterThan(0);
      return { after, before };
    };

    const earlier = run(1_000);
    // A reset never moves the counter back.
    expect(Math.min(...earlier.after)).toBeGreaterThan(Math.max(...earlier.before));

    // The relaunch: a new process, its clock one millisecond on.
    const later = run(1_001);
    expect(Math.min(...later.before, ...later.after)).toBeGreaterThan(
      Math.max(...earlier.before, ...earlier.after)
    );
  });
});

describe("an unwatched session", () => {
  test("does not read a streaming message's content until someone asks for it", () => {
    const { publisher } = harness();
    let reads = 0;
    const parts = [{ text: "x".repeat(4_000), type: "text" }];
    // The host replaces a streaming message's content on every delta; this counts the reads a
    // delta costs. Building a frame per delta serialises the whole growing message each time,
    // which is quadratic in its size and was measured at 1.2 s of CPU for one 100 KB tool call.
    const message = {
      role: "assistant",
      timestamp: 50,
      get content() {
        reads += 1;
        return parts;
      },
    };
    for (let index = 0; index < 500; index += 1) {
      publisher.record(SUBJECT, message, true);
    }
    expect(reads).toBe(0);

    publisher.noteViewer();
    expect(publisher.replay("s1").frames).toHaveLength(1);
    expect(reads).toBe(1);
  });
});

describe("the replay budget", () => {
  test("is measured in the bytes NATS counts, not in characters", () => {
    const { publisher } = harness();
    // Box-drawing and CJK text is three UTF-8 bytes per character, so a character budget lets
    // through a reply three times its measured size — past the server's 1 MiB max_payload,
    // which the publish then throws on, killing the control pump with it.
    const wide = "\u2500\u4e2d".repeat(AGENT_STREAM_LIMITS.partChars / 2);
    for (let index = 0; index < 60; index += 1) {
      publisher.record(SUBJECT, assistant(index + 1, [{ text: wide, type: "text" }]), false);
    }
    publisher.noteViewer();
    const frames = publisher.replay("s1").frames;
    const bytes = new TextEncoder().encode(JSON.stringify(frames)).length;
    expect(bytes).toBeLessThanOrEqual(AGENT_STREAM_LIMITS.historyBytes);
    expect(frames.length).toBeGreaterThan(0);
  });
});

/** A user message as the host records one: a prompt's text part, stamped once. */
function user(timestamp: number, text: string) {
  return { content: [{ text, type: "text" }], role: "user", timestamp };
}

function dispatchIds(frames: readonly LiveFrame[]): (string | undefined)[] {
  return frames.map((frame) =>
    frame.kind === "message" ? frame.message.dispatchMessageId : undefined
  );
}

/**
 * A person's direct message from Dispatch becomes the session's own user turn, and the viewer
 * also shows Dispatch's stored copy of it. Which user message that is, only the caller knows
 * (`matchInjectedUserTurn`), so it passes the id with the record, and every frame of that message
 * carries it.
 */
describe("a user turn a Dispatch message became", () => {
  test("carries the id it was recorded with on every later frame of that message and in the replay", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.record(SUBJECT, user(10, "Where is the dashboard?"), true, "m-1");
    publisher.record(SUBJECT, user(10, "Where is the dashboard?"), false);
    publisher.record(SUBJECT, user(30, "typed at the terminal"), false);
    publisher.record(SUBJECT, assistant(20, [{ text: "At /dash.", type: "text" }]), false);

    expect(dispatchIds(published)).toEqual(["m-1", "m-1", undefined, undefined]);
    expect(dispatchIds(publisher.replay("s1").frames)).toEqual(["m-1", undefined, undefined]);
  });

  // Two Sends can be submitted in one host millisecond, so two tagged user messages can share a
  // timestamp. Each is its own message on the page, which keys messages by their id.
  test("keeps two tagged user messages stamped in the same millisecond apart", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.record(SUBJECT, { ...user(10, "ship it"), tag: "m-1" }, false, "m-1");
    publisher.record(SUBJECT, { ...user(10, "ship it"), tag: "m-2" }, false, "m-2");

    const frames = publisher.replay("s1").frames;
    expect(dispatchIds(frames)).toEqual(["m-1", "m-2"]);
    const ids = frames.map((frame) => (frame.kind === "message" ? frame.message.id : undefined));
    expect(new Set(ids).size).toBe(2);
    expect(dispatchIds(published)).toEqual(["m-1", "m-2"]);
  });

  test("goes with the conversation when the session is replaced", () => {
    const { published, publisher } = harness();
    publisher.record(SUBJECT, user(10, "ship it"), false, "m-1");
    publisher.reset();
    publisher.noteViewer();
    publisher.record(SUBJECT, user(10, "ship it"), false);

    expect(dispatchIds(published)).toEqual([undefined]);
  });
});

// The provider/model that produced an assistant turn (LEGION-548), read off the host's own
// assistant message, so the live view's header and transcript can show it without guessing.
describe("the model that produced an assistant turn", () => {
  test("combines provider and model from the host message onto the published frame", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.record(
      SUBJECT,
      {
        content: [{ text: "Hi", type: "text" }],
        model: "claude-opus-5",
        provider: "anthropic",
        role: "assistant",
        timestamp: 50,
      },
      false
    );
    const frame = published[0];
    expect(frame?.kind === "message" && frame.message.model).toBe("anthropic/claude-opus-5");
  });

  test("carries none when the host names only one of the pair", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.record(
      SUBJECT,
      { content: [], model: "claude-opus-5", role: "assistant", timestamp: 50 },
      false
    );
    const frame = published[0];
    expect(frame?.kind === "message" && frame.message.model).toBeUndefined();
  });

  test("never reaches a user message, even when its host object names one", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.record(
      SUBJECT,
      {
        content: "ship it",
        model: "claude-opus-5",
        provider: "anthropic",
        role: "user",
        timestamp: 10,
      },
      false
    );
    const frame = published[0];
    expect(frame?.kind === "message" && frame.message.model).toBeUndefined();
  });

  test("switches with the session's own model on the next turn", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.record(
      SUBJECT,
      {
        content: [{ text: "first", type: "text" }],
        model: "claude-opus-5",
        provider: "anthropic",
        role: "assistant",
        timestamp: 10,
      },
      false
    );
    publisher.record(
      SUBJECT,
      {
        content: [{ text: "second", type: "text" }],
        model: "claude-sonnet-5",
        provider: "anthropic",
        role: "assistant",
        timestamp: 20,
      },
      false
    );
    expect(published.map((frame) => frame.kind === "message" && frame.message.model)).toEqual([
      "anthropic/claude-opus-5",
      "anthropic/claude-sonnet-5",
    ]);
  });

  // An empty string still satisfies `typeof x === "string"`, so the type check alone would
  // combine it into a malformed `/claude-opus-5` or `anthropic/`.
  test("carries none when the host names an empty provider or an empty model", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.record(
      SUBJECT,
      { content: [], model: "claude-opus-5", provider: "", role: "assistant", timestamp: 50 },
      false
    );
    publisher.record(
      SUBJECT,
      { content: [], model: "", provider: "anthropic", role: "assistant", timestamp: 60 },
      false
    );
    expect(published.map((frame) => frame.kind === "message" && frame.message.model)).toEqual([
      undefined,
      undefined,
    ]);
  });

  test("caps an oversized combined model before it leaves the session", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    const oversized = "x".repeat(AGENT_STREAM_LIMITS.modelChars);
    publisher.record(
      SUBJECT,
      { content: [], model: oversized, provider: "anthropic", role: "assistant", timestamp: 50 },
      false
    );
    const frame = published[0];
    const model = frame?.kind === "message" ? frame.message.model : undefined;
    expect(model).toBe(
      `anthropic/${oversized}`.slice(0, AGENT_STREAM_LIMITS.modelChars) +
        AGENT_STREAM_TRUNCATION_SUFFIX
    );
  });
});

/** The brief a session launcher has its claimer publish to the new agent's role. Its opening,
 *  up to the `;`, is what the red check greps the live view's stream for. */
const BRIEF = [
  "alice started you with the session launcher; this is their request:",
  "",
  "Work on the Dispatch issue ACME-1: https://dispatch.example/issues/ACME-1.",
].join("\n");

/** The card pi-envoy shows an Envoy envelope in (`renderInbound`), read as session `s1`. */
function rendered(fields: Record<string, unknown>): string {
  return renderInbound(
    JSON.stringify({
      event_id: "event-1",
      source: "agent",
      source_event_id: "agent.event-1",
      topic: "notifications.agent.s1",
      dedupe_key: "agent.event-1",
      issued_at: 1,
      payload_summary: "message",
      trace_id: "trace-1",
      ...fields,
    }),
    "s1"
  ).content;
}

/** An `envoy-message` card as Oh My Pi hands it to `message_start` and `message_end`. */
function card(timestamp: number, content: unknown, details: object = {}, display = true) {
  return { content, customType: "envoy-message", details, display, role: "custom", timestamp };
}

/** The text of a message frame's parts, joined. */
function textOf(frame: LiveFrame | undefined): string | undefined {
  if (frame?.kind !== "message") return undefined;
  return frame.message.parts.map((part) => (part.type === "text" ? part.text : "")).join("");
}

// pi-envoy shows every Envoy message the session receives as an `envoy-message` card, and the
// terminal draws it; the live view drew none of them, so a session's first message, the brief a
// session launcher sends, was in the terminal and not on the page (dispatch://INFRA-5271, R1).
describe("an Envoy card the session displays", () => {
  test("streams in its place as a user message saying who sent it and the whole of what they wrote", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    const brief = rendered({
      payload: BRIEF,
      payload_summary: `${BRIEF.slice(0, 40)}…`,
      source: "envoy",
      topic: "notifications.role.alice-acme-1",
    });
    publisher.record(SUBJECT, card(20, brief, { envoyCard: "card-1", event_id: "event-1" }), true);
    publisher.record(SUBJECT, card(20, brief, { envoyCard: "card-1", event_id: "event-1" }), false);
    publisher.record(SUBJECT, assistant(30, [{ text: "ready", type: "text" }]), false);

    const frame = published[1];
    expect(frame?.kind === "message" && frame.message).toEqual({
      at: 20,
      id: "c20:card-1",
      parts: [{ text: `Envoy message from envoy:\n\n${BRIEF}`, type: "text" }],
      role: "user",
      streaming: false,
    });
    // Both records of the card are one message, before the reply it started.
    const replayed = publisher.replay("s1").frames;
    expect(replayed.map((each) => (each.kind === "message" ? each.message.id : each.kind))).toEqual(
      ["c20:card-1", "a30"]
    );
    // What the red check reads off the live view's stream: the brief's opening.
    expect(JSON.stringify(replayed)).toContain(BRIEF.split(";")[0] ?? BRIEF);
  });

  test("names the agent that sent it, and a short message's words from its summary", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    const peer = "01a0cccc-dddd-7eee-ffff-0123456789ab";
    publisher.record(
      SUBJECT,
      card(10, rendered({ payload_summary: "The review is done.", source_session: peer })),
      false
    );

    expect(textOf(published[0])).toBe(`Envoy message from ${peer}:\n\nThe review is done.`);
  });

  // The terminal's card shows the agent `renderInbound`'s warning that a body names a session
  // other than its sender; the person reading the live view reads it under the words too.
  test("writes the note a card adds under the words it brings", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    const peer = "01a0cccc-dddd-7eee-ffff-0123456789ab";
    const named = "01a0aaaa-bbbb-7ccc-dddd-eeeeeeeeeeee";
    publisher.record(
      SUBJECT,
      card(10, rendered({ payload: `Ask ${named} about it.`, source_session: peer })),
      false
    );

    expect(textOf(published[0])).toBe(
      [
        `Envoy message from ${peer}:`,
        `Ask ${named} about it.`,
        `note: body names session ${named}; the sender is ${peer}`,
      ].join("\n\n")
    );
  });

  // An empty `message` is no words: drawn as words, it would be a bubble with nothing under its
  // header, so the card is shown whole as one with no words is.
  test("shows a card whose message is empty whole and verbatim", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    const empty = rendered({ payload: "", payload_summary: "Nothing here." });
    expect(empty).toContain('  message: ""');
    publisher.record(SUBJECT, card(10, empty), false);

    expect(textOf(published[0])).toBe(`Envoy message from agent:\n\n\`\`\`\n${empty}\n\`\`\``);
  });

  // The live view renders a message as Markdown, which reads a card's indented TOON as code
  // blocks and joins its lines, so a card that brings no words of a sender is fenced whole.
  test("shows a Dispatch event's card, and any card with no words of a sender, whole and verbatim", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    const event = rendered({
      source: "dispatch",
      payload: JSON.stringify({
        id: 1,
        issue_key: "ACME-1",
        seq: 7,
        type: "issue.updated",
        actor: { kind: "user", id: "alice" },
        notify: true,
        created_at: "2026-11-22T00:00:00Z",
        payload: { title: "Ship it", status: "in_progress" },
      }),
    });
    const notice = "The session id changed.\n```\nkept\n```";
    publisher.record(SUBJECT, card(10, event, { event_id: "dispatch-1" }), false);
    publisher.record(SUBJECT, card(20, notice, LOCAL_ENVOY_NOTICE), false);

    expect(textOf(published[0])).toBe(`Envoy message from dispatch:\n\n\`\`\`\n${event}\n\`\`\``);
    // A fence longer than any run of backticks inside, so the card's own fence ends nothing.
    expect(textOf(published[1])).toBe(`Envoy message:\n\n\`\`\`\`\n${notice}\n\`\`\`\``);
  });

  test("names a picture it carries, never its bytes", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.record(
      SUBJECT,
      card(10, [
        { text: rendered({ payload_summary: "Look." }), type: "text" },
        { data: "the picture's bytes", mimeType: "image/png", type: "image" },
      ]),
      false
    );

    const frame = published[0];
    expect(frame?.kind === "message" && frame.message.parts).toEqual([
      { text: "Envoy message from agent:\n\nLook.", type: "text" },
      { text: PICTURE_PLACEHOLDER, type: "text" },
    ]);
  });

  // A notice the plugin writes names neither a wake id nor an event, and two of them can be
  // stamped in one millisecond: each keeps a slot of its own, and each record of one keeps its own.
  test("keeps two cards that name no id, stamped in one millisecond, apart", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    const first = card(10, "first notice", LOCAL_ENVOY_NOTICE);
    const second = card(10, "second notice", LOCAL_ENVOY_NOTICE);
    publisher.record(SUBJECT, first, true);
    publisher.record(SUBJECT, second, true);
    publisher.record(SUBJECT, first, false);

    const ids = published.map((frame) => (frame.kind === "message" ? frame.message.id : ""));
    expect(ids[0]).not.toBe(ids[1]);
    expect(ids[2]).toBe(ids[0]);
    // The replay orders cards of one millisecond by their newest record, which the second
    // record of the first one moved, so the two are compared as a set.
    expect(publisher.replay("s1").frames.map(textOf).sort()).toEqual([
      "Envoy message:\n\n```\nfirst notice\n```",
      "Envoy message:\n\n```\nsecond notice\n```",
    ]);
  });

  // The pinned Oh My Pi hands `message_end` a copy of the message `message_start` was handed
  // (`cloneMessageNotification`, `extensibility/extensions/lifecycle-mirror.ts`), so nothing of
  // the host's object is the same across a card's two records but what the card says. Keyed by
  // the object, the one notice was two rows in the live view, and one in the terminal.
  test("keeps one slot for a card that names no id, though the host hands its end as a copy", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    const notice = card(10, "Envoy inbound unavailable", LOCAL_ENVOY_NOTICE);
    publisher.record(SUBJECT, notice, true);
    publisher.record(SUBJECT, structuredClone(notice), false);

    const ids = published.map((frame) => (frame.kind === "message" ? frame.message.id : ""));
    expect(ids).toHaveLength(2);
    expect(ids[1]).toBe(ids[0]);
    expect(publisher.replay("s1").frames.map(textOf)).toEqual([
      "Envoy message:\n\n```\nEnvoy inbound unavailable\n```",
    ]);
  });

  // Dispatch stores every message it delivers to a session for that session, and the live view
  // draws it from there: a card that delivers one, streamed too, would show the message twice.
  test("is left out when it delivers a Dispatch message, which the live view draws from Dispatch's store", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    const delivered = card(10, rendered({ source: "dispatch" }), {
      dispatchMessageId: "44444444-4444-4444-8444-444444444444",
      event_id: "dispatch-1",
    });

    expect(publisher.record(SUBJECT, delivered, true)).toBe(false);
    expect(publisher.record(SUBJECT, delivered, false)).toBe(false);
    expect(published).toEqual([]);
    expect(publisher.replay("s1").frames).toEqual([]);
  });

  test("is left out when the session does not display it, as is any other custom message", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();

    expect(publisher.record(SUBJECT, card(10, "hidden", {}, false), false)).toBe(false);
    expect(
      publisher.record(
        SUBJECT,
        {
          content: "a rule",
          customType: "ttsr-injection",
          display: true,
          role: "custom",
          timestamp: 20,
        },
        false
      )
    ).toBe(false);
    expect(published).toEqual([]);
  });
});

/**
 * A process that takes up a session whose transcript already holds turns (a pod's restart, `omp
 * --continue`, a `/resume`) recorded none of them, and a viewer who opened the session was
 * replayed none of the turns its terminal still showed (dispatch://INFRA-5990). The caller fills
 * the ring from that transcript, each message as the host handed it to `message_end` when it ran.
 */
describe("a session this process takes up with turns already in its transcript", () => {
  /** One turn of a session, each message as its host hands it over once it has settled: a
   *  person's typed Send (its tag the Dispatch message), a reply with a tool call, the call's
   *  result, an Envoy card and the last reply. */
  const transcript = (): Record<string, unknown>[] => [
    { ...user(10, "What changed?"), tag: "m-1" },
    assistant(20, [
      { text: "Reading it.", type: "text" },
      { arguments: { path: "a.ts" }, id: "call-1", name: "read", type: "toolCall" },
    ]),
    {
      content: [{ text: "export {};", type: "text" }],
      isError: false,
      role: "toolResult",
      timestamp: 30,
      toolCallId: "call-1",
      toolName: "read",
    },
    card(40, rendered({ payload_summary: "The review is done." }), { envoyCard: "card-1" }),
    assistant(50, [{ text: "Done.", type: "text" }]),
  ];

  test("replays them as the frames the process that ran them recorded", () => {
    const ran = harness();
    for (const message of transcript()) {
      ran.publisher.record(SUBJECT, message, false, messageTag(message));
    }
    ran.publisher.noteViewer();
    const before = ran.publisher.replay("s1").frames;
    expect(before).toHaveLength(5);

    const resumed = harness(2_000);
    resumed.publisher.restore(transcript(), messageTag);
    resumed.publisher.noteViewer();
    const after = resumed.publisher.replay("s1").frames;

    // Each process numbers its own frames, so the two are compared without their numbers.
    expect(after.map(({ seq: _seq, ...frame }) => frame)).toEqual(
      before.map(({ seq: _seq, ...frame }) => frame)
    );
    expect(dispatchIds(after)[0]).toBe("m-1");
  });

  test("publishes none of them, even while a viewer is attached", () => {
    const { published, publisher } = harness();
    publisher.noteViewer();
    publisher.restore(transcript(), messageTag);

    expect(published).toEqual([]);
    expect(publisher.replay("s1").frames).toHaveLength(5);
  });

  test("keeps the newest messages within the ring's bound, and the replay within its bytes", () => {
    const { publisher } = harness();
    const total = AGENT_STREAM_LIMITS.historyMessages + 50;
    publisher.restore(
      Array.from({ length: total }, (_, index) =>
        assistant(index + 1, [{ text: `turn ${index + 1}`, type: "text" }])
      )
    );
    publisher.noteViewer();
    const kept = publisher.replay("s1").frames.map(textOf);
    expect(kept).toHaveLength(AGENT_STREAM_LIMITS.historyMessages);
    expect(kept[0]).toBe(`turn ${total - AGENT_STREAM_LIMITS.historyMessages + 1}`);
    expect(kept.at(-1)).toBe(`turn ${total}`);

    const large = harness();
    const body = "y".repeat(AGENT_STREAM_LIMITS.partChars);
    large.publisher.restore(
      Array.from({ length: 60 }, (_, index) => assistant(index + 1, [{ text: body, type: "text" }]))
    );
    large.publisher.noteViewer();
    const frames = large.publisher.replay("s1").frames;
    expect(new TextEncoder().encode(JSON.stringify(frames)).length).toBeLessThanOrEqual(
      AGENT_STREAM_LIMITS.historyBytes
    );
    expect(frames.length).toBeGreaterThan(0);
    expect(frames.length).toBeLessThan(60);
    const newest = frames.at(-1);
    expect(newest?.kind === "message" && newest.message.at).toBe(60);
  });

  // A long session's live context holds thousands of messages. Choosing the ones the ring keeps
  // reads the slot each takes, and no assistant message's body; the fill then reads the body of
  // each message its bound kept, once, to copy it. A replay reads the copies. (A card that names
  // no id is read for its slot too, kept or not: `keyFor`.)
  test("reads the body of no assistant message but those its bound kept, once each", () => {
    const { publisher } = harness();
    const { historyMessages } = AGENT_STREAM_LIMITS;
    const reads = new Map<number, number>();
    const total = historyMessages * 5;
    const messages = Array.from({ length: total }, (_, index) => ({
      role: "assistant",
      timestamp: index + 1,
      get content() {
        reads.set(index, (reads.get(index) ?? 0) + 1);
        return [{ text: `turn ${index}`, type: "text" }];
      },
    }));
    publisher.restore(messages);
    const kept = Array.from({ length: historyMessages }, (_, at) => total - historyMessages + at);
    expect([...reads.keys()].sort((left, right) => left - right)).toEqual(kept);
    expect(new Set(reads.values())).toEqual(new Set([1]));

    publisher.noteViewer();
    const frames = publisher.replay("s1").frames.map(textOf);
    expect(frames).toHaveLength(historyMessages);
    expect(frames.at(-1)).toBe(`turn ${total - 1}`);
    expect(new Set(reads.values())).toEqual(new Set([1]));
  });

  // The host keeps its own message objects and rewrites them in place: a prune pass blanks a stale
  // tool result's content (`blankToolResult` in Oh My Pi's `packages/agent/src/compaction/
  // pruning.ts`). The ring keeps what a restored message said when the session was taken up, as
  // it keeps what a live message said at its `message_end`.
  test("keeps what a restored tool result said, though the host blanks its object later", () => {
    const { publisher } = harness();
    const result = {
      content: [{ text: "export {};", type: "text" }],
      isError: false,
      role: "toolResult",
      timestamp: 30,
      toolCallId: "call-1",
      toolName: "read",
    };
    publisher.restore([result]);
    result.content = [{ text: "[Superseded by a newer read of this file]", type: "text" }];
    publisher.noteViewer();

    const [frame] = publisher.replay("s1").frames;
    expect(frame?.kind === "tool-result" && frame.result.output).toBe("export {};");
  });

  // The ring drops the slot first taken, and a later message of a slot it holds keeps that slot's
  // place: a turn recorded again is the slot the next turn past the bound drops, its newer text
  // with it. A fill that kept the newest messages by their last record would bring that turn back
  // and drop the one the ring still held.
  test("keeps the messages the ring itself would hold when one turn is recorded twice", () => {
    const { historyMessages } = AGENT_STREAM_LIMITS;
    const messages = [
      ...Array.from({ length: historyMessages }, (_, index) =>
        assistant(index + 1, [{ text: `turn ${index + 1}`, type: "text" }])
      ),
      assistant(1, [{ text: "turn 1 again", type: "text" }]),
      assistant(historyMessages + 1, [{ text: "the last turn", type: "text" }]),
    ];
    const ran = harness();
    for (const message of messages) ran.publisher.record(SUBJECT, message, false);
    ran.publisher.noteViewer();
    const resumed = harness();
    resumed.publisher.restore(messages);
    resumed.publisher.noteViewer();

    const live = ran.publisher.replay("s1").frames.map(textOf);
    expect(live).toHaveLength(historyMessages);
    expect(live.slice(0, 2)).toEqual(["turn 2", "turn 3"]);
    expect(live.at(-1)).toBe("the last turn");
    expect(resumed.publisher.replay("s1").frames.map(textOf)).toEqual(live);
  });

  // A turn recorded twice inside the bound keeps its first place and its newest text, and the
  // ring a fill leaves drops the same slot as the running session's ring once later turns push it
  // past the bound: the fill takes each slot in the order the ring first took it.
  test("leaves a ring that holds a twice-recorded turn where the running session's ring does", () => {
    const { historyMessages } = AGENT_STREAM_LIMITS;
    const filled = [
      ...Array.from({ length: historyMessages - 1 }, (_, index) =>
        assistant(index + 1, [{ text: `turn ${index + 1}`, type: "text" }])
      ),
      assistant(1, [{ text: "turn 1 again", type: "text" }]),
    ];
    const later = [historyMessages, historyMessages + 1].map((at) =>
      assistant(at, [{ text: `turn ${at}`, type: "text" }])
    );
    const ran = harness();
    for (const message of filled) ran.publisher.record(SUBJECT, message, false);
    const resumed = harness();
    resumed.publisher.restore(filled);
    for (const { publisher } of [ran, resumed]) publisher.noteViewer();

    // Inside the bound: the row is the first turn's, in its place, with what it says last.
    const inside = resumed.publisher.replay("s1").frames.map(textOf);
    expect(inside).toHaveLength(historyMessages - 1);
    expect(inside.slice(0, 2)).toEqual(["turn 1 again", "turn 2"]);
    expect(inside).toEqual(ran.publisher.replay("s1").frames.map(textOf));

    // Past it: both rings drop the slot first taken, the first turn's.
    for (const message of later) {
      for (const { publisher } of [ran, resumed]) publisher.record(SUBJECT, message, false);
    }
    const live = ran.publisher.replay("s1").frames.map(textOf);
    expect(live.slice(0, 2)).toEqual(["turn 2", "turn 3"]);
    expect(resumed.publisher.replay("s1").frames.map(textOf)).toEqual(live);
  });

  // The ring a fill leaves is the running session's ring from then on, so a turn this process
  // recorded before the fill — the session's newest — must outlive the turns the fill brought
  // back. Filled behind them, it was the slot first taken, and the next turn past the bound
  // dropped it: the live view lost the newest turn and showed the oldest instead.
  test("keeps the turn this process recorded when a later turn takes the ring past its bound", () => {
    const { historyMessages } = AGENT_STREAM_LIMITS;
    const newest = assistant(historyMessages, [{ text: `turn ${historyMessages}`, type: "text" }]);
    const transcript = [
      ...Array.from({ length: historyMessages - 1 }, (_, index) =>
        assistant(index + 1, [{ text: `turn ${index + 1}`, type: "text" }])
      ),
      newest,
    ];
    const ran = harness();
    for (const message of transcript) ran.publisher.record(SUBJECT, message, false);
    // The process that takes the session up records the turn that ends under it, and the pass
    // fills the turns before it in.
    const resumed = harness();
    resumed.publisher.record(SUBJECT, newest, false);
    resumed.publisher.restore(transcript);
    for (const { publisher } of [ran, resumed]) publisher.noteViewer();
    expect(resumed.publisher.replay("s1").frames.map(textOf)).toEqual(
      ran.publisher.replay("s1").frames.map(textOf)
    );

    const next = assistant(historyMessages + 1, [{ text: "the next turn", type: "text" }]);
    for (const { publisher } of [ran, resumed]) publisher.record(SUBJECT, next, false);
    const live = ran.publisher.replay("s1").frames.map(textOf);
    expect(live).toHaveLength(historyMessages);
    expect(live[0]).toBe("turn 2");
    expect(live.at(-1)).toBe("the next turn");
    expect(resumed.publisher.replay("s1").frames.map(textOf)).toEqual(live);
  });

  // The same turn, where the fill alone reaches the bound: the turn this process ran is past
  // every turn the transcript holds, and a fill that put it behind them dropped it as its last
  // message went in, leaving the view without the turn a person had just watched arrive.
  test("keeps the turn this process recorded when the fill itself reaches the bound", () => {
    const { historyMessages } = AGENT_STREAM_LIMITS;
    const transcript = Array.from({ length: historyMessages }, (_, index) =>
      assistant(index + 1, [{ text: `turn ${index + 1}`, type: "text" }])
    );
    const own = assistant(historyMessages + 1, [
      { text: "the turn this process ran", type: "text" },
    ]);
    const ran = harness();
    for (const message of [...transcript, own]) ran.publisher.record(SUBJECT, message, false);
    const resumed = harness();
    resumed.publisher.record(SUBJECT, own, false);
    resumed.publisher.restore(transcript);
    for (const { publisher } of [ran, resumed]) publisher.noteViewer();

    const live = ran.publisher.replay("s1").frames.map(textOf);
    expect(live).toHaveLength(historyMessages);
    expect(live[0]).toBe("turn 2");
    expect(live.at(-1)).toBe("the turn this process ran");
    expect(resumed.publisher.replay("s1").frames.map(textOf)).toEqual(live);
  });

  // A slot the ring already holds was taken by this process, after the ring was made, so the
  // fill leaves it behind every slot it brings back, whatever place the transcript gives that
  // slot. The turn this process recorded is the one a viewer is watching for, and the bound
  // drops a filled turn before it.
  test("leaves a slot the ring holds behind the slots the fill brings back", () => {
    const { historyMessages } = AGENT_STREAM_LIMITS;
    const transcript = Array.from({ length: historyMessages }, (_, index) =>
      assistant(index + 1, [{ text: `turn ${index + 1}`, type: "text" }])
    );
    const { publisher } = harness();
    // The first turn's slot, recorded again under this process before the pass fills the ring.
    publisher.record(SUBJECT, assistant(1, [{ text: "turn 1 again", type: "text" }]), false);
    publisher.restore(transcript);
    publisher.record(
      SUBJECT,
      assistant(historyMessages + 1, [{ text: "the next turn", type: "text" }]),
      false
    );
    publisher.noteViewer();

    const kept = publisher.replay("s1").frames.map(textOf);
    expect(kept).toHaveLength(historyMessages);
    // The bound dropped the oldest filled turn, the second, and kept both of this process's own.
    expect(kept.slice(0, 3)).toEqual(["turn 1 again", "turn 3", "turn 4"]);
    expect(kept.at(-1)).toBe("the next turn");
  });

  test("of an empty transcript keeps nothing: the session replays as a fresh one does", () => {
    const fresh = harness();
    const resumed = harness();
    resumed.publisher.restore([]);
    for (const { publisher } of [fresh, resumed]) {
      publisher.noteViewer();
      publisher.record(SUBJECT, assistant(10, [{ text: "the first turn", type: "text" }]), false);
    }

    expect(resumed.publisher.replay("s1")).toEqual(fresh.publisher.replay("s1"));
    expect(resumed.published).toEqual(fresh.published);
  });
});

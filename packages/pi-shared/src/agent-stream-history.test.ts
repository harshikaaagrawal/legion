import { expect, test } from "bun:test";
import { createHash } from "node:crypto";
import {
  AGENT_STREAM_HISTORY_CURSOR_BYTES,
  AGENT_STREAM_HISTORY_PROBE,
  AGENT_STREAM_LIMITS,
  AGENT_STREAM_TRANSCRIPT_SEQ,
  AGENT_STREAM_TRUNCATION_SUFFIX,
  type AgentStreamFrame,
  type AgentStreamHistoryPage,
  isAgentStreamHistoryTie,
  parseAgentStreamHistoryRequest,
} from "@legion/contracts";
import { type AgentStreamHistoryRead, AgentStreamPublisher } from "./agent-stream";
import { HistoryFrames } from "./agent-stream-history";

const SESSION = "session";
const SUBJECT = "agentstream.session.frames";
const { historyBytes, historyMessages, partChars } = AGENT_STREAM_LIMITS;
const encoder = new TextEncoder();

interface AssistantMetadata {
  readonly role: "assistant";
  readonly timestamp: number;
}

interface AssistantMessage extends AssistantMetadata {
  readonly content: readonly { readonly text: string; readonly type: "text" }[];
}

const assistant = (timestamp: number, text: string): AssistantMessage => ({
  content: [{ text, type: "text" }],
  role: "assistant",
  timestamp,
});

function materializedHistory<M>(messages: Iterable<M>): AgentStreamHistoryRead<M> {
  return { messages, withMessageBodies: (use) => use(async (message) => message) };
}

const ids = (frames: readonly AgentStreamFrame[]): string[] =>
  frames.flatMap((frame) => (frame.kind === "message" ? [frame.message.id] : []));

function publisher(): AgentStreamPublisher {
  return new AgentStreamPublisher({ now: () => 1_000, publish: () => undefined });
}

/** A publisher that keeps every frame it puts on the wire. */
function recordingPublisher(): { published: AgentStreamFrame[]; stream: AgentStreamPublisher } {
  const published: AgentStreamFrame[] = [];
  const stream = new AgentStreamPublisher({
    now: () => 1_000,
    publish: (_subject, payload) => published.push(JSON.parse(payload)),
  });
  return { published, stream };
}

const user = (timestamp: number, text: string) => ({ content: text, role: "user", timestamp });

const messagesOf = (frames: readonly AgentStreamFrame[]) =>
  frames.flatMap((frame) => (frame.kind === "message" ? [frame.message] : []));

const tieOf = (key: string): string => createHash("sha256").update(key).digest("base64url");

async function older(
  stream: AgentStreamPublisher,
  before: string | null | undefined
): Promise<AgentStreamHistoryPage> {
  if (typeof before !== "string") throw new Error("Expected an earlier cursor");
  const page = await stream.history(SESSION, before);
  if (page === undefined) throw new Error("Expected a history page");
  expect(page.kind).toBe("history");
  expect(page.session_id).toBe(SESSION);
  expect(page.v).toBe(1);
  expect(encoder.encode(JSON.stringify(page.frames)).length).toBeLessThanOrEqual(historyBytes);
  expect(page.frames.length).toBeLessThanOrEqual(historyMessages);
  return page;
}

test("history control accepts only a bounded, nonempty cursor with the history type and version", () => {
  const request = { before: AGENT_STREAM_HISTORY_PROBE, type: "history", v: 1 } as const;
  expect(parseAgentStreamHistoryRequest(request)).toEqual(request);
  const max = { ...request, before: "é".repeat(AGENT_STREAM_HISTORY_CURSOR_BYTES / 2) };
  expect(parseAgentStreamHistoryRequest(max)).toEqual(max);
  expect(parseAgentStreamHistoryRequest({ ...max, before: `${max.before}x` })).toBeNull();
  expect(parseAgentStreamHistoryRequest({ ...request, before: "" })).toBeNull();
  expect(parseAgentStreamHistoryRequest({ ...request, v: 2 })).toBeNull();
  expect(parseAgentStreamHistoryRequest({ ...request, type: "replay" })).toBeNull();
  expect(parseAgentStreamHistoryRequest(null)).toBeNull();
});

test.each(["restore", "record"])(
  "a history page uses the replay's UTF-8 array budget and pages a byte cut without rereading the ring (%s)",
  async (fill) => {
    const stream = publisher();
    let reads = 0;
    stream.attachHistory(SESSION, {
      read: () => {
        reads += 1;
        return materializedHistory([]);
      },
    });
    const text = "界".repeat(partChars);
    const messages = Array.from({ length: 40 }, (_, index) => assistant(index + 1, text));
    if (fill === "restore") {
      stream.restore(messages);
    } else {
      for (const message of messages) stream.record(SUBJECT, message, false);
    }
    stream.noteViewer();

    const replay = stream.replay(SESSION);
    if (fill === "restore") {
      expect(replay.unwatchedThrough).toBeGreaterThan(0);
      expect(replay.unwatchedThrough).toBeLessThan(replay.frames[0]?.seq ?? 0);
    } else {
      expect(replay.unwatchedThrough).toBe(replay.frames.at(-1)?.seq);
    }
    const newest = ids(replay.frames);
    expect(newest.length).toBeLessThan(messages.length);
    expect(encoder.encode(JSON.stringify(replay.frames)).length).toBeLessThanOrEqual(historyBytes);
    const page = await older(stream, replay.earlier);
    expect(page.earlier).toBeString();
    // Filling one more frame would cross the cap; the same array still fits in UTF-16 units.
    const last = page.frames.at(-1);
    const full = JSON.stringify([...page.frames, last]);
    expect(full.length).toBeLessThan(historyBytes);
    expect(encoder.encode(full).length).toBeGreaterThan(historyBytes);

    let previous = page;
    const all = [...ids(page.frames), ...newest];
    while (previous.earlier !== undefined) {
      const next = await older(stream, previous.earlier);
      expect(next.earlier).not.toBe(previous.earlier);
      all.unshift(...ids(next.frames));
      previous = next;
    }
    expect(all).toEqual(messages.map((message) => `a${message.timestamp}`));
    expect(reads).toBe(0);
  }
);

test("the first watch of a replacement publisher can recover a turn it never recorded", async () => {
  const missed = assistant(3, "recorded while the previous publisher was unwatched");
  const previous = publisher();
  previous.attachHistory(SESSION, { read: () => undefined });
  previous.record(SUBJECT, missed, false);
  // The old publisher stopped without having sent its notice. Only the native transcript remains.
  expect(previous.replay(SESSION)).toEqual({ frames: [], session_id: SESSION, v: 1 });

  const published: unknown[] = [];
  const next = new AgentStreamPublisher({
    now: () => 2_000,
    publish: (_subject, payload) => published.push(JSON.parse(payload)),
  });
  const transcript = [assistant(1, "old"), assistant(2, "held"), missed];
  next.attachHistory(SESSION, { read: () => materializedHistory(transcript) }, () => true);
  next.noteViewer();
  next.publishState(SUBJECT);
  const replay = next.replay(SESSION);
  expect(replay.unwatchedThrough).toBeGreaterThan(0);
  expect(published).toEqual([{ kind: "replay-needed", seq: replay.unwatchedThrough, v: 1 }]);
  expect(replay.frames).toEqual([]);
  expect(ids((await older(next, replay.earlier)).frames)).toEqual(["a1", "a2", "a3"]);
});

test("frame arrays accept exactly the byte cap, including brackets and any replay tail", () => {
  const entry = { at: 1, key: "t:tool" };
  const frame = {
    kind: "tool-result",
    result: { at: 1, isError: false, output: "", toolCallId: "tool", toolName: "tool" },
    seq: 2,
    v: 1,
  } satisfies AgentStreamFrame;
  const commands = { commands: [], kind: "commands", seq: 3, v: 1 } satisfies AgentStreamFrame;
  for (const tail of [[], [commands]]) {
    const bytes = encoder.encode(JSON.stringify([frame, ...tail])).length;
    const exact = {
      ...frame,
      result: { ...frame.result, output: "x".repeat(historyBytes - bytes) },
    };
    const kept = new HistoryFrames(tail);
    expect(kept.tryAdd(entry, exact)).toBe(true);
    expect(kept.tryAdd(entry, frame)).toBe(false);
    expect(kept.cut).toBe(true);
    expect(kept.first).toBe(entry);
    expect(kept.finish()).toEqual([exact, ...tail]);

    const cut = new HistoryFrames(tail);
    const over = { ...exact, result: { ...exact.result, output: `${exact.result.output}x` } };
    expect(cut.tryAdd(entry, over)).toBe(false);
    expect(cut.first).toBeUndefined();
    expect(cut.finish()).toEqual(tail);
  }
});

test("equal timestamps cross the ring and page count cuts without missing or repeating an identity", async () => {
  // Assistant messages with a host's own ids, which the conversation order never moves, so each
  // keeps the shared stamp whatever order the ring records them in.
  const transcript = Array.from({ length: historyMessages * 2 + 9 }, (_, index) => ({
    content: [{ text: `output ${index}`, type: "text" }],
    role: "assistant",
    streamId: `response-${index}`,
    timestamp: 10,
  }));
  const initial = publisher();
  initial.attachHistory(SESSION, { read: () => materializedHistory(transcript) });
  initial.restore(transcript);
  initial.noteViewer();
  const live = publisher();
  live.attachHistory(SESSION, { read: () => materializedHistory(transcript) });
  for (const message of [...transcript].reverse()) live.record(SUBJECT, message, false);
  live.noteViewer();

  const replay = live.replay(SESSION);
  expect(replay.frames).toHaveLength(historyMessages);
  expect(ids(replay.frames)).toEqual(ids(initial.replay(SESSION).frames));
  const page = await older(live, replay.earlier);
  expect(page.frames).toHaveLength(historyMessages);
  const first = await older(live, page.earlier);
  expect(first.frames).toHaveLength(9);
  expect(first.earlier).toBeUndefined();
  const all = [...ids(first.frames), ...ids(page.frames), ...ids(replay.frames)];
  expect(all.toSorted()).toEqual(transcript.map(({ streamId }) => `a:${streamId}`).toSorted());
  expect(all).not.toEqual(all.toSorted((left, right) => left.localeCompare(right)));
  const ties = [...first.frames, ...page.frames, ...replay.frames].flatMap((frame) =>
    frame.kind === "message" ? [frame.message.historyTie] : []
  );
  expect(ties).toEqual(all.map((id) => createHash("sha256").update(`m:${id}`).digest("base64url")));
  expect(ties.every(isAgentStreamHistoryTie)).toBe(true);
  expect(ties).toEqual(ties.toSorted());
});

test("native stream IDs use a host's identity instead of its live or transcript clock", () => {
  const stream = publisher();
  const live = [
    { content: "repeat", role: "user", streamId: "row-1", timestamp: 2 },
    { ...assistant(3, "repeat"), streamId: "response-1" },
    { content: "repeat", role: "user", streamId: "row-2", timestamp: 4 },
    { ...assistant(5, "repeat"), streamId: "response-2" },
  ];
  const transcript = live.map((message) => ({ ...message, timestamp: message.timestamp + 10 }));
  stream.attachHistory(SESSION, { read: () => materializedHistory(transcript) });
  stream.noteViewer();
  for (const message of live) stream.record(SUBJECT, message, false);
  stream.restore(transcript);
  const initial = stream.replay(SESSION);
  const expected = ["u:row-1", "a:response-1", "u:row-2", "a:response-2"];
  expect(ids(initial.frames)).toEqual(expected);
  const times = initial.frames.flatMap((frame) =>
    frame.kind === "message" ? [frame.message.at] : []
  );
  expect(times).toEqual(live.map((message) => message.timestamp));
  const restarted = publisher();
  restarted.restore(transcript);
  restarted.noteViewer();
  expect(ids(restarted.replay(SESSION).frames)).toEqual(expected);
});

test("history prefers retained live content, fills from the transcript, and reaches the first frame", async () => {
  const stream = publisher();
  let reads = 0;
  let staleContentReads = 0;
  const bookend = assistant(3, "live version");
  const transcript = [
    assistant(1, "oldest"),
    assistant(2, "next"),
    {
      ...bookend,
      get content() {
        staleContentReads += 1;
        return [{ text: "stale transcript version", type: "text" }];
      },
    },
  ];
  stream.attachHistory(
    SESSION,
    {
      read: () => {
        reads += 1;
        return materializedHistory(transcript);
      },
    },
    () => true
  );
  stream.record(SUBJECT, bookend, false);
  for (let at = 4; at <= 14; at += 1) {
    stream.record(SUBJECT, assistant(at, "字".repeat(partChars)), false);
  }
  expect(await stream.history(SESSION, AGENT_STREAM_HISTORY_PROBE)).toBeUndefined();
  stream.noteViewer();
  expect(await older(stream, AGENT_STREAM_HISTORY_PROBE)).toEqual({
    frames: [],
    kind: "history",
    session_id: SESSION,
    v: 1,
  });
  const replay = stream.replay(SESSION);
  expect(reads).toBe(0);
  const page = await older(stream, replay.earlier);
  expect(ids(page.frames)).toEqual(["a1", "a2", "a3", "a4"]);
  expect(page.earlier).toBeUndefined();
  expect(page.frames[0]?.seq).toBe(AGENT_STREAM_TRANSCRIPT_SEQ);
  expect(page.frames[2]?.seq).toBeGreaterThan(AGENT_STREAM_TRANSCRIPT_SEQ);
  expect(page.frames[2]).toMatchObject({
    kind: "message",
    message: { parts: [{ text: "live version", type: "text" }] },
  });
  expect(reads).toBe(1);
  expect(staleContentReads).toBe(0);
});

test("an empty replay tail can page a single over-budget frame without losing older turns", async () => {
  const stream = publisher();
  stream.noteViewer();
  expect(stream.replay(SESSION)).not.toHaveProperty("earlier");
  expect(await stream.history(SESSION, AGENT_STREAM_HISTORY_PROBE)).toBeUndefined();
  stream.attachHistory(SESSION, { read: () => materializedHistory([]) });
  expect(stream.replay(SESSION).earlier).toBeNull();
  stream.record(SUBJECT, assistant(1, "before the large message"), false);
  stream.record(
    SUBJECT,
    {
      content: Array.from({ length: 12 }, () => ({ text: "字".repeat(partChars), type: "text" })),
      role: "assistant",
      timestamp: 2,
    },
    false
  );
  const replay = stream.replay(SESSION);
  expect(replay.frames).toEqual([]);
  const page = await older(stream, replay.earlier);
  expect(ids(page.frames)).toContain("a2");
  const large = page.frames.find((frame) => frame.kind === "message" && frame.message.id === "a2");
  expect(large?.kind === "message" && large.message.parts.at(-1)).toEqual({
    text: AGENT_STREAM_TRUNCATION_SUFFIX,
    type: "text",
  });
  const earlier = page.earlier === undefined ? [] : (await older(stream, page.earlier)).frames;
  expect(ids([...earlier, ...page.frames])).toEqual(["a1", "a2"]);
});

test("foreign, altered, missing-anchor, and reset cursors receive no answer", async () => {
  const stream = publisher();
  const transcript = Array.from({ length: historyMessages * 2 + 1 }, (_, index) =>
    assistant(index + 1, "turn")
  );
  const source = { read: () => materializedHistory(transcript) };
  stream.attachHistory(SESSION, source);
  stream.restore(transcript);
  stream.noteViewer();
  const replay = stream.replay(SESSION);
  const before = replay.earlier;
  if (typeof before !== "string") throw new Error("Expected an earlier cursor");
  expect(await stream.history("another-session", before)).toBeUndefined();
  const foreignReplay = stream.replay("another-session");
  expect(foreignReplay).not.toHaveProperty("earlier");
  expect(foreignReplay.frames[0]).toMatchObject({ kind: "message" });
  const foreignFrame = foreignReplay.frames[0];
  expect(foreignFrame?.kind === "message" && foreignFrame.message.historyTie).toBeUndefined();
  expect(await stream.history(SESSION, `${before}x`)).toBeUndefined();
  const other = publisher();
  other.attachHistory(SESSION, source);
  other.restore(transcript);
  other.noteViewer();
  expect(await other.history(SESSION, before)).toBeUndefined();

  // Changing only the signature's unused padding bits decodes to the same bytes, but must fail.
  const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
  const last = before.slice(-1);
  const alias = alphabet.charAt(alphabet.indexOf(last) + 1);
  expect(alias).not.toBe("");
  expect(await stream.history(SESSION, `${before.slice(0, -1)}${alias}`)).toBeUndefined();

  const page = await older(stream, before);
  expect(ids(page.frames).at(0)).toBe("a2");
  const stale = page.earlier;
  if (stale === undefined) throw new Error("Expected an earlier cursor");
  transcript.splice(1, 1);
  expect(await stream.history(SESSION, stale)).toBeUndefined();

  stream.resetConversation();
  stream.attachHistory(SESSION, source);
  expect(await stream.history(SESSION, before)).toBeUndefined();
  expect(stream.replay(SESSION).earlier).toBeNull();
});

test("indexed history reads bodies only until the page reaches its byte budget", async () => {
  const stream = publisher();
  const hydrated: number[] = [];
  const transcript: AgentStreamHistoryRead<AssistantMetadata, AssistantMessage> = {
    messages: Array.from({ length: historyMessages }, (_, index) => ({
      role: "assistant" as const,
      timestamp: index + 1,
    })),
    withMessageBodies: (use) =>
      use(async (raw) => {
        const at = raw.timestamp;
        hydrated.push(at);
        return assistant(at, "字".repeat(partChars));
      }),
  };
  stream.attachHistory(SESSION, { read: () => transcript }, () => true);
  stream.restore([assistant(historyMessages + 1, "live")]);
  stream.noteViewer();

  const page = await older(stream, stream.replay(SESSION).earlier);
  expect(page.frames.length).toBeGreaterThan(0);
  expect(page.earlier).toBeString();
  expect(hydrated).toHaveLength(page.frames.length + 1);
  expect(ids(page.frames).toReversed()).toEqual(hydrated.slice(0, -1).map((at) => `a${at}`));
  expect(page.frames.every((frame) => frame.seq === AGENT_STREAM_TRANSCRIPT_SEQ)).toBe(true);
});

test("a page whose bodies are being read cannot reply after the conversation is replaced", async () => {
  const stream = publisher();
  const reading = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const transcript: AgentStreamHistoryRead<AssistantMetadata, AssistantMessage> = {
    messages: [{ role: "assistant", timestamp: 1 }],
    withMessageBodies: (use) =>
      use(async () => {
        reading.resolve();
        await release.promise;
        return assistant(1, "old body");
      }),
  };
  const source = { read: () => transcript };
  stream.attachHistory(SESSION, source, () => true);
  stream.restore([assistant(2, "anchor")]);
  stream.noteViewer();
  const before = stream.replay(SESSION).earlier;
  if (typeof before !== "string") throw new Error("Expected an earlier cursor");

  const page = stream.history(SESSION, before);
  await reading.promise;
  stream.resetConversation();
  stream.attachHistory(SESSION, source, () => true);
  release.resolve();
  expect(await page).toBeUndefined();
});

/** Every frame the pages before `earlier` read, oldest first, following each page's cursor. */
async function pagedBefore(
  stream: AgentStreamPublisher,
  earlier: string | null | undefined
): Promise<AgentStreamFrame[]> {
  const read: AgentStreamFrame[] = [];
  for (let before = earlier; typeof before === "string"; ) {
    const page = await older(stream, before);
    read.unshift(...page.frames);
    before = page.earlier;
  }
  return read;
}

test("a follow-up recorded after later turns takes the position after the newest turn, keeps its id, and replays after them", () => {
  const { published, stream } = recordingPublisher();
  stream.attachHistory(SESSION, { read: () => materializedHistory([]) });
  stream.noteViewer();
  stream.record(SUBJECT, user(60, "the request"), false);
  stream.record(SUBJECT, assistant(100, "working on it"), false);
  stream.record(SUBJECT, assistant(150, "done"), false);
  // Oh My Pi stamps a follow-up when it is queued and writes it only when the run would end, and
  // the host hands it over twice, at its start and at its end.
  const followUp = user(65, "a follow-up queued during the run");
  stream.record(SUBJECT, followUp, true);
  stream.record(SUBJECT, followUp, false);
  stream.record(SUBJECT, user(66, "a second follow-up queued during the run"), false);
  // A message stamped after every turn already published keeps its own stamp.
  stream.record(SUBJECT, user(160, "a later message"), false);

  expect(
    messagesOf(published)
      .slice(3)
      .map(({ at, historyTie, id }) => ({ at, historyTie, id }))
  ).toEqual([
    { at: 151, historyTie: tieOf("m:u65"), id: "u65" },
    { at: 151, historyTie: tieOf("m:u65"), id: "u65" },
    { at: 152, historyTie: tieOf("m:u66"), id: "u66" },
    { at: 160, historyTie: tieOf("m:u160"), id: "u160" },
  ]);
  const replayed = messagesOf(stream.replay(SESSION).frames);
  expect(replayed.map(({ id }) => id)).toEqual(["u60", "a100", "a150", "u65", "u66", "u160"]);
  expect(replayed.map(({ at }) => at)).toEqual([60, 100, 150, 151, 152, 160]);
});

test("a restore seeds the newest turn, which outlives the ring, and a page from the transcript gives a moved message the position live gave it", async () => {
  const { published, stream } = recordingPublisher();
  const transcript: unknown[] = [
    user(60, "the request"),
    assistant(100, "working on it"),
    assistant(150, "done"),
  ];
  stream.attachHistory(SESSION, { read: () => materializedHistory(transcript) });
  stream.restore(transcript);
  stream.noteViewer();
  const write = (message: unknown) => {
    transcript.push(message);
    stream.record(SUBJECT, message, false);
  };
  write(user(65, "a follow-up queued during the run"));
  const later = Array.from({ length: historyMessages }, (_, index) =>
    assistant(200 + index, "a later turn")
  );
  for (const turn of later) write(turn);
  write(user(70, "a follow-up queued before the ring evicted every turn it follows"));

  const live = messagesOf(published);
  expect(live.find(({ id }) => id === "u65")?.at).toBe(151);
  expect(live.at(-1)).toMatchObject({ at: 200 + historyMessages, id: "u70" });
  const replay = stream.replay(SESSION);
  expect(ids(replay.frames)).not.toContain("u65");
  const all = messagesOf([...(await pagedBefore(stream, replay.earlier)), ...replay.frames]);
  expect(all.map(({ id }) => id)).toEqual([
    "u60",
    "a100",
    "a150",
    "u65",
    ...later.map(({ timestamp }) => `a${timestamp}`),
    "u70",
  ]);
  expect(all.find(({ id }) => id === "u65")?.at).toBe(151);
});

/** Every message and tool result a viewer reads, replay and pages, oldest first, by place. */
async function everyRecord(stream: AgentStreamPublisher): Promise<{ at: number; id: string }[]> {
  const replay = stream.replay(SESSION);
  return [...(await pagedBefore(stream, replay.earlier)), ...replay.frames].flatMap((frame) => {
    if (frame.kind === "message") return [{ at: frame.message.at, id: frame.message.id }];
    if (frame.kind === "tool-result") {
      return [{ at: frame.result.at, id: `t:${frame.result.toolCallId}` }];
    }
    return [];
  });
}

/** A compacted transcript: three turns behind the cut, then the follow-up the compaction kept
 *  from, which the run wrote after a150 and stamped when it was queued. */
function compacted(): { cut: number; transcript: unknown[] } {
  const transcript: unknown[] = [
    user(60, "the request"),
    assistant(100, "working on it"),
    assistant(150, "done"),
  ];
  const cut = transcript.length;
  transcript.push(user(120, "a follow-up queued during the run"));
  return { cut, transcript };
}

/** A publisher that restores the part of `transcript` after `cut`, as Oh My Pi restores its live
 *  context, and is handed the whole transcript to order it by once a viewer arrives. */
function restoredAfterCut(
  transcript: unknown[],
  cut: number,
  whole: () => Iterable<unknown> | undefined = () => transcript
): { published: AgentStreamFrame[]; stream: AgentStreamPublisher } {
  const { published, stream } = recordingPublisher();
  stream.attachHistory(SESSION, { read: () => materializedHistory(transcript) }, () => true);
  stream.restore(transcript.slice(cut), undefined, whole);
  return { published, stream };
}

test.each([
  ["a ring with room", 0],
  ["a full ring", historyMessages],
])(
  "a restore after a compaction's cut shows every written turn once, in the order the session wrote it, as a restart does (%s)",
  async (_ring, laterTurns) => {
    const { cut, transcript } = compacted();
    const { published, stream } = restoredAfterCut(transcript, cut);
    stream.noteViewer();
    const write = (message: unknown) => {
      transcript.push(message);
      stream.record(SUBJECT, message, false);
    };
    write(user(65, "a second follow-up queued during the run"));
    const later = Array.from({ length: laterTurns }, (_, index) =>
      assistant(200 + index, "a later turn")
    );
    for (const turn of later) write(turn);

    const expected = [
      { at: 60, id: "u60" },
      { at: 100, id: "a100" },
      { at: 150, id: "a150" },
      { at: 151, id: "u120" },
      { at: 152, id: "u65" },
      ...later.map(({ timestamp }) => ({ at: timestamp, id: `a${timestamp}` })),
    ];
    expect(await everyRecord(stream)).toEqual(expected);
    expect(messagesOf(published).map(({ at, id }) => ({ at, id }))).toEqual(expected.slice(4));
    // A process that takes the session up again restores from the same cut, to the same places.
    const restarted = restoredAfterCut(transcript, cut).stream;
    restarted.noteViewer();
    expect(await everyRecord(restarted)).toEqual(expected);
  }
);

test("a tool result behind the cut that sorts after the turn a restore moved stays readable", async () => {
  const { cut, transcript } = compacted();
  // A tool result written before the cut, stamped after the place the follow-up after it takes.
  transcript.splice(cut, 0, {
    content: [{ text: "output", type: "text" }],
    role: "toolResult",
    timestamp: 170,
    toolCallId: "call-1",
    toolName: "read",
  });
  const { stream } = restoredAfterCut(transcript, cut + 1);
  stream.noteViewer();
  const answer = assistant(200, "the answer");
  transcript.push(answer);
  stream.record(SUBJECT, answer, false);

  expect(await everyRecord(stream)).toEqual([
    { at: 60, id: "u60" },
    { at: 100, id: "a100" },
    { at: 150, id: "a150" },
    { at: 151, id: "u120" },
    { at: 170, id: "t:call-1" },
    { at: 200, id: "a200" },
  ]);
});

test("a restore after a compaction's cut while a viewer watches places the turns before anything shows them", async () => {
  const { cut, transcript } = compacted();
  const { published, stream } = recordingPublisher();
  stream.noteViewer();
  stream.attachHistory(SESSION, { read: () => materializedHistory(transcript) }, () => true);
  stream.restore(transcript.slice(cut), undefined, () => transcript);
  expect(stream.watched).toBe(true);
  const followUp = user(65, "a second follow-up queued during the run");
  transcript.push(followUp);
  stream.record(SUBJECT, followUp, false);

  expect(messagesOf(published).map(({ at, id }) => ({ at, id }))).toEqual([{ at: 152, id: "u65" }]);
  expect(await everyRecord(stream)).toEqual([
    { at: 60, id: "u60" },
    { at: 100, id: "a100" },
    { at: 150, id: "a150" },
    { at: 151, id: "u120" },
    { at: 152, id: "u65" },
  ]);
});

test("a viewer is armed only once the whole transcript can be read, and is never shown a place it would change", async () => {
  const { cut, transcript } = compacted();
  let readable = false;
  const { published, stream } = restoredAfterCut(transcript, cut, () =>
    readable ? transcript : undefined
  );
  stream.noteViewer();
  expect(stream.watched).toBe(false);
  expect(stream.replay(SESSION)).toEqual({ frames: [], session_id: SESSION, v: 1 });
  const followUp = user(65, "a second follow-up queued during the run");
  transcript.push(followUp);
  stream.record(SUBJECT, followUp, false);
  // The report of a person's `!command`, which the host never writes, keeps its own stamp and is
  // no turn a later message is placed after.
  stream.record(
    SUBJECT,
    { content: "ls\n\nThe command printed nothing.", role: "user", tag: "send", timestamp: 300 },
    false,
    "send",
    false
  );
  expect(published).toEqual([]);

  readable = true;
  stream.noteViewer();
  expect(stream.watched).toBe(true);
  const late = user(70, "a third follow-up queued during the run");
  transcript.push(late);
  stream.record(SUBJECT, late, false);
  expect(messagesOf(published).map(({ at, id }) => ({ at, id }))).toEqual([{ at: 153, id: "u70" }]);
  expect(await everyRecord(stream)).toEqual([
    { at: 60, id: "u60" },
    { at: 100, id: "a100" },
    { at: 150, id: "a150" },
    { at: 151, id: "u120" },
    { at: 152, id: "u65" },
    { at: 153, id: "u70" },
    { at: 300, id: "u300:send" },
  ]);

  // A branch move while the viewer watches, whose transcript cannot be read now, stops the stream
  // until a later watch can order it.
  readable = false;
  stream.resetConversation();
  stream.attachHistory(SESSION, { read: () => materializedHistory(transcript) }, () => true);
  stream.restore(transcript.slice(cut), undefined, () => (readable ? transcript : undefined));
  expect(stream.watched).toBe(false);
  expect(stream.replay(SESSION)).toEqual({ frames: [], session_id: SESSION, v: 1 });
  readable = true;
  stream.noteViewer();
  expect(await everyRecord(stream)).toEqual([
    { at: 60, id: "u60" },
    { at: 100, id: "a100" },
    { at: 150, id: "a150" },
    { at: 151, id: "u120" },
    { at: 152, id: "u65" },
    { at: 153, id: "u70" },
  ]);
});

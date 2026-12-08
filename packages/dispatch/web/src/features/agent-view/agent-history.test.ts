import { expect, test } from "bun:test";
import type { AgentStreamFrame } from "@legion/contracts";

import {
  acceptHistoryPage,
  acceptHistoryReplay,
  anchorPendingGap,
  beginHistoryPage,
  dueTopRead,
  EMPTY_HISTORY,
  finishHistoryProbe,
  historyTopControl,
  pauseHistory,
  rejectHistoryPage,
} from "./agent-history";
import { applyFrame, EMPTY_CONVERSATION } from "./conversation";

function turn(at: number, id = `t${at}`): Extract<AgentStreamFrame, { kind: "message" }> {
  return {
    kind: "message",
    message: { at, id, parts: [{ text: id, type: "text" }], role: "user", streaming: false },
    seq: at,
    v: 1,
  };
}

const empty = { conversation: EMPTY_CONVERSATION, history: EMPTY_HISTORY };

test.each([
  { boundary: undefined, earlier: null, frames: [], ids: ["t1"], name: "empty at the start" },
  {
    boundary: undefined,
    earlier: undefined,
    frames: [turn(4), turn(5, "t1")],
    ids: ["t4", "t1"],
    name: "overlapping by ID even if the turn sorts later",
  },
  {
    boundary: undefined,
    earlier: null,
    frames: [turn(4)],
    ids: ["t1", "t4"],
    name: "at the start",
  },
  {
    boundary: 3,
    earlier: undefined,
    frames: [turn(4)],
    ids: ["t4"],
    name: "from a replacement chain",
  },
])("a replay $name leaves no false gap", ({ frames, earlier, boundary, ids }) => {
  const initial = acceptHistoryReplay(empty, [turn(1)], null, 1, true, undefined);
  const paused = { ...initial, history: pauseHistory(initial) };
  const next = acceptHistoryReplay(paused, frames, earlier, 2, true, boundary);
  expect(next.history.gaps).toEqual([]);
  expect<readonly string[]>(next.conversation.messages.map(({ id }) => id)).toEqual(ids);
});

test("a changed ordering tie does not hide a retained turn's overlap by ID", () => {
  const held = turn(1);
  const initial = acceptHistoryReplay(
    empty,
    [{ ...held, message: { ...held.message, historyTie: "A".repeat(43) } }],
    null,
    1,
    true,
    undefined
  );
  const sameTime = turn(1, "same time");
  const next = acceptHistoryReplay(
    { ...initial, history: pauseHistory(initial) },
    [
      { ...sameTime, message: { ...sameTime.message, historyTie: "Q".repeat(43) } },
      { ...held, seq: 2 },
    ],
    "before same time",
    2,
    true,
    undefined
  );
  expect(next.history.gaps).toEqual([]);
  expect(next.conversation.messages.map(({ id }) => id)).toEqual(["same time", "t1"]);
});

test.each(
  [false, true].flatMap((kept) =>
    [false, true].flatMap((messages) =>
      [
        { cursor: "at the start", earlier: null },
        { cursor: "without a cursor", earlier: undefined },
        {
          cursor: messages ? "with a cursor" : "with the failed restore's tail cursor",
          earlier: messages ? "before t5" : "tail",
        },
      ].map(({ cursor, earlier }) => ({
        cursor,
        earlier,
        kept,
        messages,
        shape: `${messages ? "message" : "empty"} replay ${kept ? "with" : "without"} kept turns`,
      }))
    )
  )
)("$shape $cursor leaves only the missing boundary reachable", ({ earlier, kept, messages }) => {
  const initial = acceptHistoryReplay(
    empty,
    kept ? [turn(1), turn(2)] : [],
    null,
    1,
    true,
    undefined
  );
  const replayed = acceptHistoryReplay(
    { ...initial, history: pauseHistory(initial) },
    messages ? [turn(5)] : [],
    earlier,
    2,
    true,
    undefined
  );
  const conversation = applyFrame(replayed.conversation, turn(6));
  const history = anchorPendingGap(replayed.history, conversation);
  expect(conversation.messages.map(({ id }) => id)).toEqual([
    ...(kept ? ["t1", "t2"] : []),
    ...(messages ? ["t5"] : []),
    "t6",
  ]);

  if (kept && earlier !== null) {
    expect(history.gaps).toHaveLength(1);
    expect(history.gaps[0]).toMatchObject({
      kind: earlier === undefined ? "unavailable" : "gap",
      newer: { id: messages ? "t5" : "t6" },
      older: { id: "t2" },
    });
  } else {
    expect(history.gaps).toEqual([]);
  }

  if (typeof earlier === "string") {
    const cursor = kept ? history.gaps[0] : history.top;
    if (cursor?.kind !== "gap" && cursor?.kind !== "page") throw new Error("no page to load");
    expect(cursor.before).toBe(earlier);
    const read =
      cursor.kind === "gap" ? { cursor, kind: "gap" as const } : { cursor, kind: "top" as const };
    const filled = acceptHistoryPage(
      { conversation, history: beginHistoryPage(history, read) },
      read,
      [turn(1), turn(2), turn(3), turn(4), ...(messages ? [] : [turn(5)])],
      null,
      2
    );
    expect(filled.history.gaps).toEqual([]);
    expect(filled.conversation.messages.map(({ id }) => id)).toEqual([
      "t1",
      "t2",
      "t3",
      "t4",
      "t5",
      "t6",
    ]);
  } else {
    expect(history.top.kind).not.toBe("page");
  }
});

test.each([
  { frames: [], name: "no frames" },
  { frames: [{ commands: [], kind: "commands", seq: 3, v: 1 }], name: "only metadata" },
])("a cursorless replay with $name marks the gap before the next live turn", ({ frames }) => {
  const initial = acceptHistoryReplay(empty, [turn(1), turn(2)], null, 1, true, undefined);
  const paused = { ...initial, history: pauseHistory(initial) };
  const next = acceptHistoryReplay(paused, frames, undefined, 2, true, undefined);
  const repeated = acceptHistoryReplay(
    { ...next, history: pauseHistory(next) },
    frames,
    undefined,
    3,
    true,
    undefined
  );
  expect(repeated.history.gaps).toEqual([]);
  expect(repeated.conversation.messages.map(({ id }) => id)).toEqual(["t1", "t2"]);
  expect(anchorPendingGap(repeated.history, repeated.conversation).gaps).toEqual([]);

  const update = applyFrame(repeated.conversation, turn(4, "t2"));
  expect(anchorPendingGap(repeated.history, update).gaps).toEqual([]);
  const live = applyFrame(update, turn(5));
  expect(live.messages.map(({ id }) => id)).toEqual(["t1", "t2", "t5"]);
  expect(anchorPendingGap(repeated.history, live).gaps).toMatchObject([
    { kind: "unavailable", newer: { id: "t5" }, older: { id: "t2" } },
  ]);
});

test("a later replay repairs an empty replay's gap, and an earlier line walked before the end takes its cursor", () => {
  const initial = acceptHistoryReplay(empty, [turn(1)], "top", 1, true, undefined);
  const split = acceptHistoryReplay(initial, [turn(4)], "bridge", 2, true, undefined);
  const splitGap = split.history.gaps[0];
  if (splitGap?.kind !== "gap") throw new Error("expected a pageable gap");
  const paused = pauseHistory(split);
  // The end keeps the line, its turns and its cursor, drops the first turn the last connection
  // proved, and marks its walk as one made before the end.
  const pageable = paused.gaps[0];
  expect(pageable).toEqual({
    ...splitGap,
    beforeTurnId: undefined,
    walkedBeforeEnd: true,
  });
  expect(pageable).toMatchObject({ before: "bridge", kind: "gap" });
  // A cursorless replay gives no cursor to restart the walk at, so the line stays pageable.
  const next = acceptHistoryReplay(
    { ...split, history: paused },
    [],
    undefined,
    3,
    true,
    undefined
  );
  expect(next.history.gaps[0]).toBe(pageable);
  expect(next.history.gaps).toHaveLength(1);

  const live = { ...next, conversation: applyFrame(next.conversation, turn(8)) };
  const repaired = acceptHistoryReplay(live, [turn(7), turn(8)], "before t7", 4, true, undefined);
  expect(repaired.history.gaps).toHaveLength(2);
  // The first replay with a cursor restarts the walk made before the end there.
  const restarted = repaired.history.gaps[0];
  expect(restarted).toEqual({
    before: "before t7",
    beforeTurnId: "t7",
    error: false,
    kind: "gap",
    newer: pageable?.newer,
    older: pageable?.older,
    replayBefore: "before t7",
  });
  expect(repaired.history.gaps[1]).toMatchObject({
    before: "before t7",
    kind: "gap",
    newer: { id: "t7" },
    older: { id: "t4" },
  });
  expect(repaired.history.replayEarlier).toBe(paused.replayEarlier);

  // The next replay closes the hole after t4, and the restarted line keeps its walk.
  const closed = acceptHistoryReplay(
    repaired,
    [turn(4), turn(6), turn(7), turn(8)],
    null,
    5,
    true,
    undefined
  );
  expect(closed.history.gaps).toEqual([restarted]);
  expect(closed.conversation.messages.map(({ id }) => id)).toEqual(["t1", "t4", "t6", "t7", "t8"]);
});

test("an overlapping replay closes the gap left by an empty replay before any live turn", () => {
  const initial = acceptHistoryReplay(empty, [turn(1)], null, 1, true, undefined);
  const next = acceptHistoryReplay(
    { ...initial, history: pauseHistory(initial) },
    [],
    undefined,
    2,
    true,
    undefined
  );
  const closed = acceptHistoryReplay(next, [turn(4), turn(5, "t1")], null, 3, true, undefined);
  expect(closed.history.gaps).toEqual([]);
  expect(closed.conversation.messages.map(({ id }) => id)).toEqual(["t4", "t1"]);
});

test("a retimed replay closes the same gap whether it started pending or anchored", () => {
  const initial = acceptHistoryReplay(empty, [turn(1)], null, 1, true, undefined);
  const paused = { ...initial, history: pauseHistory(initial) };
  const pending = acceptHistoryReplay(paused, [], undefined, 2, true, undefined);
  const withLive = { ...pending, conversation: applyFrame(pending.conversation, turn(5)) };
  const anchored = acceptHistoryReplay(paused, [turn(5)], undefined, 2, true, undefined);
  const visible = [{ kind: "unavailable", older: { id: "t1" }, newer: { id: "t5" } }];
  expect(anchorPendingGap(withLive.history, withLive.conversation).gaps).toMatchObject(visible);
  expect(anchored.history.gaps).toMatchObject(visible);

  for (const previous of [withLive, anchored]) {
    const closed = acceptHistoryReplay(
      { ...previous, history: pauseHistory(previous) },
      [turn(2), turn(6, "t1")],
      undefined,
      3,
      true,
      undefined
    );
    expect(closed.history.gaps).toEqual([]);
    expect(closed.conversation.messages.map(({ id }) => id)).toEqual(["t2", "t5", "t1"]);
  }
});

test("a fetched turn does not anchor the gap before the next streamed turn", () => {
  const initial = acceptHistoryReplay(empty, [turn(2)], "top", 1, true, undefined);
  const pending = acceptHistoryReplay(initial, [], "tail", 2, true, undefined);
  const top = pending.history.top;
  if (top.kind !== "page") throw new Error("no top page to load");
  const paged = acceptHistoryPage(
    pending,
    { cursor: top, kind: "top" },
    [turn(1), turn(4)],
    null,
    2
  );
  expect(anchorPendingGap(paged.history, paged.conversation).gaps).toEqual([]);
  const live = applyFrame(paged.conversation, turn(5));
  expect(anchorPendingGap(paged.history, live).gaps).toMatchObject([
    { before: "tail", kind: "gap", newer: { id: "t5" }, older: { id: "t2" } },
  ]);
});

test("a cursorless replay leaves an earlier pageable gap's cursor intact", () => {
  const initial = acceptHistoryReplay(empty, [turn(1)], "top", 1, true, undefined);
  const split = acceptHistoryReplay(initial, [turn(4)], "bridge", 2, true, undefined);
  const firstGap = split.history.gaps[0];
  if (firstGap?.kind !== "gap") throw new Error("expected a pageable gap");
  const paging = {
    ...split,
    history: beginHistoryPage(split.history, { cursor: firstGap, kind: "gap" }),
  };
  const next = acceptHistoryReplay(
    { ...paging, history: pauseHistory(paging) },
    [turn(8)],
    undefined,
    3,
    true,
    undefined
  );
  expect(next.history.loadingGap).toBeUndefined();
  // The end keeps each cursor and drops the first turn the last connection proved after it; a
  // cursorless replay gives no cursor to restart the line's walk at, so the line keeps its own.
  expect(next.history.top).toEqual({
    before: "top",
    beforeTurnId: undefined,
    kind: "page",
    replay: 1,
  });
  const pausedGap = next.history.gaps[0];
  expect(pausedGap).toEqual({ ...firstGap, beforeTurnId: undefined, walkedBeforeEnd: true });
  expect(next.history.gaps[1]).toMatchObject({
    kind: "unavailable",
    newer: { id: "t8" },
    older: { id: "t4" },
  });

  if (pausedGap?.kind !== "gap") throw new Error("expected the pageable gap to stay");
  const read = { cursor: pausedGap, kind: "gap" } as const;
  const resumed = { ...next, history: beginHistoryPage(next.history, read) };
  const partial = acceptHistoryPage(resumed, read, [turn(3)], "next bridge page", 3);
  expect(partial.history.gaps[0]).toMatchObject({
    before: "next bridge page",
    newer: { id: "t3" },
  });
  expect(partial.history.gaps[1]).toBe(next.history.gaps[1]);
  expect(partial.history.pages).toBe(1);
  expect(partial.conversation.messages.map(({ id }) => id)).toEqual(["t1", "t3", "t4", "t8"]);
});

test("a gap no-answer can resubscribe on retry without borrowing its cursor for the top", () => {
  const initial = acceptHistoryReplay(empty, [turn(1)], null, 1, true, undefined);
  const split = acceptHistoryReplay(initial, [turn(7)], "bridge", 2, true, undefined);
  const gap = split.history.gaps[0];
  if (gap?.kind !== "gap") throw new Error("expected a pageable gap");
  const failure = rejectHistoryPage(split.history, { cursor: gap, kind: "gap" }, true, 2);
  expect(failure.resubscribe).toBe(false);
  expect(failure.history.top).toBe(split.history.top);
  const retry = failure.history.gaps[0];
  if (retry?.kind !== "gap") throw new Error("expected a retryable gap");
  expect(retry.error).toBe(true);
  const expired = rejectHistoryPage(failure.history, { cursor: retry, kind: "gap" }, true, 2);
  expect(expired.resubscribe).toBe(true);
  const replayed = acceptHistoryReplay(
    { ...split, history: expired.history },
    [turn(7)],
    "fresh bridge",
    3,
    true,
    undefined
  );
  expect(replayed.history.replayEarlier).toBe(split.history.replayEarlier);
  expect(replayed.history.gaps[0]).toMatchObject({ before: "fresh bridge", error: false });
  expect(replayed.history.top).toBe(split.history.top);
});

test("an empty replay restarts an expired inline walk without moving a working one", () => {
  const initial = acceptHistoryReplay(empty, [turn(1)], null, 1, true, undefined);
  const split = acceptHistoryReplay(initial, [turn(4)], "before t4", 2, true, undefined);
  const first = split.history.gaps[0];
  if (first?.kind !== "gap") throw new Error("expected the first gap");
  const partial = acceptHistoryPage(
    split,
    { cursor: first, kind: "gap" },
    [turn(3)],
    "before t3",
    2
  );
  const working = partial.history.gaps[0];
  const later = acceptHistoryReplay(partial, [turn(7)], "before t7", 3, true, undefined);
  const second = later.history.gaps[1];
  if (second?.kind !== "gap") throw new Error("expected the second gap");
  const failure = rejectHistoryPage(later.history, { cursor: second, kind: "gap" }, true, 3);
  const retry = failure.history.gaps[1];
  if (retry?.kind !== "gap") throw new Error("expected a retryable gap");
  const expired = rejectHistoryPage(failure.history, { cursor: retry, kind: "gap" }, true, 3);
  expect(expired.resubscribe).toBe(true);

  const replayed = acceptHistoryReplay(
    { ...later, history: expired.history },
    [],
    "restored tail",
    4,
    true,
    undefined
  );
  expect(replayed.history.top).toBe(initial.history.top);
  expect(replayed.history.gaps[0]).toBe(working);
  const restored = replayed.history.gaps[1];
  if (restored?.kind !== "gap") throw new Error("expected a restored gap");
  expect(restored).toMatchObject({ before: "restored tail", error: false, newer: { id: "t7" } });

  const duplicate = acceptHistoryPage(
    replayed,
    { cursor: restored, kind: "gap" },
    [turn(7)],
    "before t7 on the restarted host",
    4
  );
  expect(duplicate.conversation.messages).toBe(replayed.conversation.messages);
  const next = duplicate.history.gaps[1];
  if (next?.kind !== "gap") throw new Error("expected a gap after the duplicate-only page");
  expect(next).toMatchObject({
    before: "before t7 on the restarted host",
    error: false,
    newer: { id: "t7" },
  });
  const filled = acceptHistoryPage(
    duplicate,
    { cursor: next, kind: "gap" },
    [turn(4), turn(5), turn(6)],
    "before t4 on the restarted host",
    4
  );
  const live = applyFrame(filled.conversation, turn(8));
  expect(live.messages.map(({ id }) => id)).toEqual(["t1", "t3", "t4", "t5", "t6", "t7", "t8"]);
  expect(anchorPendingGap(filled.history, live).gaps).toEqual([working]);
});

test.each([
  { earlier: null, name: "at the start" },
  { earlier: "before t1", name: "with a new cursor" },
])("the first nonempty replay $name replaces a provisional top", ({ earlier }) => {
  const vacant = acceptHistoryReplay(empty, [], "tail", 1, true, undefined);
  const { top } = vacant.history;
  if (top.kind !== "page") throw new Error("expected a provisional top");
  const failure = rejectHistoryPage(vacant.history, { cursor: top, kind: "top" }, true, 1);
  expect(failure.history.top).toMatchObject({ before: "tail", kind: "error" });
  for (const history of [vacant.history, failure.history]) {
    const filled = acceptHistoryReplay(
      { ...vacant, history },
      [turn(1), turn(2)],
      earlier,
      2,
      true,
      undefined
    );
    expect(filled.conversation.messages.map(({ id }) => id)).toEqual(["t1", "t2"]);
    expect(filled.history.gaps).toEqual([]);
    expect(filled.history.top).toEqual(
      earlier === null
        ? { kind: "start" }
        : { before: earlier, beforeTurnId: "t1", kind: "page", replay: 2 }
    );
  }
});

test("a replay reaching the first turn retires an established top", () => {
  const initial = acceptHistoryReplay(empty, [turn(3), turn(4)], "before t3", 1, true, undefined);
  const full = acceptHistoryReplay(
    initial,
    [turn(1), turn(2), turn(3), turn(4)],
    null,
    2,
    true,
    undefined
  );
  expect(full.conversation.messages.map(({ id }) => id)).toEqual(["t1", "t2", "t3", "t4"]);
  expect(full.history.top).toEqual({ kind: "start" });
});

test.each([
  { earlier: undefined, name: "at the start" },
  { earlier: "new before t3", name: "with more pages" },
])("a duplicate-only top page $name follows the host's continuation", ({ earlier }) => {
  const initial = acceptHistoryReplay(
    empty,
    [turn(3), turn(4)],
    "old before t3",
    1,
    true,
    undefined
  );
  const restored = acceptHistoryReplay(initial, [], "restored tail", 2, true, undefined);
  const { top } = restored.history;
  if (top.kind !== "page") throw new Error("expected the original top");
  expect(top.before).toBe("old before t3");
  const failed = rejectHistoryPage(restored.history, { cursor: top, kind: "top" }, true, 2).history;
  const retry = failed.top;
  if (retry.kind !== "error") throw new Error("expected a retryable top");
  expect(retry.before).toBe("restored tail");

  const duplicates = acceptHistoryPage(
    { ...restored, history: failed },
    { cursor: retry, kind: "top" },
    [turn(3), turn(4)],
    earlier,
    2
  );
  expect(duplicates.conversation.messages).toBe(restored.conversation.messages);
  const live = applyFrame(duplicates.conversation, turn(5));
  expect(anchorPendingGap(duplicates.history, live).gaps).toEqual([]);
  if (earlier === undefined) {
    expect(historyTopControl(duplicates.history)).toBeUndefined();
    return;
  }

  // The host's cursor moved older, so the press reads on without an error. Reading on is the
  // press's state, not the top's: a press of the top reads on, whatever cursor it reads, until a
  // page adds a turn, a read fails, the session's first record is reached, or a page gives back a
  // cursor the press has read. So the top takes the continuation as a plain page, and the press
  // owes the read of it.
  const next = dueTopRead(duplicates.history);
  if (next === undefined) throw new Error("expected the press to read on at the continuation");
  const continuation = { before: earlier, beforeTurnId: "t3", kind: "page", replay: 2 } as const;
  expect(duplicates.history.top).toEqual(continuation);
  expect(next).toEqual({ cursor: continuation, kind: "top" });
  expect(historyTopControl(duplicates.history)).toMatchObject({ error: false });
  const filled = acceptHistoryPage(duplicates, next, [turn(1), turn(2)], undefined, 2);
  expect(filled.conversation.messages.map(({ id }) => id)).toEqual(["t1", "t2", "t3", "t4"]);
  expect(filled.history.top).toEqual({ kind: "start" });
});

test("a repeated empty replay does not rewind a walk that has started recovering the tail", () => {
  const initial = acceptHistoryReplay(
    empty,
    [turn(3), turn(4)],
    "old before t3",
    1,
    true,
    undefined
  );
  const restored = acceptHistoryReplay(initial, [], "restored tail", 2, true, undefined);
  const { top } = restored.history;
  if (top.kind !== "page") throw new Error("expected the original top");
  const failed = rejectHistoryPage(restored.history, { cursor: top, kind: "top" }, true, 2).history;
  const retry = failed.top;
  if (retry.kind !== "error") throw new Error("expected a retryable top");
  const partial = acceptHistoryPage(
    { ...restored, history: failed },
    { cursor: retry, kind: "top" },
    [turn(5), turn(6)],
    "before t5",
    2
  );
  const repeated = acceptHistoryReplay(partial, [], "restored tail", 3, true, undefined);
  const next = repeated.history.top;
  if (next.kind !== "page") throw new Error("expected the next top page");
  expect(next.before).toBe("before t5");
  const filled = acceptHistoryPage(
    repeated,
    { cursor: next, kind: "top" },
    [turn(1), turn(2), turn(3), turn(4)],
    undefined,
    3
  );
  const live = applyFrame(filled.conversation, turn(7));
  expect(live.messages.map(({ id }) => id)).toEqual(["t1", "t2", "t3", "t4", "t5", "t6", "t7"]);
  expect(anchorPendingGap(filled.history, live).gaps).toEqual([]);
});

test("the top distinguishes unsupported, probing, retrying, loading and the start", () => {
  const replayed = acceptHistoryReplay(empty, [], undefined, 1, true, undefined);
  expect(replayed.history.top).toEqual({ kind: "probe", previous: "unknown" });
  const unsupported = finishHistoryProbe(replayed.history, false);
  expect(unsupported.top).toEqual({ kind: "unsupported" });
  const available = acceptHistoryReplay(
    { ...replayed, history: unsupported },
    [turn(2)],
    "before t2",
    2,
    true,
    undefined
  );
  const { top } = available.history;
  if (top.kind !== "page") throw new Error("expected a pageable top");
  const read = { cursor: top, kind: "top" } as const;
  const paging = { ...available, history: beginHistoryPage(available.history, read) };
  expect(paging.history.top).toEqual({ kind: "loading", page: top });
  // The end stops the read, and the page drops the first turn the last connection proved.
  expect(pauseHistory(paging).top).toEqual({
    before: "before t2",
    beforeTurnId: undefined,
    kind: "page",
    replay: 2,
  });

  const failure = rejectHistoryPage(available.history, read, false, 2);
  expect(failure.resubscribe).toBe(false);
  expect(failure.history.top).toEqual({
    before: "before t2",
    beforeTurnId: "t2",
    kind: "error",
    replay: 2,
  });
  const next = acceptHistoryPage(paging, read, [turn(1)], undefined, 2);
  expect(next.history.top).toEqual({ kind: "start" });
  expect(next.conversation.historyMessages).toEqual(new Set(["t1"]));
});

test("an interrupted top retry returns to a plain page and a new failure shows an error", () => {
  const initial = acceptHistoryReplay(empty, [turn(2)], "before t2", 1, true, undefined);
  const { top } = initial.history;
  if (top.kind !== "page") throw new Error("expected a pageable top");
  const failure = rejectHistoryPage(initial.history, { cursor: top, kind: "top" }, false, 1);
  const failed = failure.history.top;
  if (failed.kind !== "error") throw new Error("expected a top page error");
  const retry = {
    ...initial,
    history: beginHistoryPage(failure.history, { cursor: failed, kind: "top" }),
  };
  const paused = pauseHistory(retry);
  // The end drops the first turn the last connection proved after the cursor.
  const plain = { before: "before t2", beforeTurnId: undefined, kind: "page", replay: 1 } as const;
  expect(paused.top).toEqual(plain);
  const replayed = acceptHistoryReplay(
    { ...retry, history: paused },
    [turn(2)],
    "before t2",
    2,
    true,
    undefined
  );
  const retried = replayed.history.top;
  expect(retried).toEqual(plain);
  if (retried.kind !== "page") throw new Error("expected a pageable top");
  const rejected = rejectHistoryPage(replayed.history, { cursor: retried, kind: "top" }, false, 2);
  expect(rejected.history.top).toEqual({
    before: "before t2",
    beforeTurnId: undefined,
    kind: "error",
    replay: 2,
  });
});

function liveBeforeFirstReplay(...turns: number[]) {
  const conversation = turns.reduce((held, at) => applyFrame(held, turn(at)), EMPTY_CONVERSATION);
  return { conversation, history: pauseHistory({ ...empty, conversation }) };
}

function readAtTop(history: typeof EMPTY_HISTORY) {
  const control = historyTopControl(history);
  if (control?.kind !== "page") throw new Error("expected a pageable top");
  return control.read;
}

function firstPageableGap(history: typeof EMPTY_HISTORY) {
  const gap = history.gaps[0];
  if (gap?.kind !== "gap") throw new Error("expected a pageable gap");
  return gap;
}

test("the unknown top and inline notice share the partial walk and its retries", () => {
  const live = liveBeforeFirstReplay(2, 3);
  expect(historyTopControl(live.history, true)).toEqual({ disabled: true, kind: "waiting" });
  const split = acceptHistoryReplay(live, [turn(6), turn(7)], "bridge", 1, true, undefined);
  const gap = firstPageableGap(split.history);
  const read = readAtTop(split.history);
  expect(read).toEqual({ cursor: gap, kind: "gap" });
  const loading = beginHistoryPage(split.history, read);
  expect(loading.loadingGap).toBe(gap);

  const transient = rejectHistoryPage(split.history, read, false, 1);
  expect(transient.resubscribe).toBe(false);
  expect(historyTopControl(transient.history)).toMatchObject({ error: true });
  const retry = readAtTop(transient.history);
  expect(retry.cursor).toBe(firstPageableGap(transient.history));
  expect(retry.cursor.before).toBe("bridge");
  const expired = rejectHistoryPage(transient.history, retry, true, 1);
  expect(expired.resubscribe).toBe(true);

  const replayed = acceptHistoryReplay(
    { ...split, history: expired.history },
    [turn(6), turn(7)],
    "fresh bridge",
    2,
    true,
    undefined
  );
  const fresh = readAtTop(replayed.history);
  expect(fresh.cursor.before).toBe("fresh bridge");
  expect(historyTopControl(replayed.history)).toMatchObject({ error: false });
  const partial = acceptHistoryPage(replayed, fresh, [turn(5)], "before t5", 2);
  const next = readAtTop(partial.history);
  expect(next.cursor).toBe(firstPageableGap(partial.history));
  expect(next.cursor).toMatchObject({ before: "before t5", newer: { id: "t5" } });
  const joined = acceptHistoryPage(partial, next, [turn(3), turn(4)], "before t3", 2);
  expect(joined.history.gaps).toEqual([]);
  const older = readAtTop(joined.history);
  expect(older.kind).toBe("top");
  expect(older.cursor.before).toBe("before t3");
  const complete = acceptHistoryPage(joined, older, [turn(1), turn(2)], undefined, 2);
  expect(complete.conversation.messages.map(({ id }) => id)).toEqual([
    "t1",
    "t2",
    "t3",
    "t4",
    "t5",
    "t6",
    "t7",
  ]);
  expect(historyTopControl(complete.history)).toBeUndefined();
});

test("closing the oldest gap keeps its continuation even when a later gap remains", () => {
  const first = acceptHistoryReplay(
    liveBeforeFirstReplay(2, 3),
    [turn(5), turn(6)],
    "before t5",
    1,
    true,
    undefined
  );
  const second = acceptHistoryReplay(first, [turn(8)], "before t8", 2, true, undefined);
  const read = readAtTop(second.history);
  expect(read.cursor).toBe(firstPageableGap(second.history));
  const joined = acceptHistoryPage(second, read, [turn(3), turn(4)], "before t3", 2);
  expect(joined.history.gaps).toEqual([second.history.gaps[1]]);
  expect(readAtTop(joined.history).cursor.before).toBe("before t3");
});

test("a failed restore can give the established top and an inline gap the same cursor", () => {
  const initial = acceptHistoryReplay(empty, [turn(3)], "before t3", 1, true, undefined);
  const split = acceptHistoryReplay(initial, [turn(6)], "before t6", 2, true, undefined);
  const cursor = firstPageableGap(split.history);
  const topFailed = rejectHistoryPage(split.history, readAtTop(split.history), true, 2);
  const gapFailed = rejectHistoryPage(topFailed.history, { cursor, kind: "gap" }, true, 2);
  const restored = acceptHistoryReplay(
    { ...split, history: gapFailed.history },
    [],
    "fresh tail",
    3,
    true,
    undefined
  );
  const gap = restored.history.gaps[0];
  if (gap?.kind !== "gap") throw new Error("expected a restored gap");
  expect(gap.before).toBe("fresh tail");
  expect(readAtTop(restored.history).cursor.before).toBe(gap.before);
  const partial = acceptHistoryPage(restored, { cursor: gap, kind: "gap" }, [turn(5)], "next", 3);
  expect(readAtTop(partial.history).cursor.before).toBe("next");
  expect(partial.history.gaps[0]).toMatchObject({ before: "next", newer: { id: "t5" } });
  const complete = acceptHistoryPage(
    partial,
    readAtTop(partial.history),
    [turn(1), turn(2), turn(3), turn(4)],
    undefined,
    3
  );
  expect(complete.history.gaps).toEqual([]);
  expect(historyTopControl(complete.history)).toBeUndefined();
});

test.each([true, false])("a borrowed cursor reaches a proven start (page: %s)", (page) => {
  const split = acceptHistoryReplay(
    liveBeforeFirstReplay(1),
    [turn(3), turn(4)],
    "before t3",
    1,
    true,
    undefined
  );
  const before = readAtTop(split.history);
  const complete = page
    ? acceptHistoryPage(split, before, [turn(1), turn(2)], undefined, 1)
    : acceptHistoryReplay(split, [turn(1), turn(2), turn(3), turn(4)], null, 2, true, undefined);
  expect(complete.history.top).toEqual({ kind: "start" });
  expect(complete.history.gaps).toEqual([]);
  expect(historyTopControl(complete.history)).toBeUndefined();
});

test.each([true, false])("an empty replay can start the top walk (live anchors: %s)", (live) => {
  const restored = acceptHistoryReplay(liveBeforeFirstReplay(3), [], "tail", 1, true, undefined);
  expect(restored.history.gaps).toEqual([]);
  const read = readAtTop(restored.history);
  expect(read.kind).toBe("pending");
  const loading = beginHistoryPage(restored.history, read);
  const conversation = live ? applyFrame(restored.conversation, turn(6)) : restored.conversation;
  const partial = acceptHistoryPage(
    { conversation, history: anchorPendingGap(loading, conversation) },
    read,
    [turn(5)],
    "before t5",
    1
  );
  const next = readAtTop(partial.history);
  expect(next.cursor).toBe(firstPageableGap(partial.history));
  expect(next.cursor).toMatchObject({ before: "before t5", newer: { id: "t5" } });
  const complete = acceptHistoryPage(
    partial,
    next,
    [turn(1), turn(2), turn(3), turn(4)],
    undefined,
    1
  );
  expect(complete.conversation.messages.map(({ id }) => id)).toEqual([
    "t1",
    "t2",
    "t3",
    "t4",
    "t5",
    ...(live ? ["t6"] : []),
  ]);
  expect(complete.history.gaps).toEqual([]);
  expect(historyTopControl(complete.history)).toBeUndefined();
});

test("the replacement top cursor marks a newer tail page and still reaches the start", () => {
  const turns = (first: number, last: number) =>
    Array.from({ length: last - first + 1 }, (_, index) => turn(first + index));
  const initial = acceptHistoryReplay(empty, turns(11, 60), "old before t11", 1, true, undefined);
  const restored = acceptHistoryReplay(initial, [], "restarted tail", 2, true, undefined);
  const expired = rejectHistoryPage(restored.history, readAtTop(restored.history), true, 2);
  expect(expired.resubscribe).toBe(false);
  const retry = readAtTop(expired.history);
  expect(retry).toMatchObject({ cursor: { before: "restarted tail" }, kind: "top" });

  const tail = acceptHistoryPage(
    { ...restored, history: expired.history },
    retry,
    turns(81, 130),
    "before t81",
    2
  );
  const gap = firstPageableGap(tail.history);
  expect(tail.history.gaps).toHaveLength(1);
  expect(gap).toMatchObject({
    before: "before t81",
    error: false,
    newer: { id: "t81" },
    older: { id: "t60" },
  });
  expect(tail.history.pendingGap).toBeUndefined();
  expect(tail.conversation.messages.map(({ id }) => id)).toEqual(
    [...turns(11, 60), ...turns(81, 130)].map(({ message }) => message.id)
  );

  const bridged = acceptHistoryPage(
    tail,
    { cursor: gap, kind: "gap" },
    turns(31, 80),
    "before t31",
    2
  );
  expect(bridged.history.gaps).toEqual([]);
  const top = readAtTop(bridged.history);
  expect(top.cursor.before).toBe("before t31");
  const complete = acceptHistoryPage(bridged, top, turns(1, 30), undefined, 2);
  expect(complete.conversation.messages.map(({ id }) => id)).toEqual(
    turns(1, 130).map(({ message }) => message.id)
  );
  expect(historyTopControl(complete.history)).toBeUndefined();
});

test("a line walked before a host restart takes the refreshed replay's cursor, and the top walk that reads it closes the line", () => {
  const initial = acceptHistoryReplay(empty, [turn(2)], "old before t2", 1, true, undefined);
  const split = acceptHistoryReplay(
    { ...initial, history: pauseHistory(initial, true) },
    [turn(3)],
    "old before t3",
    2,
    true,
    undefined
  );
  // The host restarts with the view open. The first top press finds its cursor has expired.
  const expired = rejectHistoryPage(split.history, readAtTop(split.history), true, 2);
  expect(expired.resubscribe).toBe(true);
  const waiting = { ...split, history: expired.history };
  const replayed = acceptHistoryReplay(
    { ...waiting, history: pauseHistory(waiting) },
    [],
    "new tail",
    3,
    true,
    undefined
  );
  // The line's walk was made before the end, on the previous host's cursor: the replay restarts
  // it at its own cursor.
  const restarted = firstPageableGap(replayed.history);
  expect(restarted).toMatchObject({
    before: "new tail",
    error: false,
    newer: { id: "t3" },
    older: { id: "t2" },
    replayBefore: "new tail",
  });
  expect(restarted.walkedBeforeEnd).toBeUndefined();
  const tail = readAtTop(replayed.history);
  expect(tail).toMatchObject({ cursor: { before: "new tail" }, kind: "top" });

  // A top read of the cursor the line shares moves the line on with it, with no error.
  const lowerOnly = acceptHistoryPage(replayed, tail, [turn(2)], "new before t2", 3);
  expect(firstPageableGap(lowerOnly.history)).toMatchObject({
    before: "new before t2",
    error: false,
  });

  const duplicate = acceptHistoryPage(replayed, tail, [turn(3)], "new before t3", 3);
  expect(duplicate.conversation.messages).toBe(replayed.conversation.messages);
  expect(duplicate.history.gaps).toMatchObject([{ newer: { id: "t3" }, older: { id: "t2" } }]);
  const next = readAtTop(duplicate.history);
  expect(next).toMatchObject({ cursor: { before: "new before t3", kind: "page" }, kind: "top" });
  expect(dueTopRead(duplicate.history)).toEqual(next);

  const joined = acceptHistoryPage(duplicate, next, [turn(2)], "new before t2", 3);
  expect(joined.conversation.messages).toBe(duplicate.conversation.messages);
  expect(joined.history.gaps).toEqual([]);
});

test("an inline tail advances past its older turn without claiming upper continuity", () => {
  const initial = acceptHistoryReplay(empty, [turn(1), turn(2)], null, 1, true, undefined);
  const pending = acceptHistoryReplay(initial, [], "before t3", 2, true, undefined);
  const conversation = applyFrame(pending.conversation, turn(3));
  const history = anchorPendingGap(pending.history, conversation);
  const gap = firstPageableGap(history);
  expect(gap.beforeTurnId).toBeUndefined();

  const lowerOnly = acceptHistoryPage(
    { conversation, history },
    { cursor: gap, kind: "gap" },
    [turn(2)],
    "before t2",
    2
  );
  expect(lowerOnly.history.gaps).toMatchObject([
    {
      before: "before t2",
      beforeTurnId: "t2",
      error: false,
      kind: "gap",
      newer: gap.newer,
      older: gap.older,
    },
  ]);
});

test("a refreshed inline walk preserves gaps when its tail page is newer than both", () => {
  const initial = acceptHistoryReplay(
    empty,
    [turn(1), turn(2), turn(3), turn(4)],
    null,
    1,
    true,
    undefined
  );
  const first = acceptHistoryReplay(initial, [turn(7), turn(8)], "before t7", 2, true, undefined);
  const second = acceptHistoryReplay(first, [turn(11), turn(12)], "before t11", 3, true, undefined);
  const olderGap = firstPageableGap(first.history);
  const secondGap = second.history.gaps[1];
  if (secondGap?.kind !== "gap") throw new Error("expected a second gap");
  const failure = rejectHistoryPage(second.history, { cursor: secondGap, kind: "gap" }, false, 3);
  const restored = acceptHistoryReplay(
    { ...second, history: failure.history },
    [],
    "restarted tail",
    4,
    true,
    undefined
  );
  const restart = restored.history.gaps[1];
  if (restart?.kind !== "gap") throw new Error("expected the refreshed gap");
  expect(restart.before).toBe("restarted tail");

  const newer = acceptHistoryPage(
    restored,
    { cursor: restart, kind: "gap" },
    [turn(15), turn(16), turn(17)],
    "before t15",
    4
  );
  expect(newer.history.gaps[0]).toBe(olderGap);
  expect(newer.history.gaps).toMatchObject([
    { before: "before t7", newer: { id: "t7" }, older: { id: "t4" } },
    { before: "before t15", newer: { id: "t11" }, older: { id: "t8" } },
    { before: "before t15", newer: { id: "t15" }, older: { id: "t12" } },
  ]);
  expect(newer.history.pendingGap).toBeUndefined();

  const newestGap = newer.history.gaps[2];
  if (newestGap?.kind !== "gap") throw new Error("expected a gap before the fetched run");
  const partial = acceptHistoryPage(
    newer,
    { cursor: newestGap, kind: "gap" },
    [turn(9), turn(10), turn(11), turn(12), turn(13), turn(14)],
    "before t9",
    4
  );
  expect(partial.history.gaps[0]).toBe(olderGap);
  expect(partial.history.gaps).toMatchObject([
    { before: "before t7", newer: { id: "t7" }, older: { id: "t4" } },
    { before: "before t9", newer: { id: "t9" }, older: { id: "t8" } },
  ]);

  const rest = partial.history.gaps[1];
  if (rest?.kind !== "gap") throw new Error("expected the last continuation");
  const complete = acceptHistoryPage(
    partial,
    { cursor: rest, kind: "gap" },
    Array.from({ length: 8 }, (_, index) => turn(index + 1)),
    undefined,
    4
  );
  expect(complete.history.gaps).toEqual([]);
  expect(complete.conversation.messages.map(({ id }) => id)).toEqual(
    Array.from({ length: 17 }, (_, index) => `t${index + 1}`)
  );
});

test("an expired top still requests replay with a pending gap and accepts proof of the start", () => {
  const initial = acceptHistoryReplay(
    empty,
    [turn(5), turn(6)],
    "old before t5",
    1,
    true,
    undefined
  );
  const pending = acceptHistoryReplay(initial, [], undefined, 2, true, undefined);
  expect(pending.history.pendingGap).toMatchObject({ older: { id: "t6" } });
  const expired = rejectHistoryPage(pending.history, readAtTop(pending.history), true, 2);
  expect(expired.resubscribe).toBe(true);

  const frames = Array.from({ length: 6 }, (_, index) => turn(index + 1));
  const recovered = acceptHistoryReplay(
    { ...pending, history: expired.history },
    frames,
    null,
    3,
    true,
    undefined
  );
  expect(recovered.conversation.messages.map(({ id }) => id)).toEqual(
    frames.map(({ message }) => message.id)
  );
  expect(recovered.history.pendingGap).toBeUndefined();
  expect(recovered.history.gaps).toEqual([]);
  expect(historyTopControl(recovered.history)).toBeUndefined();
});

// The host's order once U is published: u10, a20, U at 20005, r1–r60 (a20's tool results), a100.
// The host puts U into its ring only when it publishes it, after the batch, so a replay taken
// during the batch gives a20 and r1 side by side.
const steeredBatch = {
  a100: turn(100_000, "a100"),
  a20: turn(20_000, "a20"),
  results: (first: number, last: number): AgentStreamFrame[] =>
    Array.from({ length: last - first + 1 }, (_, offset) => {
      const at = 20_010 + first + offset;
      const id = `r${first + offset}`;
      return {
        kind: "tool-result",
        result: { at, isError: false, output: id, toolCallId: id, toolName: "bash" },
        seq: at,
        v: 1,
      };
    }),
  u10: turn(10_000, "u10"),
  U: turn(20_005, "U"),
};

/** The view opened during the batch, before U was published, and then the socket dropped. */
function openedDuringTheBatch() {
  const { a20, results, u10 } = steeredBatch;
  const opened = acceptHistoryReplay(
    empty,
    [u10, a20, ...results(1, 39)],
    null,
    1,
    true,
    undefined
  );
  expect(opened.history.gaps).toEqual([]);
  return { ...opened, history: pauseHistory(opened, true) };
}

test("case 1a: an outage drops what the replay before it proved, so U keeps its line until a page delivers it", () => {
  const { a100, a20, results, U } = steeredBatch;
  // Meanwhile r40–r60, U and a100 are published.
  const reconnected = acceptHistoryReplay(
    openedDuringTheBatch(),
    [...results(40, 60), a100],
    "before:r40",
    2,
    true,
    undefined
  );
  const line = { error: false, kind: "gap", newer: { id: "a100" }, older: { id: "a20" } };
  expect(reconnected.history.gaps).toMatchObject([{ ...line, before: "before:r40" }]);

  // The automatic read: r22–r39 lie side by side, but nothing this connection read joins r22 to
  // a20, so the line stays, with the page's cursor and no error.
  const first = { cursor: firstPageableGap(reconnected.history), kind: "gap" } as const;
  const held = acceptHistoryPage(
    { ...reconnected, history: beginHistoryPage(reconnected.history, first) },
    first,
    results(22, 39),
    "before:r22",
    2
  );
  expect(held.history.gaps).toMatchObject([{ ...line, before: "before:r22" }]);
  expect(held.conversation.messages.map(({ id }) => id)).toEqual(["u10", "a20", "a100"]);

  // A later read that returns U shows U and closes the line.
  const second = { cursor: firstPageableGap(held.history), kind: "gap" } as const;
  const delivered = acceptHistoryPage(
    { ...held, history: beginHistoryPage(held.history, second) },
    second,
    [a20, U, ...results(1, 21)],
    "before:a20",
    2
  );
  expect(delivered.conversation.messages.map(({ id }) => id)).toEqual(["u10", "a20", "U", "a100"]);
  expect(delivered.history.gaps).toEqual([]);
});

test("case 1b: a reconnect replay that starts lower still draws the line a20 to a100", () => {
  const { a100, results } = steeredBatch;
  const reconnected = acceptHistoryReplay(
    openedDuringTheBatch(),
    [...results(30, 60), a100],
    "before:r30",
    2,
    true,
    undefined
  );
  expect(reconnected.conversation.messages.map(({ id }) => id)).toEqual(["u10", "a20", "a100"]);
  expect(reconnected.history.gaps).toMatchObject([
    {
      before: "before:r30",
      error: false,
      kind: "gap",
      newer: { id: "a100" },
      older: { id: "a20" },
    },
  ]);
});

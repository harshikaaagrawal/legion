import { describe, expect, spyOn, test } from "bun:test";
import {
  AGENT_STREAM_HISTORY_PROBE,
  AGENT_STREAM_PROTOCOL,
  type AgentStreamFrame,
  type AgentStreamHistoryPage,
  agentStreamControlSubject,
  agentStreamFramesSubject,
} from "@legion/contracts";
import { AgentStreamPublisher } from "@legion/pi-shared/agent-stream";
import { settled, until } from "@legion/test-fixtures/wait";
import { AGENT_STREAM_BRANCH_ENTRY } from "../src/transcript-messages";
import { replayAnswer } from "../test/agent-stream-harness";
import type { EnvoyModule } from "../test/envoy-module";
import { createPi, sessionContext, settle, useExtensionHarness } from "../test/extension-harness";
import { natsState, responseWithRegistration } from "../test/listener-stand-in";
import type { SessionContext } from "../test/stand-in-host";

useExtensionHarness();

describe("envoy OMP extension", () => {
  test("pages the active OMP branch, announces navigation and quiet clear, and resumes the same chain", async () => {
    globalThis.fetch = async (input, init) => responseWithRegistration(input, init, []);
    // A fresh module reads this test's NATS fixture rather than a prior test's cached module.
    const { default: envoyExtension }: EnvoyModule = await import(
      "./envoy.ts?agent-stream-precompaction-history"
    );
    let fixture = createPi();
    const session = "ses_history";
    const base = sessionContext(session);
    let historyBodyReads = 0;
    let excludedBodyReads = 0;
    const turn = (
      id: string,
      parentId: string | null,
      at: number,
      text: string,
      read: () => void
    ) => ({
      id,
      message: {
        get content() {
          read();
          return [{ text, type: "text" }];
        },
        role: "assistant",
        timestamp: at,
      },
      parentId,
      type: "message",
    });
    const reset = { id: "reset", parentId: "pre-reset", type: "reset_boundary" };
    const compacted = turn("compacted", reset.id, 30, "active branch before compaction", () => {
      historyBodyReads += 1;
    });
    const kept = turn("kept", compacted.id, 40, "active replay", () => undefined);
    const preReset = turn("pre-reset", null, 10, "private pre-reset turn", () => {
      excludedBodyReads += 1;
    });
    const sibling = turn("sibling", reset.id, 20, "private sibling turn", () => {
      excludedBodyReads += 1;
    });
    const compaction = {
      firstKeptEntryId: kept.id,
      id: "compaction",
      parentId: kept.id,
      type: "compaction",
    };
    const laterReset = { id: "later-reset", parentId: compaction.id, type: "reset_boundary" };
    const afterClear = turn("after-clear", laterReset.id, 50, "after /clear", () => undefined);
    let branch: (
      | typeof preReset
      | typeof reset
      | typeof compaction
      | { customType: string; data: unknown; id: string; parentId: string | null; type: "custom" }
    )[] = [preReset, reset, compacted, kept, compaction];
    let markers = 0;
    let branchReads = 0;
    const manager = {
      ...base.sessionManager,
      getBranch: () => {
        branchReads += 1;
        return branch;
      },
      getEntries: () => [...branch, sibling],
      getEntry: (id: string) => branch.find((entry) => entry.id === id),
      getLeafId: () => branch.at(-1)?.id ?? null,
    };
    const context: SessionContext = { ...base, sessionManager: manager };
    const start = async () => {
      await envoyExtension({
        ...fixture.pi,
        appendEntry: (customType, data) => {
          fixture.pi.appendEntry(customType, data);
          if (customType !== AGENT_STREAM_BRANCH_ENTRY) return;
          branch = [
            ...branch,
            {
              customType,
              data,
              id: `marker-${++markers}`,
              parentId: manager.getLeafId(),
              type: "custom",
            },
          ];
        },
      });
      await fixture.handlers.get("session_start")?.({}, context);
    };
    await start();
    try {
      const control = () => {
        const subscribed = natsState.controls.get(`agentstream.${session}.control`);
        if (subscribed === undefined) throw new Error("Expected a live control subscription");
        return subscribed;
      };
      const publishHistory = (before: string, inbox: string) =>
        control().push(
          JSON.stringify({ before, type: "history", v: AGENT_STREAM_PROTOCOL }),
          inbox
        );
      const answerOn = (inbox: string) =>
        natsState.published.find((entry) => entry.subject === inbox);

      publishHistory(AGENT_STREAM_HISTORY_PROBE, "inbox-unwatched-history");
      await settle();
      expect(answerOn("inbox-unwatched-history")).toBeUndefined();
      const replay = await replayAnswer(session, "inbox-history-replay");
      expect(replay.frames.filter(({ kind }) => kind === "message")).toHaveLength(1);
      expect(historyBodyReads).toBe(0);
      const before = replay.earlier;
      if (typeof before !== "string") throw new Error("Expected a precompaction cursor");

      const readsAfterReplay = branchReads;
      publishHistory(AGENT_STREAM_HISTORY_PROBE, "inbox-history-probe");
      const probe = await until("the history probe answer", () => answerOn("inbox-history-probe"));
      const decoder = new TextDecoder();
      const notices = () =>
        natsState.published
          .filter(({ subject }) => subject === agentStreamFramesSubject(session))
          .map(({ data }) => JSON.parse(decoder.decode(data)))
          .filter(({ changed, kind }) => changed === true && kind === "conversation");
      expect(JSON.parse(decoder.decode(probe.data))).toEqual({
        frames: [],
        kind: "history",
        session_id: session,
        v: 1,
      });
      expect(branchReads).toBe(readsAfterReplay);

      publishHistory(before, "inbox-history-page");
      const answer = await until("the earlier history page", () => answerOn("inbox-history-page"));
      expect(JSON.parse(decoder.decode(answer.data))).toEqual({
        frames: [
          {
            kind: "message",
            message: {
              at: 30,
              historyTie: expect.stringMatching(/^[A-Za-z0-9_-]{43}$/),
              id: "a30",
              parts: [{ text: "active branch before compaction", type: "text" }],
              role: "assistant",
              streaming: false,
            },
            seq: 1,
            v: 1,
          },
        ],
        kind: "history",
        session_id: session,
        v: 1,
      });
      expect(historyBodyReads).toBe(1);
      expect(excludedBodyReads).toBe(0);

      const active = branch;
      branch = [preReset, reset];
      await fixture.handlers.get("session_tree")?.({ newLeafId: reset.id }, context);
      expect(notices()).toHaveLength(1);
      const root = await replayAnswer(session, "inbox-history-at-reset");
      expect(root.frames.filter(({ kind }) => kind === "message")).toHaveLength(0);
      expect(root.earlier).toBeNull();
      expect(root.conversation?.id).not.toBe(replay.conversation?.id);
      expect(notices().at(-1)).toMatchObject(root.conversation ?? {});

      // Navigating forward to an existing leaf must restore it, not treat it as newly appended.
      branch = active;
      await fixture.handlers.get("session_tree")?.({ newLeafId: compaction.id }, context);
      expect(notices()).toHaveLength(2);
      const restored = await replayAnswer(session, "inbox-history-restored");
      const restoredBefore = restored.earlier;
      if (typeof restoredBefore !== "string") throw new Error("Expected the restored cursor");
      expect(restoredBefore).not.toBe(before);
      expect(restored.conversation?.id).not.toBe(root.conversation?.id);
      expect(notices().at(-1)).toMatchObject(restored.conversation ?? {});
      expect(markers).toBe(2);

      await fixture.handlers.get("session_shutdown")?.({}, context);
      fixture = createPi();
      await start();
      const resumed = await replayAnswer(session, "inbox-history-resumed");
      expect(resumed.conversation?.id).toBe(restored.conversation?.id);
      expect(resumed.frames.filter(({ kind }) => kind === "message")).toHaveLength(1);
      expect(markers).toBe(2);
      const resumedBefore = resumed.earlier;
      if (typeof resumedBefore !== "string") throw new Error("Expected the resumed cursor");
      expect(resumedBefore).not.toBe(restoredBefore);
      publishHistory(restoredBefore, "inbox-before-restart");

      // A quiet /clear emits no session event or turn. The next existing watch tells the viewer.
      branch = [...branch, { ...laterReset, parentId: manager.getLeafId() ?? "" }];
      control().push(JSON.stringify({ type: "watch", v: AGENT_STREAM_PROTOCOL }));
      await until("the quiet clear's notice", () => notices().length === 3);
      publishHistory(resumedBefore, "inbox-cleared-history");
      const cleared = await replayAnswer(session, "inbox-cleared-replay");
      expect(answerOn("inbox-before-restart")).toBeUndefined();
      expect(answerOn("inbox-cleared-history")).toBeUndefined();
      expect(cleared.earlier).toBeNull();
      expect(cleared.frames.filter(({ kind }) => kind === "message")).toHaveLength(0);
      expect(cleared.conversation?.id).not.toBe(resumed.conversation?.id);
      expect(notices().at(-1)).toMatchObject(cleared.conversation ?? {});

      branch = [...branch, afterClear];
      await fixture.handlers.get("message_end")?.({ message: afterClear.message }, context);
      const appended = await replayAnswer(session, "inbox-after-clear");
      expect(appended.conversation?.id).toBe(cleared.conversation?.id);
      expect(appended.frames.filter(({ kind }) => kind === "message")).toMatchObject([
        { message: { id: "a50" } },
      ]);
      expect(notices()).toHaveLength(3);
      expect(markers).toBe(2);
      expect(excludedBodyReads).toBe(0);
    } finally {
      await fixture.handlers.get("session_shutdown")?.({}, context);
    }
  }, 30_000);

  test.each(["quiet clear", "reattach"])(
    "an OMP history page does not hold watch/replay or publish after %s",
    async (move) => {
      globalThis.fetch = async (input, init) => responseWithRegistration(input, init, []);
      process.env.ENVOY_RESUBSCRIBE_DELAY_MS = "10";
      // Each case loads its own Envoy module after the harness installs its stand-ins.
      const entry = `./envoy.ts?agent-stream-pending-page-${move.replace(" ", "-")}`;
      const { default: envoyExtension }: EnvoyModule = await import(entry);
      const fixture = createPi();
      const session = "ses_pending_history";
      const base = sessionContext(session);
      const turns = ["older", "kept"].map((id, index) => ({
        id,
        message: {
          content: [{ text: id, type: "text" }],
          role: "assistant",
          timestamp: 10 + index,
        },
        type: "message",
      }));
      let branch: readonly unknown[] = [
        ...turns,
        { firstKeptEntryId: "kept", id: "compaction", type: "compaction" },
      ];
      // This host has no leaf or entry getters: its branch is the only way to observe a clear.
      const context: SessionContext = {
        ...base,
        sessionManager: {
          ...base.sessionManager,
          getBranch: () => branch,
          getEntries: () => branch,
        },
      };
      await envoyExtension(fixture.pi);
      await fixture.handlers.get("session_start")?.({}, context);
      const read = Promise.withResolvers<AgentStreamHistoryPage | undefined>();
      const release = Promise.withResolvers<void>();
      const originalHistory = AgentStreamPublisher.prototype.history;
      // Hold the old page after the publisher has built it, so the control reply itself must
      // check that the result still belongs to the branch and connection.
      const history = spyOn(AgentStreamPublisher.prototype, "history").mockImplementationOnce(
        async function (this: AgentStreamPublisher, sessionID, before) {
          const page = await originalHistory.call(this, sessionID, before);
          read.resolve(page);
          await release.promise;
          return page;
        }
      );
      try {
        const attached = await replayAnswer(session, "inbox-pending-attached");
        if (typeof attached.earlier !== "string") throw new Error("Expected an earlier cursor");
        const subject = agentStreamControlSubject(session);
        const subscription = natsState.controls.get(subject);
        if (subscription === undefined) throw new Error("Expected a control subscription");
        subscription.push(
          JSON.stringify({ before: attached.earlier, type: "history", v: AGENT_STREAM_PROTOCOL }),
          "inbox-pending-old-page"
        );
        expect(await settled("the old page to be read", read.promise)).toMatchObject({
          frames: [{ kind: "message", message: { id: "a10" } }],
        });

        const quick = await replayAnswer(session, "inbox-pending-quick-replay");
        expect(quick.conversation).toEqual(attached.conversation);
        expect(quick.frames.filter(({ kind }) => kind === "message")).toMatchObject([
          { message: { id: "a11" } },
        ]);

        if (move === "quiet clear") {
          branch = [...branch, { id: "clear", type: "reset_boundary" }];
        } else {
          const connection = natsState.connections[0];
          if (connection === undefined) throw new Error("Expected a NATS connection");
          await connection.close();
          subscription.end();
          await until("the replacement control subscription", () => {
            const next = natsState.controls.get(subject);
            return next !== subscription && next?.active() === true;
          });
        }
        const publishedBeforeRelease = natsState.published.length;
        release.resolve();
        await settle();
        expect(
          natsState.published.find(({ subject }) => subject === "inbox-pending-old-page")
        ).toBeUndefined();

        if (move === "quiet clear") {
          // No watch or host event has announced the clear yet. The stale page must not rebuild.
          expect(
            natsState.published.slice(publishedBeforeRelease).map(({ subject }) => subject)
          ).not.toContain(agentStreamFramesSubject(session));
        }
        const current = await replayAnswer(session, "inbox-pending-current");
        if (move === "quiet clear") {
          expect(current.conversation?.id).not.toBe(attached.conversation?.id);
          expect(current.earlier).toBeNull();
          expect(current.frames.filter(({ kind }) => kind === "message")).toEqual([]);
        } else {
          expect(current.conversation).toEqual(attached.conversation);
        }
      } finally {
        release.resolve();
        history.mockRestore();
        await fixture.handlers.get("session_shutdown")?.({}, context);
      }
    },
    30_000
  );

  test("a follow-up written after later turns keeps the position live gave it in a restore and in a page, and a cursor issued at it reads on", async () => {
    globalThis.fetch = async (input, init) => responseWithRegistration(input, init, []);
    // A fresh module reads this test's NATS fixture rather than a prior test's cached module.
    const { default: envoyExtension }: EnvoyModule = await import(
      "./envoy.ts?agent-stream-follow-up-order"
    );
    const session = "ses_follow_up";
    const base = sessionContext(session);
    const said = (text: string) => [{ text, type: "text" }];
    const entry = (id: string, parentId: string | null, message: object) => ({
      id,
      message,
      parentId,
      type: "message",
    });
    const request = entry("request", null, {
      content: said("the request"),
      role: "user",
      timestamp: 60,
    });
    const working = entry("working", request.id, {
      content: said("working on it"),
      role: "assistant",
      timestamp: 100,
    });
    // More than a replay holds, in parts small enough that a page's copy cut to its budget leaves
    // no room for another turn: each read's cut falls beside it.
    const done = entry("done", working.id, {
      content: Array.from({ length: 12_000 }, () => ({ text: "x".repeat(40), type: "text" })),
      role: "assistant",
      timestamp: 150,
    });
    // Oh My Pi stamps a follow-up when it is queued and writes it only when the run would end.
    const followUp = entry("follow-up", done.id, {
      content: said("a follow-up queued during the run"),
      role: "user",
      timestamp: 65,
    });
    const answer = entry("answer", followUp.id, {
      content: said("the answer to it"),
      role: "assistant",
      timestamp: 200,
    });
    const written = [request, working, done, followUp, answer];
    const compaction = (firstKeptEntryId: string) => ({
      firstKeptEntryId,
      id: `compaction-${firstKeptEntryId}`,
      parentId: answer.id,
      type: "compaction",
    });
    let branch: readonly { readonly id: string }[] = written.slice(0, 2);
    const manager = {
      ...base.sessionManager,
      getBranch: () => branch,
      getEntries: () => branch,
      getEntry: (id: string) => branch.find((each) => each.id === id),
      getLeafId: () => branch.at(-1)?.id ?? null,
    };
    const context: SessionContext = { ...base, sessionManager: manager };
    let fixture = createPi();
    const start = async () => {
      fixture = createPi();
      await envoyExtension(fixture.pi);
      await fixture.handlers.get("session_start")?.({}, context);
    };
    const decoder = new TextDecoder();
    const placed = (frames: readonly unknown[]) =>
      (frames as readonly AgentStreamFrame[]).flatMap((frame) =>
        frame.kind === "message" ? [{ at: frame.message.at, id: frame.message.id }] : []
      );
    const page = async (before: unknown, inbox: string): Promise<AgentStreamHistoryPage> => {
      if (typeof before !== "string") throw new Error(`Expected a cursor to read ${inbox} with`);
      natsState.controls
        .get(agentStreamControlSubject(session))
        ?.push(JSON.stringify({ before, type: "history", v: AGENT_STREAM_PROTOCOL }), inbox);
      const answered = await until(`the history page on ${inbox}`, () =>
        natsState.published.find(({ subject }) => subject === inbox)
      );
      return JSON.parse(decoder.decode(answered.data));
    };

    await start();
    try {
      await replayAnswer(session, "inbox-follow-up-watch");
      for (const next of written.slice(2)) {
        await fixture.handlers.get("message_start")?.({ message: next.message }, context);
        branch = [...branch, next];
        await fixture.handlers.get("message_end")?.({ message: next.message }, context);
      }
      const live = placed(
        natsState.published
          .filter(({ subject }) => subject === agentStreamFramesSubject(session))
          .map(({ data }) => JSON.parse(decoder.decode(data)))
      );
      expect(live.filter(({ id }) => id === "u65")).toEqual([
        { at: 151, id: "u65" },
        { at: 151, id: "u65" },
      ]);
      const replay = await replayAnswer(session, "inbox-follow-up-live-replay");
      expect(placed(replay.frames)).toEqual([
        { at: 151, id: "u65" },
        { at: 200, id: "a200" },
      ]);
      await fixture.handlers.get("session_shutdown")?.({}, context);

      // A restart whose live context starts before the turns the follow-up follows restores it.
      branch = [...written, compaction(working.id)];
      await start();
      const restored = await replayAnswer(session, "inbox-follow-up-restored");
      expect(placed(restored.frames)).toEqual([
        { at: 151, id: "u65" },
        { at: 200, id: "a200" },
      ]);
      const beforeRestored = await page(restored.earlier, "inbox-follow-up-restored-page");
      expect(placed(beforeRestored.frames)).toEqual([{ at: 150, id: "a150" }]);
      await fixture.handlers.get("session_shutdown")?.({}, context);

      // A restart whose live context starts at the follow-up itself, the first message the
      // restore reads, places it as live did once a viewer arrives, and pages read every turn.
      branch = [...written, compaction(followUp.id)];
      await start();
      const atCut = await replayAnswer(session, "inbox-follow-up-at-cut");
      expect(placed(atCut.frames)).toEqual([
        { at: 151, id: "u65" },
        { at: 200, id: "a200" },
      ]);
      const beforeCut = await page(atCut.earlier, "inbox-follow-up-at-cut-page");
      expect(placed(beforeCut.frames)).toEqual([{ at: 150, id: "a150" }]);
      const firstTurns = await page(beforeCut.earlier, "inbox-follow-up-at-cut-first");
      expect(placed(firstTurns.frames)).toEqual([
        { at: 60, id: "u60" },
        { at: 100, id: "a100" },
      ]);
      expect(firstTurns.earlier).toBeUndefined();
      await fixture.handlers.get("session_shutdown")?.({}, context);

      // A restart whose live context starts after it leaves the follow-up to pages alone.
      branch = [...written, compaction(answer.id)];
      await start();
      const cut = await replayAnswer(session, "inbox-follow-up-cut");
      expect(placed(cut.frames)).toEqual([{ at: 200, id: "a200" }]);
      const first = await page(cut.earlier, "inbox-follow-up-first-page");
      expect(placed(first.frames)).toEqual([{ at: 151, id: "u65" }]);
      const second = await page(first.earlier, "inbox-follow-up-second-page");
      expect(placed(second.frames)).toEqual([{ at: 150, id: "a150" }]);
      const third = await page(second.earlier, "inbox-follow-up-third-page");
      expect(placed(third.frames)).toEqual([
        { at: 60, id: "u60" },
        { at: 100, id: "a100" },
      ]);
      expect(third.earlier).toBeUndefined();
    } finally {
      await fixture.handlers.get("session_shutdown")?.({}, context);
    }
  });
});

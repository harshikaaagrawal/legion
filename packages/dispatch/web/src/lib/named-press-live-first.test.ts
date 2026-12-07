import { expect, spyOn, test } from "bun:test";
import { DISPATCH_TIMING_ID_HEADER } from "@legion/contracts/dispatch-api-limits";

import { nextFrame } from "../__tests__/frames";
import { createApiClient } from "../api/client";
import {
  beginNamedPress,
  identifyBrowserUser,
  registerNamedWrite,
  startBrowserVisit,
} from "./browser-timings";
import * as rum from "./rum";

// A press is timed to the first frame that shows its result. A live update can draw the saved
// comment before the POST's response arrives. That press still has a result and a request, so
// it still gives its mark.
test("a named comment whose saved row a live update drew before the POST answered still gives its mark", async () => {
  const tracking = spyOn(rum, "rumTracking").mockReturnValue(true);
  const mark = spyOn(rum, "rumMark").mockImplementation(() => {});
  const reset = spyOn(rum, "setRumUser").mockReturnValue("changed");
  const startView = spyOn(rum, "startRumView").mockImplementation(() => {});
  const hidden = Object.getOwnPropertyDescriptor(document, "hidden");
  Object.defineProperty(document, "hidden", { configurable: true, value: false });
  const originalURL = location.href;
  const main = document.createElement("main");
  main.id = "main-content";
  document.body.append(main);
  const issueKey = "EXAMPLE-1";
  const path = `/issues/${issueKey}`;
  const timingId = "6b8adbc8-9422-4055-9250-4d858c646d17";
  const comment = (key: string, response: Promise<Response>) => {
    registerNamedWrite(
      key,
      beginNamedPress(
        "dispatch.issue.comment",
        { isTrusted: true, target: main, timeStamp: performance.now() - 1, type: "click" },
        issueKey
      )
    );
    return createApiClient(() => response).createComment(
      issueKey,
      { body: "Not telemetry" },
      { key }
    );
  };
  const saved = (id: string) =>
    Response.json({ id }, { headers: { [DISPATCH_TIMING_ID_HEADER]: timingId }, status: 201 });
  const draw = (id: string) => {
    const row = document.createElement("div");
    row.dataset.issueCommentResult = id;
    row.textContent = "Result";
    row.getBoundingClientRect = () => new DOMRect(0, 0, 20, 20);
    main.append(row);
  };
  const frames = async () => {
    for (const _ of [0, 1, 2, 3]) await nextFrame();
  };
  try {
    history.replaceState(null, "", path);
    startBrowserVisit(path, "/issues/:key/*", "issue", issueKey);

    // The answer comes first, then its own draw: the mark the press gives today.
    const first = "00000000-0000-4000-8000-0000000000c1";
    await comment("answer-first", Promise.resolve(saved(first)));
    draw(first);
    await frames();
    expect(mark).toHaveBeenCalledTimes(1);

    // A live update draws the saved comment, then the answer arrives.
    const second = "00000000-0000-4000-8000-0000000000c2";
    const answer = Promise.withResolvers<Response>();
    const pending = comment("live-first", answer.promise);
    await nextFrame();
    draw(second);
    await frames();
    answer.resolve(saved(second));
    await pending;
    await frames();
    expect(mark).toHaveBeenCalledTimes(2);
    expect(mark).toHaveBeenLastCalledWith(
      "dispatch.issue.comment",
      expect.objectContaining({
        request_id: timingId,
        request_route: "/api/v1/issues/{key}/comments",
      })
    );
  } finally {
    identifyBrowserUser(undefined);
    main.remove();
    history.replaceState(null, "", originalURL);
    if (hidden === undefined) Reflect.deleteProperty(document, "hidden");
    else Object.defineProperty(document, "hidden", hidden);
    startView.mockRestore();
    reset.mockRestore();
    mark.mockRestore();
    tracking.mockRestore();
  }
});

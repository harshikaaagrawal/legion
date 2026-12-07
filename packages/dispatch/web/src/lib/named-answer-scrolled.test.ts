import { expect, spyOn, test } from "bun:test";
import { DISPATCH_TIMING_ID_HEADER } from "@legion/contracts/dispatch-api-limits";

import { nextFrame } from "../__tests__/frames";
import { buildIssuePath } from "../features/refs/page-routes";
import {
  beginNamedPress,
  identifyBrowserUser,
  registerNamedWrite,
  startBrowserVisit,
  timeNamedWrite,
} from "./browser-timings";
import * as rum from "./rum";

// After an answer in the issue's Conversation card, the tab scrolls the window to the latest entry
// once the completion has drawn, and that scroll can come before the second frame of the draw.
// The person saw the completion, so the press keeps its mark, as a first screen keeps its paint
// when content scrolls away.
test("a named answer whose completion the page scrolls away after it draws keeps its mark", async () => {
  const tracking = spyOn(rum, "rumTracking").mockReturnValue(true);
  const mark = spyOn(rum, "rumMark").mockImplementation(() => {});
  const reset = spyOn(rum, "setRumUser").mockReturnValue("changed");
  const startView = spyOn(rum, "startRumView").mockImplementation(() => {});
  const hidden = Object.getOwnPropertyDescriptor(document, "hidden");
  Object.defineProperty(document, "hidden", { configurable: true, value: false });
  const originalURL = location.href;
  const main = document.createElement("main");
  main.id = "main-content";
  const conversation = document.createElement("section");
  conversation.id = "issue-conversation-panel";
  main.append(conversation);
  document.body.append(main);
  const issueKey = "EXAMPLE-1";
  const path = buildIssuePath({ key: issueKey, kind: "conversation" });
  const timingId = "6b8adbc8-9422-4055-9250-4d858c646d17";
  const id = "00000000-0000-4000-8000-000000000031";
  const at = "2026-09-10T00:01:00Z";
  try {
    history.replaceState(null, "", path);
    startBrowserVisit(path, "/issues/:key/*", "issue", issueKey);
    const form = document.createElement("form");
    form.dataset.askAnswerForm = id;
    conversation.append(form);
    const button = document.createElement("button");
    form.append(button);
    const press = beginNamedPress(
      "dispatch.issue.answer",
      { isTrusted: true, target: button, timeStamp: performance.now() - 1, type: "click" },
      issueKey
    );
    if (press === undefined) throw new Error("Conversation answer was not tracked");
    registerNamedWrite("answer", press);
    const timing = timeNamedWrite("answer", "/api/v1/asks/{id}/answer");
    if (timing === undefined) throw new Error("Answer request was not tracked");
    timing.attempt();
    const response = new Response(null, { headers: { [DISPATCH_TIMING_ID_HEADER]: timingId } });
    timing.received(response);
    timing.answered(response, { answer: { at }, id, state: "answered" });

    // The completion draws on screen, and in the next frame the page has scrolled it away.
    let scrolled = false;
    const result = document.createElement("p");
    result.dataset.askAnswerAt = at;
    result.dataset.askAnswerResult = id;
    result.textContent = "Answered";
    result.getBoundingClientRect = () =>
      scrolled ? new DOMRect(0, -1374, 400, 14) : new DOMRect(0, 356, 400, 14);
    conversation.append(result);
    await nextFrame();
    scrolled = true;
    for (const _ of [0, 1, 2, 3]) await nextFrame();

    expect(mark).toHaveBeenCalledTimes(1);
    expect(mark).toHaveBeenCalledWith(
      "dispatch.issue.answer",
      expect.objectContaining({
        issue_key: issueKey,
        request_id: timingId,
        request_route: "/api/v1/asks/{id}/answer",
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

// The control: a completion that never reaches the screen is no result the person saw.
test("a named answer whose completion never draws on screen gives no mark", async () => {
  const tracking = spyOn(rum, "rumTracking").mockReturnValue(true);
  const mark = spyOn(rum, "rumMark").mockImplementation(() => {});
  const reset = spyOn(rum, "setRumUser").mockReturnValue("changed");
  const startView = spyOn(rum, "startRumView").mockImplementation(() => {});
  const hidden = Object.getOwnPropertyDescriptor(document, "hidden");
  Object.defineProperty(document, "hidden", { configurable: true, value: false });
  const originalURL = location.href;
  const main = document.createElement("main");
  main.id = "main-content";
  const conversation = document.createElement("section");
  conversation.id = "issue-conversation-panel";
  main.append(conversation);
  document.body.append(main);
  const issueKey = "EXAMPLE-1";
  const path = buildIssuePath({ key: issueKey, kind: "conversation" });
  const id = "00000000-0000-4000-8000-000000000032";
  const at = "2026-09-10T00:01:00Z";
  try {
    history.replaceState(null, "", path);
    startBrowserVisit(path, "/issues/:key/*", "issue", issueKey);
    const form = document.createElement("form");
    form.dataset.askAnswerForm = id;
    conversation.append(form);
    const button = document.createElement("button");
    form.append(button);
    const press = beginNamedPress(
      "dispatch.issue.answer",
      { isTrusted: true, target: button, timeStamp: performance.now() - 1, type: "click" },
      issueKey
    );
    if (press === undefined) throw new Error("Conversation answer was not tracked");
    registerNamedWrite("answer", press);
    const timing = timeNamedWrite("answer", "/api/v1/asks/{id}/answer");
    if (timing === undefined) throw new Error("Answer request was not tracked");
    timing.attempt();
    const response = new Response(null, {
      headers: { [DISPATCH_TIMING_ID_HEADER]: "6b8adbc8-9422-4055-9250-4d858c646d18" },
    });
    timing.received(response);
    timing.answered(response, { answer: { at }, id, state: "answered" });

    const result = document.createElement("p");
    result.dataset.askAnswerAt = at;
    result.dataset.askAnswerResult = id;
    result.textContent = "Answered";
    result.getBoundingClientRect = () => new DOMRect(0, -1374, 400, 14);
    conversation.append(result);
    for (const _ of [0, 1, 2, 3, 4]) await nextFrame();

    expect(mark).not.toHaveBeenCalled();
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

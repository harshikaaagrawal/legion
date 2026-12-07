import { expect, test } from "bun:test";

import {
  armListTabExit,
  armsListTabExit,
  cancelListTabExit,
  isListTabExit,
} from "../src/list-tab-exit";
import { withDomWindow } from "./dom-window";

test("the next Tab exits only once, through modifier keys", async () => {
  await withDomWindow(async (window) => {
    const document = window.document as unknown as Document;
    const field = document.body.appendChild(document.createElement("textarea"));
    field.focus();
    const key = (key: string, shiftKey = false) => {
      const event = new window.KeyboardEvent("keydown", {
        bubbles: true,
        cancelable: true,
        key,
        shiftKey,
      }) as unknown as KeyboardEvent;
      field.dispatchEvent(event);
      return event;
    };
    armListTabExit(field);
    expect(isListTabExit(key("Control"))).toBe(false);
    expect(isListTabExit(key("Shift", true))).toBe(false);
    const tab = key("Tab", true);
    expect(isListTabExit(tab)).toBe(true);
    expect(tab.defaultPrevented).toBe(false);
    expect(isListTabExit(key("Tab"))).toBe(false);
  });
});

test("a handled key cancels the exit before later key handlers", async () => {
  await withDomWindow(async (window) => {
    const document = window.document as unknown as Document;
    const field = document.body.appendChild(document.createElement("textarea"));
    field.focus();
    field.addEventListener("keydown", (event) => {
      if (event.key !== "ArrowLeft") return;
      event.preventDefault();
      event.stopPropagation();
    });
    armListTabExit(field);
    const intervening = new window.KeyboardEvent("keydown", {
      bubbles: true,
      cancelable: true,
      key: "ArrowLeft",
    }) as unknown as KeyboardEvent;
    field.dispatchEvent(intervening);
    const tab = new window.KeyboardEvent("keydown", {
      bubbles: true,
      key: "Tab",
    }) as unknown as KeyboardEvent;
    field.dispatchEvent(tab);
    expect(isListTabExit(tab)).toBe(false);
  });
});

for (const loss of ["field blur", "window blur", "destroy"] as const) {
  test(`${loss} cancels the exit rather than leaving a later Tab armed`, async () => {
    await withDomWindow(async (window) => {
      const document = window.document as unknown as Document;
      const field = document.body.appendChild(document.createElement("textarea"));
      const other = document.body.appendChild(document.createElement("button"));
      field.focus();
      armListTabExit(field);
      if (loss === "field blur") {
        other.focus();
        field.focus();
      } else if (loss === "window blur") {
        window.dispatchEvent(new window.Event("blur"));
      } else {
        cancelListTabExit(field);
      }
      const tab = new window.KeyboardEvent("keydown", {
        bubbles: true,
        key: "Tab",
      }) as unknown as KeyboardEvent;
      field.dispatchEvent(tab);
      expect(isListTabExit(tab)).toBe(false);
      armListTabExit(field);
      const next = new window.KeyboardEvent("keydown", {
        bubbles: true,
        key: "Tab",
      }) as unknown as KeyboardEvent;
      field.dispatchEvent(next);
      expect(isListTabExit(next)).toBe(true);
    });
  });
}

for (const input of [{ isComposing: true }, { keyCode: 229 }]) {
  test(`an input-method Tab cancels without becoming a native exit: ${JSON.stringify(input)}`, async () => {
    await withDomWindow(async (window) => {
      const document = window.document as unknown as Document;
      const field = document.body.appendChild(document.createElement("textarea"));
      field.focus();
      armListTabExit(field);
      const tab = new window.KeyboardEvent("keydown", {
        bubbles: true,
        key: "Tab",
        ...input,
      }) as unknown as KeyboardEvent;
      field.dispatchEvent(tab);
      expect(isListTabExit(tab)).toBe(false);
      const next = new window.KeyboardEvent("keydown", {
        bubbles: true,
        key: "Tab",
      }) as unknown as KeyboardEvent;
      field.dispatchEvent(next);
      expect(isListTabExit(next)).toBe(false);
    });
  });
}

// Caps Lock reports Control+M as "M". Each other modifier makes the press another key's.
for (const [press, arms] of [
  [{ altKey: false, ctrlKey: true, key: "m", metaKey: false, shiftKey: false }, true],
  [{ altKey: false, ctrlKey: true, key: "M", metaKey: false, shiftKey: false }, true],
  [{ altKey: false, ctrlKey: false, key: "m", metaKey: false, shiftKey: false }, false],
  [{ altKey: true, ctrlKey: true, key: "m", metaKey: false, shiftKey: false }, false],
  [{ altKey: false, ctrlKey: true, key: "m", metaKey: true, shiftKey: false }, false],
  [{ altKey: false, ctrlKey: true, key: "M", metaKey: false, shiftKey: true }, false],
] as const) {
  test(`only Control+M arms the exit: ${JSON.stringify(press)}`, () => {
    expect(armsListTabExit(press)).toBe(arms);
  });
}

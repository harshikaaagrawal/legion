import { describe, expect, test } from "bun:test";

import stop from "../fixtures/agent-stream-stop.json";
import {
  AGENT_STREAM_HISTORY_TIE_PATTERN,
  AGENT_STREAM_LIMITS,
  AGENT_STREAM_TRUNCATION_SUFFIX,
  capAgentStreamText,
  compareAgentStreamHistoryPosition,
  completedShellOutput,
  isAgentStreamHistoryTie,
  isAgentStreamTurnFrame,
  isShellCommandReport,
  isTypableCommandName,
  parseAgentStreamInterrupt,
  parseAgentStreamInterruptAnswer,
  shellCommandFrom,
  shellCommandReportOutput,
} from "./agent-stream";

// The one rule the session's publisher lists a command by and the page accepts one by: a name a
// person types after the slash, as one token.
test("a command name is one token a person can type", () => {
  expect(isTypableCommandName("compact")).toBe(true);
  expect(isTypableCommandName("skill:dispatch")).toBe(true);
  expect(isTypableCommandName("")).toBe(false);
  expect(isTypableCommandName(" ")).toBe(false);
  expect(isTypableCommandName("two words")).toBe(false);
  expect(isTypableCommandName("tab\there")).toBe(false);
  expect(isTypableCommandName("nul\u0000name")).toBe(false);
  expect(isTypableCommandName("del\u007f")).toBe(false);
  expect(isTypableCommandName("c1\u0085")).toBe(false);
});

describe("the command a person's message says to run", () => {
  test("is the rest of a line whose first character is the mark, trimmed as the CLI trims it", () => {
    expect(shellCommandFrom("!printf hi")).toBe("printf hi");
    expect(shellCommandFrom("!!printf hi")).toBe("!printf hi");
    expect(shellCommandFrom("!   printf hi  ")).toBe("printf hi");
    expect(shellCommandFrom("!cd /tmp\nls")).toBe("cd /tmp\nls");
  });

  test("is nothing for a message that is no command, a bare mark included", () => {
    expect(shellCommandFrom("printf hi")).toBeUndefined();
    expect(shellCommandFrom(" !printf hi")).toBeUndefined();
    expect(shellCommandFrom("Where is the dashboard?")).toBeUndefined();
    expect(shellCommandFrom("")).toBeUndefined();
    // A mark with nothing after it leaves no command at all, so it is the person's prompt and
    // starts no empty shell.
    expect(shellCommandFrom("!")).toBeUndefined();
    expect(shellCommandFrom("!   ")).toBeUndefined();
    expect(shellCommandFrom("!\n")).toBeUndefined();
  });
});

// The one rule the session writes a `!command`'s report by and the Agents page reads it back by:
// the person's own line, whole, then a blank line, then what the command printed.
test("a turn's text is the report of the `!` message whose body it carries", () => {
  expect(isShellCommandReport("!printf hi\n\n```\nhi\n```", "!printf hi")).toBe(true);
  expect(isShellCommandReport("!true\n\nThe command printed nothing.", "!true")).toBe(true);
  expect(isShellCommandReport("printf hi\n\nhi", "printf hi")).toBe(false);
  expect(isShellCommandReport("!printf hi", "!printf hi")).toBe(false);
  // One line break is not the separator, and a report of another command is not this one's.
  expect(isShellCommandReport("!printf hi\nhi", "!printf hi")).toBe(false);
  expect(isShellCommandReport("!printf bye\n\nbye", "!printf hi")).toBe(false);
  // The body is the person's line as they sent it and as Dispatch stored it, every space around
  // the mark kept. A report opening with the trimmed command is the report of no message here,
  // so the page draws that person's line twice: once as their message, once as the report
  // (dispatch://INFRA-812, round 2).
  expect(isShellCommandReport("! ls\n\n```\none.txt\n```", "! ls")).toBe(true);
  expect(isShellCommandReport("!ls\n\n```\none.txt\n```", "! ls")).toBe(false);
  expect(
    isShellCommandReport("!  git status\n\nThe command printed nothing.", "!  git status")
  ).toBe(true);
  expect(isShellCommandReport("!git status\n\nThe command printed nothing.", "!  git status")).toBe(
    false
  );
  expect(isShellCommandReport("!ls\t\n\nThe command printed nothing.", "!ls\t")).toBe(true);
  expect(isShellCommandReport("!ls\n\nThe command printed nothing.", "!ls\t")).toBe(false);
});

test("the text cap does not split a surrogate pair", () => {
  const { partChars: limit } = AGENT_STREAM_LIMITS;
  const prefix = "x".repeat(limit - 2);
  const suffix = AGENT_STREAM_TRUNCATION_SUFFIX;
  expect(capAgentStreamText(`${prefix}😀`, limit)).toBe(`${prefix}😀`);
  expect(capAgentStreamText(`${prefix}😀x`, limit)).toBe(`${prefix}😀${suffix}`);
  expect(capAgentStreamText(`${prefix}x😀`, limit)).toBe(`${prefix}x${suffix}`);
  expect(capAgentStreamText(`${prefix}xx😀`, limit)).toBe(`${prefix}xx${suffix}`);
});

test("a history tie is a canonical 43-character base64url digest", () => {
  const canonical = `${"a".repeat(40)}-_A`;
  expect(AGENT_STREAM_HISTORY_TIE_PATTERN.test(canonical)).toBe(true);
  expect(isAgentStreamHistoryTie(canonical)).toBe(true);
  for (const invalid of [
    undefined,
    42,
    canonical.slice(1),
    `${canonical}=`,
    `${canonical}\n`,
    `${canonical.slice(0, -1)}B`,
    `+${canonical.slice(1)}`,
  ]) {
    expect(isAgentStreamHistoryTie(invalid)).toBe(false);
  }
});

test("history positions compare the timestamp before the bytewise tie", () => {
  const at = 10;
  const first = { at, historyTie: `Z${"A".repeat(42)}` };
  const second = { at, historyTie: `a${"A".repeat(42)}` };
  const withoutTie = { at };
  expect(compareAgentStreamHistoryPosition(first, second)).toBeLessThan(0);
  expect(compareAgentStreamHistoryPosition(second, first)).toBeGreaterThan(0);
  expect(compareAgentStreamHistoryPosition(first, { ...first })).toBe(0);
  expect(compareAgentStreamHistoryPosition(second, withoutTie)).toBeLessThan(0);
  expect(compareAgentStreamHistoryPosition(withoutTie, { ...first, at: at + 1 })).toBeLessThan(0);
});

test("a shell command report keeps everything after the original command and separator", () => {
  const output = "```\none.txt\n```\n\nThe command printed one line.";
  expect(shellCommandReportOutput(`! ls\t\n\n${output}`, "! ls\t")).toBe(output);
  expect(shellCommandReportOutput(`!ls\n\n${output}`, "! ls\t")).toBeUndefined();
  expect(shellCommandReportOutput("!true\n\n", "!true")).toBe("");
});

test.each([
  ["normal exit", "```\nhello\n```"],
  ["empty output", "The command printed nothing."],
  ["nested fences", "````\n```text\nhello\n```\n````"],
  ["nonzero exit", "The command printed nothing.\n\nThe command ended with exit status 3."],
  ["stopped", "The command printed nothing.\n\nThe command was stopped."],
  ["killed", "The command printed nothing.\n\nThe command was killed by SIGTERM."],
  [
    "cut, timed out and withheld",
    [
      "```\nhello\n```",
      "The output was cut at 8000 characters.",
      "The command was stopped after 120000 ms.",
      "The agent was not handed this output: this session is no longer the one open here.",
    ].join("\n\n"),
  ],
  [
    "failed to start",
    "The command printed nothing.\n\nThe command could not start: shell not found.",
  ],
])("returns the complete output of a %s report", (_form, output) => {
  const body = "! printf hello\t";
  expect(completedShellOutput(`${body}\n\n${output}`, body)).toBe(output);
});

test("a spawn failure with multiline details is not a completed report", () => {
  const body = "!pwd";
  for (const lineBreak of ["\n", "\r", "\r\n"]) {
    const output = `The command printed nothing.\n\nThe command could not start: shell not found${lineBreak}Check settings.`;
    expect(completedShellOutput(`${body}\n\n${output}`, body)).toBeUndefined();
  }
});

// The Go readers use the same rows, including values at and just past the wire limits.
for (const { name, valid, value } of stop.turnFrames) {
  test(`turn frame: ${name}`, () => {
    expect(isAgentStreamTurnFrame(value)).toBe(valid);
  });
}

for (const { name, valid, value } of stop.interrupts) {
  test(`interrupt: ${name}`, () => {
    expect<unknown>(parseAgentStreamInterrupt(value)).toEqual(valid ? value : null);
  });
}

for (const { name, valid, value } of stop.interruptAnswers) {
  test(`interrupt answer: ${name}`, () => {
    expect<unknown>(parseAgentStreamInterruptAnswer(value)).toEqual(valid ? value : null);
  });
}

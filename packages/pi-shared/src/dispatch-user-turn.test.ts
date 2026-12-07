import { describe, expect, test } from "bun:test";
import { typedInputReply } from "./dispatch-user-turn";

describe("typedInputReply", () => {
  test("a withdrawn input gets no reply, even when the host returns output", () => {
    for (const text of ["Do not run this queued Send.", "/skill:review queued arguments"]) {
      expect(typedInputReply(text, { handled: "withdrawn" })).toBeUndefined();
      expect(
        typedInputReply(text, { handled: "withdrawn", output: "Output prepared before Stop." })
      ).toBeUndefined();
    }
  });

  test("a non-withdrawn prompt or command still returns its output", () => {
    expect(
      typedInputReply("/force:read queued arguments", {
        handled: "prompt",
        output: "Next turn forced to use read.",
      })
    ).toBe("Next turn forced to use read.");
    expect(typedInputReply("/jobs", { handled: "command", output: "3 jobs running" })).toBe(
      "3 jobs running"
    );
  });
});

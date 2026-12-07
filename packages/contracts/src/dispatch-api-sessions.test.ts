import { expect, test } from "bun:test";

import noAnswer from "../fixtures/agent-interrupt-no-answer.json";
import { AgentInterruptNoAnswerResponseSchema } from "./dispatch-api";

for (const { name, valid, value } of noAnswer) {
  test(`HTTP Stop no-answer response: ${name}`, () => {
    const result = AgentInterruptNoAnswerResponseSchema.safeParse(value);
    expect(result.success).toBe(valid);
    if (result.success) expect<unknown>(result.data).toEqual(value);
  });
}

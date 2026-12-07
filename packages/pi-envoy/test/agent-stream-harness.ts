import { expect } from "bun:test";
import { until } from "@legion/test-fixtures/wait";
import { z } from "zod";
import { rowProbe } from "./extension-harness";
import { natsState } from "./listener-stand-in";

/** The replay answer for a viewer that attaches to `session`. */
export const replayAnswer = async (session: string, inbox: string) => {
  const control = natsState.controls.get(`agentstream.${session}.control`);
  expect(control?.active()).toBe(true);
  control?.push(JSON.stringify({ type: "watch", v: 1 }));
  control?.push(JSON.stringify({ type: "replay", v: 1 }), inbox);
  const answered = () => natsState.published.filter((each) => each.subject === inbox);
  await until(
    `the replay answer on ${inbox}`,
    rowProbe(() => answered().length > 0)
  );
  const answer = answered().at(-1);
  return z
    .object({
      conversation: z.object({ id: z.string(), seq: z.number() }).optional(),
      earlier: z.string().nullable().optional(),
      frames: z.array(z.record(z.string(), z.unknown())),
    })
    .parse(JSON.parse(new TextDecoder().decode(answer?.data)));
};

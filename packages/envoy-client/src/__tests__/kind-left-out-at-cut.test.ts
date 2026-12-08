import { describe, expect, test } from "bun:test";
import { temporaryDirectories } from "@legion/test-fixtures/temporary-directories";
import { runCapturedCli } from "../../test/kind-at-cut/cli-test";
import { loadCapture, outputOf, READER_CASES, replay } from "../../test/kind-at-cut/recordings";
import { bearerCredential } from "../bearer";
import { ReadCut } from "../dispatch-commands/as-of";
import { DispatchClient } from "../dispatch-http";
import { readPictures } from "../dispatch-picture-tools";

const makeDirectory = temporaryDirectories("kind-at-cut-reader");
const producer = loadCapture("producer");
const base = loadCapture("base");

// Every answer below is a whole response from a stamped real server. Missing captures fail with
// the regeneration command. The ordinary file control is uploaded through that server's route.
describe("a document whose kind Dispatch left out at the cut", () => {
  for (const shape of ["bytes", "picture"] as const) {
    test(`a ${shape} picture line names its kind left out in words, and a file's kind as before`, async () => {
      const scenario = producer.scenarios[shape];
      const recorded = replay(producer);
      const client = new DispatchClient(
        "http://dispatch.test",
        bearerCredential("secret"),
        recorded.fetch
      );
      const address = (slug: string) => `dispatch://${scenario.issue}/artifact/${slug}@v1`;
      const read = await readPictures(
        client,
        [address(scenario.slug), address("data-txt")],
        undefined,
        new ReadCut(producer.cut)
      );

      expect(read.lines).toEqual([
        "Pictures:",
        `- not shown: ${address(scenario.slug)} (plan.md's kind is left out at ${producer.cut}, so it is not shown as a picture)`,
        `- not shown: ${address("data-txt")} (data.txt is a file, not a picture)`,
      ]);
      expect(read.images).toEqual([]);
      expect(recorded.requests.some((route) => route.includes("/versions/"))).toBe(false);
    });
  }

  test("the current server's picture cases print the base CLI's actual picture-result lines", async () => {
    const scenario = base.scenarios.picture;
    const recorded = replay(base, "picture-issue");
    const client = new DispatchClient(
      "http://dispatch.test",
      bearerCredential("secret"),
      recorded.fetch
    );
    const addresses = [scenario.slug, "data-txt"].map(
      (slug) => `dispatch://${scenario.issue}/artifact/${slug}@v1`
    );
    const read = await readPictures(client, addresses, undefined, new ReadCut(base.cut));
    expect(base.runs["picture-issue"]?.picture_lines.length).toBe(3);
    expect(read.lines).toEqual(base.runs["picture-issue"]?.picture_lines);
    expect(read.images).toEqual([]);
  });
});

describe("the current server's answers keep the base reader's output", () => {
  for (const name of READER_CASES) {
    test(`${name}: stdout, stderr and exit match the real base dispatch.js`, async () => {
      const result = await runCapturedCli(base, name, makeDirectory());
      const expected = base.runs[name];
      if (expected === undefined) throw new Error(`Missing base invocation ${name}`);
      expect({ code: result.code, stdout: result.stdout, stderr: result.stderr }).toEqual(
        outputOf(expected)
      );
    });
  }
});

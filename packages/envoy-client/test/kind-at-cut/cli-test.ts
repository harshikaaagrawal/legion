import { readFileSync } from "node:fs";
import { fixtureSecret } from "@legion/test-fixtures/fixture-secret";
import { runDispatchCli } from "../../src/dispatch-cli";
import { resetAdviceMemory } from "../../src/dispatch-execute";
import { readerEnvironment } from "./reader";
import { type Capture, replay } from "./recordings";

/** Exercise this reader with one actual base CLI invocation and the producer's HTTP answers. */
export async function runCapturedCli(
  capture: Capture,
  name: string,
  state: string
): Promise<{
  code: number;
  stdout: string;
  stderr: string;
  requests: string[];
}> {
  const recorded = replay(capture, name);
  const run = capture.runs[name];
  if (run === undefined) throw new Error(`No captured base CLI invocation ${name}`);
  const output: Buffer[] = [];
  let stderr = "";
  resetAdviceMemory();
  const code = await runDispatchCli(
    run.argv,
    readerEnvironment(state, run.dispatch_url, fixtureSecret("dsp")),
    {
      stdout: (text) => output.push(Buffer.from(text)),
      stdoutBytes: (bytes) => output.push(Buffer.from(bytes)),
      stderr: (text) => {
        stderr += text;
      },
      readText: (path) => readFileSync(path, "utf8"),
      cwd: state,
      fetchImpl: recorded.fetch,
    }
  );
  return {
    code,
    stdout: Buffer.concat(output).toString("utf8"),
    stderr,
    requests: recorded.requests,
  };
}

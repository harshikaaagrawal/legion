import { mkdirSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { parseArgs } from "node:util";
import { fixtureSecret } from "@legion/test-fixtures/fixture-secret";
import { timeLeft } from "@legion/test-fixtures/wait";
import { lifetime } from "./lifetime";
import { runBundle } from "./reader";
import { loadCaptureFile, replay } from "./recordings";

const { values } = parseArgs({
  options: {
    capture: { type: "string" },
    bundle: { type: "string" },
    out: { type: "string" },
  },
});
if (!values.capture || !values.bundle || !values.out) {
  throw new Error(
    "Use replay.ts --capture <capture.json> --bundle <retained-dispatch.js> --out <dir>"
  );
}
timeLeft();
const capture = loadCaptureFile(resolve(values.capture));
const out = resolve(values.out);
mkdirSync(out, { recursive: true });
if (readdirSync(out).length !== 0) throw new Error(`Replay output ${out} must be empty`);
// A signal stops the replay at any await: the reader it runs is stopped, the directory is removed,
// and no reader starts after (lifetime.ts). The handlers stay installed until that stop ends, so a
// repeated signal joins it and keeps the first signal's exit status.
const owner = lifetime("the kind-at-cut replay");
const work = mkdtempSync(join(tmpdir(), "kind-at-cut-replay-"));
owner.hold("making the replay's directory", async () =>
  rmSync(work, { recursive: true, force: true })
);
const commands = Object.fromEntries(
  Object.entries(capture.runs).map(([name, run]) => [name, run.argv])
);
const recordings = new Map(Object.keys(commands).map((name) => [name, replay(capture, name)]));
let stoppedBy: "SIGINT" | "SIGTERM" | undefined;
const onSignal = (signal: "SIGINT" | "SIGTERM") => {
  if (stoppedBy !== undefined) return;
  stoppedBy = signal;
  void owner.stop().then(
    () => process.exit(signal === "SIGINT" ? 130 : 143),
    (error) => {
      console.error(error);
      process.exit(1);
    }
  );
};
const interrupted = () => onSignal("SIGINT");
const terminated = () => onSignal("SIGTERM");
process.on("SIGINT", interrupted);
process.on("SIGTERM", terminated);
try {
  const result = await runBundle(
    resolve(values.bundle),
    commands,
    work,
    fixtureSecret("dsp"),
    async (source, method, route) => {
      const recording = recordings.get(source);
      if (recording === undefined) throw new Error(`No recorded command ${source}`);
      return recording.exchange(method, route);
    },
    owner
  );
  writeFileSync(
    join(out, "replay.json"),
    `${JSON.stringify(
      {
        server_commit: capture.server.commit,
        captured_base_reader: capture.base_reader,
        ...result,
      },
      null,
      2
    )}\n`
  );
  if (result.failures.length !== 0) throw new Error(result.failures.join("\n"));
  console.log(`Replayed ${capture.server.commit}: ${join(out, "replay.json")}`);
} finally {
  await owner.stop();
  process.off("SIGINT", interrupted);
  process.off("SIGTERM", terminated);
}

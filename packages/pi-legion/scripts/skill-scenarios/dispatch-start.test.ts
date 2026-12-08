import { expect, test } from "bun:test";
import { copyFileSync, mkdirSync, writeFileSync } from "node:fs";
import path from "node:path";
import { spawnWithin } from "@legion/test-fixtures/row-clock";
import { temporaryDirectory } from "@legion/test-fixtures/temporary-directories";
import { scriptFunctions } from "../../../../scripts/e2e/lib/script-functions";
import { RIG_STEP, rowLimit } from "./test-limit";

const root = path.resolve(import.meta.dir, "../../../..");
const rig = scriptFunctions(path.join(import.meta.dir, "rig.sh"));
const library = path.join(root, "scripts/e2e/lib/rig.sh");
const work = temporaryDirectory("dispatch-start");

test(
  "start_dispatch builds the label's server before the readiness wait starts",
  () => {
    const checkout = path.join(work, "label");
    const e2e = path.join(checkout, "packages/dispatch/e2e");
    const bin = path.join(work, "bin");
    mkdirSync(e2e, { recursive: true });
    mkdirSync(path.join(checkout, "packages/envoy"));
    mkdirSync(bin);
    mkdirSync(path.join(work, "logs"));
    copyFileSync(
      path.join(root, "packages/dispatch/e2e/run-server.sh"),
      path.join(e2e, "run-server.sh")
    );
    // Refuse a build after the service is launched, before the readiness wait. Marking before
    // the fork makes the ordering failure independent of which process the scheduler runs first.
    writeFileSync(
      path.join(bin, "go"),
      '#!/bin/bash\n[ ! -e "$READINESS_MARKER" ] || { echo "the build consumed the readiness wait" >&2; exit 1; }\ncp "$FIXTURE_SERVER" "$3"\nchmod +x "$3"\n',
      { mode: 0o755 }
    );
    const server = path.join(work, "server");
    writeFileSync(
      server,
      "#!/bin/bash\necho 'msg=\"dispatch: listening\" addr=127.0.0.1:8123'\nexec sleep 60\n",
      {
        mode: 0o755,
      }
    );
    writeFileSync(path.join(bin, "curl"), "#!/bin/bash\nexit 0\n", { mode: 0o755 });
    const result = spawnWithin(
      { ...RIG_STEP, part: "start_dispatch with a compiler outside the readiness wait" },
      [
        "bash",
        "-euc",
        [
          "root=$1 work=$2 evidence=$2 dispatch_pid=''",
          '. "$3"',
          rig("fail"),
          rig("start_dispatch"),
          scriptFunctions(library)("start_process").replace(/^start_process/, "launch_process"),
          'start_process() { : >"$READINESS_MARKER"; launch_process "$@"; }',
          "trap 'stop_tree \"$dispatch_pid\"' EXIT",
          'start_dispatch "postgres:///unused" "$4"',
          'printf "port=%s\\n" "$dispatch_port"',
        ].join("\n"),
        "-",
        root,
        work,
        library,
        checkout,
      ],
      {
        cwd: work,
        env: {
          ...process.env,
          PATH: `${bin}:${process.env.PATH ?? ""}`,
          DISPATCH_E2E_PORT: "8123",
          DISPATCH_E2E_SERVER_BIN: "",
          READINESS_MARKER: path.join(work, "readiness-started"),
          FIXTURE_SERVER: server,
          SKILL_SCENARIOS_TIMEOUT: "5",
        },
      }
    );
    expect({
      code: result.exitCode,
      stdout: result.stdout.toString(),
      stderr: result.stderr.toString(),
    }).toEqual({
      code: 0,
      stdout: "port=8123\n",
      stderr: "",
    });
  },
  rowLimit(RIG_STEP)
);

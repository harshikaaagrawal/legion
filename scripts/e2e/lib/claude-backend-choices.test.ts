import { beforeAll, expect, test } from "bun:test";
import {
  copyFileSync,
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  realpathSync,
  statSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { join } from "node:path";
import { hostGate, hostTool } from "@legion/test-fixtures/host-tools";
import { temporaryDirectory } from "@legion/test-fixtures/temporary-directories";
import { firstInstallationToken } from "./app-logins";
import { ownGroup } from "./own-group";
import { rowWaitMarginMs, rowWaits } from "./row-waits";
import {
  expectNoMissingHelpers,
  nameMissingHelpers,
  scriptAssignments,
  scriptFunctions,
} from "./script-functions";

// The choices claude-backend-tmux.sh makes for the host it runs on. Its rig's Postgres and NATS are
// docker containers where docker is on PATH, and with none a private cluster of legion-testpg and a
// `go run` of the nats-server packages/envoy/go.mod pins, which its teardown stops, and it reads the
// daemon's database in that container or on that cluster (db_value); its Claude Code is the claude
// on PATH, and with none the release a pin directory's lockfile names, installed with `npm ci`; the
// real gh, jj, tmux and bun its daemon's PATH starts with are the ones mise names, and
// where mise pins none, as in a Legion issue pod, the first of each on PATH that is the program
// itself (lib/rig.sh's real_bin_path); and its Oh My Pi panes run LEGION_OMP_PATH where it is set,
// with nothing installed, and the build mise installs for the pin otherwise. In a Legion role's
// process (LEGION_ROLE set) it drops the role's own environment before anything else runs
// (drop_role_environment), and with LEGION_E2E_PROOF_HUMAN_SECRET set its own gh runs the real gh
// under agent-secrets as the proof human, on its PATH alone (route_proof_human_gh), never on the
// daemon's, the listener's or Dispatch's. With no LEGION_E2E_REVIEW_APP_KEY_COMMAND its roles reach
// GitHub by the proxy route (read_role_apps, write_role_apps): both act as the implement App, each
// role's token_command prints a nested agent-secrets run's placeholder narrowed to the smoke
// repository, the App proof and the daemon each run inside an agent-secrets run narrowed to it, and
// each pane's git trusts a copy of the daemon's run's bundle that legion.yaml's pane_env names; with
// one it takes the key route; and the notes name each role's App and profile
// (note_github_route). Before its teardown it writes the agents file its own reading of its step
// records reads (write_step_models_agents), and holds that reading's negative control to a FAIL
// line of the harness claude (read_step_models). Each row runs the script's own functions, taken
// by name (start_postgres, start_nats, stop_rig_services, db_value, resolve_claude_code,
// resolve_omp, drop_role_environment and route_proof_human_gh, with write_legion_config and
// start_dispatch, which write the run's two DSNs, start_daemon, start_listener and start_dispatch,
// which give their service its PATH, the route's functions, write_step_models_agents with
// lib/workflow.sh's claims_list, which it calls, and read_step_models), or lib/rig.sh's
// real_bin_path, under its `set -Eeuo pipefail` with lib/rig.sh sourced first, as the script sources
// it; a route's row sources lib/github-apps.sh, or lib/workflow.sh, which sources it, as the script
// does. The PATH holds the host's real programs and this file's stand-ins for docker, legion-testpg,
// psql, go, npm, claude, mise, agent-secrets and bun, each of which records how it was called; a row
// leaves a stand-in off PATH to take the script down the way a host without that program takes it.
const script = join(import.meta.dir, "..", "claude-backend-tmux.sh");
const rig = join(import.meta.dir, "rig.sh");
const workflow = join(import.meta.dir, "workflow.sh");
const root = join(import.meta.dir, "..", "..", "..");
const fn = scriptFunctions(script);
const assignment = scriptAssignments(script);
const functions = [
  ...[
    "start_postgres",
    "start_nats",
    "stop_rig_services",
    "db_value",
    "resolve_claude_code",
    "resolve_omp",
    "drop_role_environment",
    "single_quoted",
    "route_proof_human_gh",
    "write_legion_config",
    "start_listener",
    "start_dispatch",
    "start_daemon",
    "read_role_apps",
    "write_role_apps",
    "note_github_route",
    "write_step_models_agents",
    "read_step_models",
  ].map(fn),
  scriptFunctions(workflow)("claims_list"),
].join("\n");
// The globals those functions read and set, as the script assigns them before any of them runs:
// repo among them, which a comment of legion.yaml names, and role_issue, read from LEGION_ISSUE
// before drop_role_environment runs; and lib/workflow.sh's proof_human_login, which the proof
// human's broker reason names.
const globals = [
  ...[
    "pg_container",
    "nats_container",
    "pg_url",
    "testpg_dir",
    "nats_pid",
    "rig_postgres",
    "rig_nats",
    "claude_code_pin",
    "repo",
    "role_issue",
    "rig_path",
    "proof_human_bin",
    "github_route",
    "airlock_bundle",
  ].map(assignment),
  scriptAssignments(workflow)("proof_human_login"),
].join("\n");

// What the docker branch runs: the pgvector image with pg_textsearch 1.3.1 preloaded, and the NATS
// image lib/nats-image.sh reads from testnats.HubImage. The Postgres image is read from the script's
// own docker run, so no registry name is written here (.github/scripts/check-ci-images.sh refuses
// one outside CI's images), and the docker row holds it to this digest, the one
// .github/ci-images.yaml's pgvector-textsearch row names.
const pgvectorDigest = "sha256:f3132e7720936689d36686dec48fda7c61e39e159391d729b5f3bd314caba3e2";
function pgvectorImage(): string {
  const image = /-p "127\.0\.0\.1::5432" (\S+)/.exec(fn("start_postgres"))?.[1];
  if (image === undefined) throw new Error("start_postgres runs no Postgres container on 5432");
  return image;
}
function natsImage(): string {
  const go = readFileSync(
    join(root, "packages", "envoy", "internal", "testnats", "nats.go"),
    "utf8"
  );
  const image = /^const HubImage = "(.*)"$/m.exec(go)?.[1];
  if (image === undefined)
    throw new Error("packages/envoy/internal/testnats/nats.go has no HubImage");
  return image;
}
// The nats-server release the stand-in go reads from go.mod, and the Claude Code release the
// stand-in pin directory pins, with another that a binary of the wrong release prints.
const natsVersion = "v2.15.1";
const pinnedClaude = "1.2.3";
const otherClaude = "1.2.4";
// The ports the stand-in docker reports for the two containers and the stand-in nats-server logs.
// Nothing listens on them and nothing dials them: a row reads them back as the ports the script took
// from what docker and the server reported.
const reportedPgPort = "15432";
const reportedNatsPort = "14222";
// The Claude Code platform package the script installs on this host, by `uname -m`.
const platform = process.arch === "arm64" ? "linux-arm64" : "linux-x64";

// The host's real programs a row's PATH holds: the harness's, lib/rig.sh's, the functions' and the
// stand-ins'. perl starts each row in a process group of its own (ownGroup). The GitHub route's rows
// add the programs lib/github-apps.sh's key mint and the proxy route's token command run, and bun,
// which reads the Oh My Pi profile's settings for the agents file. A host without one of them skips
// every row outside CI, naming it, and fails each under GITHUB_ACTIONS (hostGate).
const tools = [
  "bash",
  "sh",
  "perl",
  "python3",
  "jq",
  "sed",
  "grep",
  "cat",
  "cp",
  "mkdir",
  "chmod",
  "ln",
  "sleep",
  "readlink",
  "realpath",
  "mktemp",
  "uname",
  "env",
  "timeout",
  "awk",
  "head",
  "tail",
  "tr",
  "wc",
  "mv",
  "rm",
  "dirname",
  "bun",
];
const found = new Map(tools.map((name) => [name, hostTool(name)] as const));
const host = hostGate({ programs: tools });
function tool(name: string): string {
  const path = found.get(name) ?? null;
  if (path === null) throw new Error(`${name} is not on PATH`);
  return path;
}

const dir = temporaryDirectory("claude-backend-choices-test");
// Each PATH directory a row puts together: the host's programs, the stand-ins every row has, and
// docker, claude, a gh that is a wrapper script, as a Legion issue pod's /opt/legion/bin/gh is, and
// a gh that is the program itself (a copy of sleep), each in a directory of its own so a row can
// leave it out. The proof human's rows add agent-secrets, a gh that is the program itself and says
// how it was called (nativeGhBin), and a gh that is the program itself in a directory whose path
// holds a single quote. The GitHub route's rows add the airlock's agent-secrets (airlockBin) and a
// bun that stands in for lib/app-logins.ts (proofBunBin).
const hostBin = join(dir, "host");
const standIns = join(dir, "stand-ins");
const dockerBin = join(dir, "docker-bin");
const claudeBin = join(dir, "claude-bin");
const wrapperBin = join(dir, "wrapper-bin");
const realBin = join(dir, "real-bin");
const agentSecretsBin = join(dir, "agent-secrets-bin");
const nativeGhBin = join(dir, "native-gh-bin");
const quoteGhBin = join(dir, "quote'gh-bin");
const airlockBin = join(dir, "airlock-bin");
const proofBunBin = join(dir, "proof-bun-bin");
// The daemon a route's row starts in place of the run's legion, which records how it was started,
// and the legion whose `claims list` the agents file's row reads, which prints STAND_IN_CLAIMS.
const standInDaemon = join(dir, "stand-in-daemon");
const claimsLegion = join(dir, "claims-legion");
// The checkout root a reading's row names as root, whose scripts/e2e/step-models-check.sh prints
// what the row wrote to the run's plain.txt, and with --lower-one its lowered.txt.
const stepModelsRoot = join(dir, "step-models-root");
// The proxy address the airlock's agent-secrets gives the command it runs. Nothing listens there.
const airlockProxy = "http://airlock.internal.example:3128";
/** The placeholder the airlock's agent-secrets puts in the variable of PROFILE. */
const placeholder = (profile: string) => `agent-secrets-placeholder-${profile}`;
// Every long-lived stand-in process (legion-testpg's server, the nats-server go runs) runs this
// copy of sleep, so a row's cleanup knows them by the kernel's record of what they run.
const server = join(dir, "stand-in-server");
// The program the stand-in go runs for `go run`: a nats-server that logs the two lines the script
// waits for and then runs on.
const natsServer = join(dir, "nats-server");
// The gh the stand-in mise names as its own where a row has it pin one (STAND_IN_MISE_WHICH),
// another copy of sleep.
const miseGh = join(dir, "mise-gh");
// The Oh My Pi a row names as LEGION_OMP_PATH, whose --version prints two lines, and the pin the
// Oh My Pi rows name.
const omp = join(dir, "omp");
const ompPin = "github:stand-in/oh-my-pi@1.0.0";
// The pin directory a no-claude row names as claude_code_pin.
const pin = join(dir, "pin");
const pinFiles = {
  "package.json": `${JSON.stringify(
    {
      name: "stand-in-claude-code",
      private: true,
      dependencies: { "@anthropic-ai/claude-code": pinnedClaude },
    },
    null,
    2
  )}\n`,
  "package-lock.json": `${JSON.stringify({ name: "stand-in-claude-code", lockfileVersion: 3, packages: {} })}\n`,
};

const slow = 60_000;
const waits = rowWaits(slow);
// A stand-in that outlives its caller runs for no longer than a row's bound, so a run that Bun's
// timeout ends before its own cleanup leaves nothing running past the row.
const life = String(slow / 1000);

function standIn(path: string, body: string) {
  writeFileSync(path, `#!/bin/sh\n${body}\n`, { mode: 0o755 });
}

// Nothing below is read by a run that will not happen, so a host that skips builds none of it; and
// it is built in a hook below the one the reservation registered, so a run that selects no row of
// this file builds none of it either.
beforeAll(() => {
  if (host.missing) return;
  for (const made of [
    hostBin,
    standIns,
    dockerBin,
    claudeBin,
    wrapperBin,
    realBin,
    agentSecretsBin,
    nativeGhBin,
    quoteGhBin,
    airlockBin,
    proofBunBin,
    pin,
  ]) {
    mkdirSync(made);
  }
  for (const [name, path] of found) {
    if (path !== null) symlinkSync(path, join(hostBin, name));
  }
  copyFileSync(tool("sleep"), server);
  copyFileSync(tool("sleep"), join(realBin, "gh"));
  copyFileSync(tool("sleep"), miseGh);
  for (const [name, text] of Object.entries(pinFiles)) writeFileSync(join(pin, name), text);
  mkdirSync(join(stepModelsRoot, "scripts", "e2e"), { recursive: true });
  // Its pid is its first record, as docs/testing.md asks of a stand-in the code under test starts.
  standIn(
    natsServer,
    `echo "nats $$" >>"$RECORDS/started"
echo "[$$] [INF] Listening for client connections on 127.0.0.1:$STAND_IN_NATS_PORT"
echo "[$$] [INF] Server is ready"
exec "$STAND_IN_SERVER" "$STAND_IN_LIFE"`
  );
  // ensure starts a server that runs on after it returns and keeps its pid in the data directory
  // it was named, as a cluster's postmaster.pid is there, and stop stops the server of the
  // directory it is named, only while that pid still runs the stand-in server.
  standIn(
    join(standIns, "legion-testpg"),
    `printf '%s dir=%s dsn=%s\\n' "$1" "\${LEGION_TESTPG_DIR-<unset>}" "\${LEGION_TEST_PG_DSN-<unset>}" >>"$RECORDS/legion-testpg"
case $1 in
ensure)
  mkdir -p "$LEGION_TESTPG_DIR"
  "$STAND_IN_SERVER" "$STAND_IN_LIFE" </dev/null >/dev/null 2>&1 &
  echo "$!" >"$LEGION_TESTPG_DIR/server.pid"
  echo "postgres $!" >>"$RECORDS/started"
  ;;
stop)
  pid=$(cat "$LEGION_TESTPG_DIR/server.pid") || exit 1
  [ "$(readlink "/proc/$pid/exe")" = "$STAND_IN_SERVER" ] && kill "$pid"
  ;;
*) exit 2 ;;
esac`
  );
  // psql records its arguments and prints STAND_IN_PSQL_VALUE where a row sets it, the one bare
  // value a `-tA` query of one row and one column prints.
  standIn(
    join(standIns, "psql"),
    `printf '%s\\n' "$*" >>"$RECORDS/psql"
[ -z "\${STAND_IN_PSQL_VALUE-}" ] || printf '%s\\n' "$STAND_IN_PSQL_VALUE"`
  );
  // go list answers the stand-in release, and go run runs the stand-in nats-server as its child and
  // waits on it, as go run waits on the program it built.
  standIn(
    join(standIns, "go"),
    `printf '%s\\n' "$*" >>"$RECORDS/go"
if [ "$1" = run ]; then
  shift 2
  "$STAND_IN_NATS" "$@"
  exit
fi
case " $* " in *" list -m "*) echo ${natsVersion}; exit 0 ;; esac
exit 2`
  );
  // npm ci leaves what the real install leaves with its scripts skipped: the platform package's
  // claude, here printing STAND_IN_CLAUDE_VERSION and recording each run, and the placeholder
  // node_modules/.bin/claude that only the skipped postinstall would replace.
  standIn(
    join(standIns, "npm"),
    `printf '%s\\t%s\\n' "$(pwd -P)" "$*" >>"$RECORDS/npm"
[ "$1" = ci ] || exit 2
package=node_modules/@anthropic-ai/claude-code-$STAND_IN_PLATFORM
mkdir -p "$package" node_modules/.bin
printf '#!/bin/sh\\nprintf "%%s\\\\n" "$*" >>"$RECORDS/claude"\\necho "%s (Claude Code)"\\n' "$STAND_IN_CLAUDE_VERSION" >"$package/claude"
printf '#!/bin/sh\\necho "the placeholder claude: its postinstall never ran" >&2\\nexit 1\\n' >node_modules/.bin/claude
chmod 0755 "$package/claude" node_modules/.bin/claude`
  );
  // docker answers as far as the script asks: a container id for each run, the host port of each
  // container, a ready NATS log, STAND_IN_PSQL_VALUE for a psql it execs where a row sets it, and
  // success for the rest.
  standIn(
    join(dockerBin, "docker"),
    `printf '%s\\n' "$*" >>"$RECORDS/docker"
case $1 in
run) echo 0123456789abcdef ;;
port)
  case $3 in
  5432/tcp) echo "0.0.0.0:$STAND_IN_PG_PORT" ;;
  4222/tcp) echo "0.0.0.0:$STAND_IN_NATS_PORT" ;;
  esac
  ;;
logs) echo "[1] [INF] Server is ready" ;;
exec) [ "$3" != psql ] || [ -z "\${STAND_IN_PSQL_VALUE-}" ] || printf '%s\\n' "$STAND_IN_PSQL_VALUE" ;;
esac
exit 0`
  );
  standIn(join(claudeBin, "claude"), 'echo "the claude on PATH"');
  // The pod's wrapper hands each call to `legion gh`; this one records it.
  standIn(join(wrapperBin, "gh"), `printf '%s\\n' "$*" >>"$RECORDS/gh-wrapper"`);
  // mise which names STAND_IN_MISE_WHICH where a row sets it, fails with STAND_IN_MISE_FAILS on
  // stderr where a row sets that, and otherwise fails as a mise with no pin for the tool does, in
  // mise 2026.8.12's words; mise ls --current --missing prints STAND_IN_MISE_MISSING, a pin mise
  // has not installed, where a row sets it, and nothing otherwise; mise where finds no build
  // installed, and mise install succeeds.
  standIn(
    join(standIns, "mise"),
    `printf '%s\\n' "$*" >>"$RECORDS/mise"
case $1 in
which)
  if [ -n "\${STAND_IN_MISE_WHICH-}" ]; then echo "$STAND_IN_MISE_WHICH"; exit 0; fi
  if [ -n "\${STAND_IN_MISE_FAILS-}" ]; then echo "$STAND_IN_MISE_FAILS" >&2; exit 1; fi
  echo "mise ERROR $2 is not a mise bin. Perhaps you need to install it first." >&2
  echo "mise ERROR Version: 2026.8.12 linux-x64 (2026-08-24)" >&2
  echo "mise ERROR Run with --verbose or MISE_VERBOSE=1 for more information" >&2
  exit 1
  ;;
ls) [ -z "\${STAND_IN_MISE_MISSING-}" ] || echo "$STAND_IN_MISE_MISSING"; exit 0 ;;
where) echo "not installed" >&2; exit 1 ;;
install) exit 0 ;;
esac
exit 2`
  );
  standIn(
    omp,
    `printf '%s\\n' "$*" >>"$RECORDS/omp"
echo "omp/9.9.9"
echo "a second line"`
  );
  // agent-secrets records its arguments, one a line, puts a placeholder in the variable its first
  // argument names, as the real client does for a proxy profile, and runs the command after `--`.
  standIn(
    join(agentSecretsBin, "agent-secrets"),
    `printf '%s\\n' "$@" >>"$RECORDS/agent-secrets"
name=$1
while [ "$#" -gt 0 ] && [ "$1" != -- ]; do shift; done
shift
export "$name=placeholder:$name"
exec "$@"`
  );
  // The gh that says how it was called is a copy of env, a program itself as first_native requires,
  // so it runs its first argument, the stand-in api beside it, with the rest: api records those
  // arguments, GH_TOKEN and GH_CONFIG_DIR as it got them, and answers as the viewer.
  copyFileSync(tool("env"), join(nativeGhBin, "gh"));
  standIn(
    join(nativeGhBin, "api"),
    `printf '%s\\t%s\\t%s\\n' "$*" "\${GH_TOKEN-<unset>}" "\${GH_CONFIG_DIR-<unset>}" >>"$RECORDS/gh"
echo "the real gh's viewer"`
  );
  copyFileSync(tool("sleep"), join(quoteGhBin, "gh"));
  // The airlock's agent-secrets records, one JSON line a run, its arguments and what it gives the
  // command after `--`: the placeholder `agent-secrets-placeholder-<profile>` in the variable of the
  // profile its first argument names, the proxy's address in HTTPS_PROXY, and in GIT_SSL_CAINFO a
  // certificate bundle of the run's own, a file it writes; then it runs that command, by exec, as
  // the real client does. Its arguments reach jq NUL-delimited on stdin, since jq reads an
  // argument after `--args` that begins with `-` as an option of its own.
  standIn(
    join(airlockBin, "agent-secrets"),
    `name=$1
bundle=$(mktemp "$RECORDS/airlock-bundle.XXXXXX")
printf 'the stand-in airlock bundle of run %s of %s\\n' "$$" "$name" >"$bundle"
printf '%s\\0' "$@" | jq -cRs --arg name "$name" --arg placeholder "agent-secrets-placeholder-$name" --arg proxy ${airlockProxy} --arg bundle "$bundle" \\
  '{argv: split("\\u0000")[:-1], env: {($name): $placeholder, HTTPS_PROXY: $proxy, GIT_SSL_CAINFO: $bundle}}' >>"$RECORDS/airlock"
while [ "$#" -gt 0 ] && [ "$1" != -- ]; do shift; done
shift
export "$name=agent-secrets-placeholder-$name" HTTPS_PROXY=${airlockProxy} GIT_SSL_CAINFO="$bundle"
exec "$@"`
  );
  // The bun lib/github-apps.sh's check_github_apps runs lib/app-logins.ts with: it records its
  // arguments and the placeholder and proxy it was given, and answers with STAND_IN_LOGINS.
  standIn(
    join(proofBunBin, "bun"),
    `printf '%s\\n' "$*" >>"$RECORDS/bun"
jq -cn '{GITHUB_WRITE: env.GITHUB_WRITE, HTTPS_PROXY: env.HTTPS_PROXY}' >>"$RECORDS/bun-env"
printf '%s\\n' "$STAND_IN_LOGINS"`
  );
  // The daemon records its arguments, the placeholder, proxy and bundle it was given, and what the
  // fixed path STAND_IN_AIRLOCK_COPY held when it started.
  standIn(
    standInDaemon,
    `printf '%s\\n' "$@" >"$RECORDS/legion-argv"
jq -cn '{GITHUB_WRITE: env.GITHUB_WRITE, HTTPS_PROXY: env.HTTPS_PROXY, GIT_SSL_CAINFO: env.GIT_SSL_CAINFO}' >"$RECORDS/legion-env"
[ ! -e "$STAND_IN_AIRLOCK_COPY" ] || cp -- "$STAND_IN_AIRLOCK_COPY" "$RECORDS/bundle-at-start"`
  );
  standIn(
    claimsLegion,
    `printf '%s\\n' "$*" >>"$RECORDS/legion"
exec cat -- "$STAND_IN_CLAIMS"`
  );
  standIn(
    join(stepModelsRoot, "scripts", "e2e", "step-models-check.sh"),
    `case " $* " in
*" --lower-one "*) cat -- "$LEGION_E2E_RUN/lowered.txt"; exit 1 ;;
esac
cat -- "$LEGION_E2E_RUN/plain.txt"`
  );
});

interface Run {
  code: number | null;
  out: string;
  err: string;
  // Each `fact NAME VALUE` the row printed.
  facts: Map<string, string>;
  // The run's own directory: its work directory is work/ and its stand-ins' records records/.
  run: string;
}

// run runs BODY after lib/rig.sh, the script's globals and its functions, in a shell whose PATH is
// the directories given, with a run directory of its own: the script's $work and $evidence are
// under it, and each stand-in appends to a file of its name under $RECORDS. `fact NAME VALUE`
// prints what a row reads back, and `await_gone PID WHAT` says whether PID has ended. Each wait
// ends at until_true_deadline, the end of the row's waits (lib/row-waits.ts), and every process the
// row started goes when BODY ends: the go run by stop_tree (lib/process-tree.sh), which signals it
// only while its parent is this shell, and each stand-in server by its recorded pid, only while
// that pid runs the stand-in server.
function run(body: string, path: string[], vars: Record<string, string> = {}): Run {
  const prelude = `set -Eeuo pipefail
${nameMissingHelpers(script)}
trap 'printf "FAIL line %s exited %s: %s\\n" "$LINENO" "$?" "$BASH_COMMAND" >&2' ERR
root=${JSON.stringify(root)} timeout_hook=
note() { printf 'note: %s\\n' "$*"; }
fail() { printf 'fail: %s\\n' "$*" >&2; exit 1; }
fact() { printf '%s=%s\\n' "$1" "$2"; }
. ${JSON.stringify(rig)}
until_true_deadline=$((SECONDS + ${waits.secondsLeft()}))
run=$(realpath -e -- "$(mktemp -d "$SCRATCH/run.XXXXXX")")
work=$run/work evidence=$run/evidence
export RECORDS=$run/records
mkdir -p "$work" "$evidence/logs" "$RECORDS"
fact run "$run"
${globals}
${functions}
cleanup_row() {
  local what pid
  stop_tree "$nats_pid" || :
  [ -f "$RECORDS/started" ] || return 0
  while read -r what pid; do
    if [ "$(readlink "/proc/$pid/exe" || :)" = "$STAND_IN_SERVER" ]; then kill -KILL "$pid" || :; fi
  done <"$RECORDS/started"
}
# The shell's own notice of each job the trap stops goes nowhere: it is no output of a row.
trap '{ cleanup_row; } 2>/dev/null' EXIT
# await_gone PID WHAT prints \`stopped: WHAT\` once PID has ended, a zombie included (proc_start
# prints nothing for one), and \`still running: WHAT\` if it has not by the end of the row's waits.
await_gone() {
  while [ -n "$(proc_start "$1")" ]; do
    if [ "$SECONDS" -ge "$until_true_deadline" ]; then
      printf 'still running: %s\\n' "$2"
      return 0
    fi
    sleep 0.05
  done
  printf 'stopped: %s\\n' "$2"
}
`;
  // The harness shell, and so every process it starts, runs in a process group of its own
  // (ownGroup): stop_tree stops what it ends with SIGSTOP first, and a stopped member of the test
  // runner's own group hangs the runner up where that group is orphaned, as in a Legion pod.
  const result = Bun.spawnSync(ownGroup([tool("bash"), "-c", `${prelude}\n${body}`]), {
    env: {
      PATH: path.join(":"),
      SCRATCH: dir,
      STAND_IN_SERVER: realpathSync(server),
      STAND_IN_NATS: natsServer,
      STAND_IN_LIFE: life,
      STAND_IN_PG_PORT: reportedPgPort,
      STAND_IN_NATS_PORT: reportedNatsPort,
      STAND_IN_PLATFORM: platform,
      STAND_IN_CLAUDE_VERSION: pinnedClaude,
      ...vars,
    },
    stdout: "pipe",
    stderr: "pipe",
    // A wait the row's deadline does not bound (await_start's own limit) ends with the row.
    timeout: slow - rowWaitMarginMs / 2,
  });
  const out = result.stdout.toString();
  const err = result.stderr.toString();
  expectNoMissingHelpers(out, err);
  const facts = new Map<string, string>();
  for (const [, name = "", value = ""] of out.matchAll(/^([a-z_]+)=(.*)$/gm))
    facts.set(name, value);
  return { code: result.exitCode, out, err, facts, run: facts.get("run") ?? "" };
}

// records(r, name) is each call the stand-in NAME recorded in the run, one a line; none when it was
// never called.
function records(r: Run, name: string): string[] {
  const file = join(r.run, "records", name);
  return existsSync(file) ? readFileSync(file, "utf8").trimEnd().split("\n") : [];
}

// One run of the airlock's agent-secrets: its arguments, and what it gave the command it ran.
interface AirlockRun {
  argv: string[];
  env: Record<string, string>;
}
// airlockRuns(file) is each run the airlock's agent-secrets recorded in FILE, in order; none when it
// never ran.
function airlockRuns(file: string): AirlockRun[] {
  if (!existsSync(file)) return [];
  return readFileSync(file, "utf8")
    .trimEnd()
    .split("\n")
    .map((line) => JSON.parse(line) as AirlockRun);
}

// The parts of the legion.yaml a row's write_legion_config wrote that the route's rows read.
interface LegionYaml {
  github_apps?: Record<string, unknown>;
  runtime?: { tmux?: { pane_env?: Record<string, string> } };
}
function legionYaml(r: Run): LegionYaml {
  return Bun.YAML.parse(readFileSync(join(r.run, "work", "legion.yaml"), "utf8")) as LegionYaml;
}
// roleApp(r, role) is github_apps' entry of ROLE in the run's legion.yaml.
function roleApp(r: Run, role: string): Record<string, unknown> {
  return (legionYaml(r).github_apps?.[role] ?? {}) as Record<string, unknown>;
}

// The DSNs the run would write: legion.yaml's postgres_dsn (write_legion_config) and Dispatch's
// DATABASE_URL (start_dispatch, whose start_held stands in to print it and whose wait has nothing
// to wait for).
const dsns = `project=CC1 port_daemon=1 state=$work/state pin=0 port_listener=2 port_dispatch=3 model_base_url= dispatch_pid=
app_key_unsets=() dispatch_identity_dispatch_env=()
: >"$work/github-apps.yaml"
printf 'stand-in\\n' >"$work/dispatch-token"
printf 'stand-in\\n' >"$work/envoy-token"
write_legion_config
fact legion_dsn "$(sed -n 's/^postgres_dsn: //p' "$work/legion.yaml")"
fact dispatch_dsn "$(start_held() { printf '%s' "$DATABASE_URL"; }; await_start() { :; }; start_dispatch)"`;

// The PATH the run's three long-lived services are given: start_daemon's daemon, start_listener's
// listener and start_dispatch's Dispatch, each started by a stand-in of lib/rig.sh's start_kept or
// start_held that reads the command it is handed and starts nothing, as dsns' start_held does. A
// service's PATH is the last PATH= its command sets, its env's, or with none the driver's own, which
// it would inherit; each prints as the fact <service>_path.
const services = `realbin=$work/realbin omp_home=$work/omp-home profile=stand-in claude_bin=$work/claude
pg_url=postgres://stand-in@127.0.0.1:1 port_daemon=1 port_nats=2 port_listener=3 port_dispatch=4
daemon_pid= listener_pid= dispatch_pid= app_key_unsets=() dispatch_identity_listener_env=() dispatch_identity_dispatch_env=()
printf 'stand-in\\n' >"$work/envoy-token"
printf 'stand-in\\n' >"$work/dispatch-token"
keep_port() { :; }
write_legion_config() { :; }
await_start() { :; }
given_path() {
  local service=$1 arg path=$PATH
  for arg; do
    case $arg in PATH=*) path=\${arg#PATH=} ;; esac
  done
  fact "\${service}_path" "$path"
}
start_held() { given_path "$@"; }
start_kept() { given_path "$@"; }
start_daemon
start_listener
start_dispatch`;

host.describe("the rig's Postgres and NATS", () => {
  test(
    "with no docker: legion-testpg's own cluster and a go run of the pinned nats-server, both stopped by the teardown",
    () => {
      const r = run(
        `start_postgres
start_nats
fact port_pg "$port_pg"
fact port_nats "$port_nats"
fact testpg_dir "$testpg_dir"
fact rig "Postgres: $rig_postgres; NATS: $rig_nats"
${dsns}
pg_server=$(sed -n 's/^postgres //p' "$RECORDS/started")
nats_server=$(sed -n 's/^nats //p' "$RECORDS/started")
for p in "$pg_server" "$nats_pid" "$nats_server"; do
  [ -n "$(proc_start "$p")" ] || fail "pid $p had ended before stop_rig_services"
done
stop_rig_services
await_gone "$pg_server" "the Postgres server legion-testpg ensure started"
await_gone "$nats_pid" "the go run of nats-server"
await_gone "$nats_server" "the nats-server go run ran"`,
        [standIns, hostBin]
      );
      expect(r.err).not.toMatch(/^(FAIL|fail:)/m);
      expect(r.code).toBe(0);
      const work = join(r.run, "work");
      const port = r.facts.get("port_pg") ?? "";
      expect(port).toMatch(/^[1-9]\d*$/);
      // Postgres: a cluster in a data directory under the run's work directory, on the loopback
      // port the DSN names, for legion_e2ecc with no password, and its dispatch database made
      // through that DSN.
      const testpgDir = r.facts.get("testpg_dir") ?? "";
      expect(testpgDir.startsWith(`${work}/`)).toBe(true);
      const dsn = `postgres://legion_e2ecc@127.0.0.1:${port}`;
      expect(records(r, "legion-testpg")[0]).toBe(
        `ensure dir=${testpgDir} dsn=${dsn}/legion?sslmode=disable`
      );
      expect(records(r, "psql")).toEqual([
        `-X -w -tAq ${dsn}/legion?sslmode=disable -c create database dispatch`,
      ]);
      // NATS: the version go.mod pins, read with go list in packages/envoy, run with go run, on
      // the port the server logged.
      expect(records(r, "go")).toEqual([
        `-C ${root}/packages/envoy list -m -f {{.Version}} github.com/nats-io/nats-server/v2`,
        `run github.com/nats-io/nats-server/v2@${natsVersion} -js -a 127.0.0.1 -p -1 -sd ${work}/nats-store`,
      ]);
      expect(r.facts.get("port_nats")).toBe(reportedNatsPort);
      expect(r.facts.get("rig")).toBe(
        `Postgres: legion-testpg's cluster in ${testpgDir} as legion_e2ecc; NATS: go run of nats-server ${natsVersion}`
      );
      // Both DSNs the run writes name that cluster.
      expect(r.facts.get("legion_dsn")).toBe(`${dsn}/legion?sslmode=disable`);
      expect(r.facts.get("dispatch_dsn")).toBe(`${dsn}/dispatch?sslmode=disable`);
      // The teardown stopped both: the server legion-testpg started, by legion-testpg stop on the
      // run's own data directory, and the go run with the nats-server it ran.
      expect(r.out.split("\n").filter((line) => /^(stopped|still running): /.test(line))).toEqual([
        "stopped: the Postgres server legion-testpg ensure started",
        "stopped: the go run of nats-server",
        "stopped: the nats-server go run ran",
      ]);
      expect(records(r, "legion-testpg")).toEqual([
        `ensure dir=${testpgDir} dsn=${dsn}/legion?sslmode=disable`,
        `stop dir=${testpgDir} dsn=<unset>`,
      ]);
    },
    slow
  );

  test(
    "with docker: the docker branch's containers, and no legion-testpg or go run",
    () => {
      const r = run(
        `printf 'stand-in-%s' "$$" >"$work/postgres-password"
fact pg_secret "$(cat "$work/postgres-password")"
start_postgres
start_nats
fact pg_container "$pg_container"
fact nats_container "$nats_container"
fact port_pg "$port_pg"
fact port_nats "$port_nats"
${dsns}
stop_rig_services`,
        [dockerBin, standIns, hostBin]
      );
      expect(r.err).not.toMatch(/^(FAIL|fail:)/m);
      expect(r.code).toBe(0);
      const pg = r.facts.get("pg_container") ?? "";
      // The secret the row wrote as the run's, which the container and the DSNs carry.
      const secret = r.facts.get("pg_secret") ?? "";
      expect(secret).toMatch(/^stand-in-\d+$/);
      const nats = r.facts.get("nats_container") ?? "";
      expect(pg).toMatch(/^legion-e2ecc-pg-\d+$/);
      expect(nats).toMatch(/^legion-e2ecc-nats-\d+$/);
      // The docker branch's Postgres image, CI's copy of the pgvector-textsearch build, by its digest.
      const pgImage = pgvectorImage();
      expect(pgImage.endsWith(`/legion/ci@${pgvectorDigest}`)).toBe(true);
      expect(records(r, "docker")).toEqual([
        `run -d --name ${pg} --cpus 2 --memory 2g --mount type=tmpfs,destination=/var/lib/postgresql ` +
          `-e POSTGRES_USER=legion -e POSTGRES_PASSWORD=${secret} -e POSTGRES_DB=dispatch ` +
          `-p 127.0.0.1::5432 ${pgImage}`,
        `port ${pg} 5432/tcp`,
        `exec ${pg} pg_isready -h 127.0.0.1 -p 5432 -U legion -d dispatch`,
        `exec ${pg} createdb -U legion legion`,
        `run -d --name ${nats} --cpus 1 --memory 512m -p 127.0.0.1::4222 ${natsImage()} -js`,
        `port ${nats} 4222/tcp`,
        `logs ${nats}`,
        `rm -f -v ${pg} ${nats}`,
      ]);
      expect(r.facts.get("port_pg")).toBe(reportedPgPort);
      expect(r.facts.get("port_nats")).toBe(reportedNatsPort);
      // The container's user and the run's secret, on the port docker reported.
      const dsn = `postgres://legion:${secret}@127.0.0.1:${reportedPgPort}`;
      expect(r.facts.get("legion_dsn")).toBe(`${dsn}/legion?sslmode=disable`);
      expect(r.facts.get("dispatch_dsn")).toBe(`${dsn}/dispatch?sslmode=disable`);
      expect(records(r, "legion-testpg")).toEqual([]);
      expect(records(r, "psql")).toEqual([]);
      expect(records(r, "go")).toEqual([]);
    },
    slow
  );

  // db_value's query, as lib/workflow.sh's review_round writes one: one row of one column.
  const query = "select rounds from phases where issue = 'CC1-1'";
  test(
    "with no docker: db_value reads the daemon's database with psql through legion-testpg's DSN, and prints the value it read",
    () => {
      const r = run(
        `start_postgres
fact port_pg "$port_pg"
value=$(db_value ${JSON.stringify(query)})
fact value "$value"`,
        [standIns, hostBin],
        { STAND_IN_PSQL_VALUE: "3" }
      );
      expect(r.err).not.toMatch(/^(FAIL|fail:)/m);
      expect(r.code).toBe(0);
      const dsn = `postgres://legion_e2ecc@127.0.0.1:${r.facts.get("port_pg")}/legion?sslmode=disable`;
      expect(records(r, "psql")).toEqual([
        `-X -w -tAq ${dsn} -c create database dispatch`,
        `-X -w -tAq ${dsn} -c ${query}`,
      ]);
      expect(r.facts.get("value")).toBe("3");
    },
    slow
  );

  test(
    "with docker: db_value runs psql in the Postgres container, as lib/workflow.sh's does, and prints the value it read",
    () => {
      const r = run(
        `value=$(db_value ${JSON.stringify(query)})
fact value "$value"
fact pg_container "$pg_container"`,
        [dockerBin, standIns, hostBin],
        { STAND_IN_PSQL_VALUE: "3" }
      );
      expect(r.err).not.toMatch(/^(FAIL|fail:)/m);
      expect(r.code).toBe(0);
      const pg = r.facts.get("pg_container") ?? "";
      expect(pg).toMatch(/^legion-e2ecc-pg-\d+$/);
      expect(records(r, "docker")).toEqual([`exec ${pg} psql -U legion -d legion -tAc ${query}`]);
      expect(records(r, "psql")).toEqual([]);
      expect(r.facts.get("value")).toBe("3");
    },
    slow
  );
});

host.describe("the Claude Code the run runs", () => {
  const resolve = `claude_code_pin=$PIN claude_bin=
resolve_claude_code
fact claude_bin "$claude_bin"`;

  test(
    "with no claude: the pinned release, installed by npm ci from the pin's lockfile into the work directory, with a cache there that goes once it succeeds, and its binary run",
    () => {
      const r = run(resolve, [standIns, hostBin], { PIN: pin });
      expect(r.err).not.toMatch(/^(FAIL|fail:)/m);
      expect(r.code).toBe(0);
      const install = join(r.run, "work", "claude-code");
      expect(records(r, "npm")).toEqual([
        `${install}\tci --ignore-scripts --omit=dev --no-audit --no-fund --cache ${join(r.run, "work", "npm-cache")}`,
      ]);
      // Nothing reads npm's cache once npm ci has succeeded, so it is gone.
      expect(existsSync(join(r.run, "work", "npm-cache"))).toBe(false);
      for (const [name, text] of Object.entries(pinFiles)) {
        expect(readFileSync(join(install, name), "utf8")).toBe(text);
      }
      const binary = join(
        install,
        "node_modules",
        "@anthropic-ai",
        `claude-code-${platform}`,
        "claude"
      );
      expect(r.facts.get("claude_bin")).toBe(binary);
      // The script ran that binary, to read its version.
      expect(records(r, "claude")).toEqual(["--version"]);
    },
    slow
  );

  test(
    "with no claude: an installed binary of another release than the pin is refused, naming both",
    () => {
      const r = run(resolve, [standIns, hostBin], {
        PIN: pin,
        STAND_IN_CLAUDE_VERSION: otherClaude,
      });
      expect(r.code).toBe(1);
      const refusal = r.err.split("\n").find((line) => line.startsWith("fail: ")) ?? "";
      expect(refusal).toContain(`printed '${otherClaude} (Claude Code)'`);
      expect(refusal).toContain(`${pin}/package.json pins ${pinnedClaude}`);
      expect(r.facts.has("claude_bin")).toBe(false);
    },
    slow
  );

  test(
    "with claude on PATH: the claude on PATH, and no install",
    () => {
      const r = run(resolve, [claudeBin, standIns, hostBin], { PIN: pin });
      expect(r.err).not.toMatch(/^(FAIL|fail:)/m);
      expect(r.code).toBe(0);
      expect(r.facts.get("claude_bin")).toBe(join(claudeBin, "claude"));
      expect(records(r, "npm")).toEqual([]);
      expect(existsSync(join(r.run, "work", "claude-code"))).toBe(false);
    },
    slow
  );
});

host.describe("the real gh the daemon's PATH starts with (lib/rig.sh's real_bin_path)", () => {
  const link = `realbin=$(real_bin_path "$work/realbin" gh)
fact realbin "$realbin"
fact gh "$(readlink "$realbin/gh")"`;

  test(
    "with a mise that pins no gh, as in a Legion issue pod: the first gh on PATH that is the program itself, past a wrapper script",
    () => {
      const r = run(link, [wrapperBin, realBin, standIns, hostBin]);
      expect(r.err).not.toMatch(/^(FAIL|fail:)/m);
      expect(r.code).toBe(0);
      expect(records(r, "mise")).toEqual(["which gh", "ls --current --missing"]);
      expect(r.facts.get("realbin")).toBe(join(r.run, "work", "realbin"));
      expect(r.facts.get("gh")).toBe(realpathSync(join(realBin, "gh")));
      expect(records(r, "gh-wrapper")).toEqual([]);
    },
    slow
  );

  test(
    "with a mise that pins gh: the gh mise names, ahead of every gh on PATH",
    () => {
      const r = run(link, [wrapperBin, realBin, standIns, hostBin], {
        STAND_IN_MISE_WHICH: miseGh,
      });
      expect(r.err).not.toMatch(/^(FAIL|fail:)/m);
      expect(r.code).toBe(0);
      expect(records(r, "mise")).toEqual(["which gh"]);
      expect(r.facts.get("gh")).toBe(miseGh);
    },
    slow
  );

  test(
    "with a mise that pins no gh and no gh on PATH that is the program itself: refused, naming both",
    () => {
      const r = run(link, [wrapperBin, standIns, hostBin]);
      expect(r.code).toBe(1);
      const refusal = r.err.split("\n").find((line) => line.startsWith("fail: ")) ?? "";
      expect(refusal).toContain("real_bin_path: mise which gh failed");
      expect(refusal).toContain(
        `no gh on PATH is the program itself: ${join(wrapperBin, "gh")} is a script`
      );
      expect(r.facts.has("gh")).toBe(false);
    },
    slow
  );

  // A mise that does pin gh and cannot answer for it, under a config it does not trust or cannot
  // read: the run stops, naming mise's own words, and takes no gh of its own choosing, though a gh
  // that is the program itself is on PATH.
  test(
    "with a mise that fails for another reason, as under an untrusted config: refused, naming mise's message, with no link made",
    () => {
      const said = "mise ERROR Config files in /x/mise.toml are not trusted.";
      const r = run(link, [wrapperBin, realBin, standIns, hostBin], { STAND_IN_MISE_FAILS: said });
      expect(r.code).toBe(1);
      const refusal = r.err.split("\n").find((line) => line.startsWith("fail: ")) ?? "";
      expect(refusal).toContain("real_bin_path: mise which gh failed");
      expect(refusal).toContain(said);
      expect(records(r, "mise")).toEqual(["which gh"]);
      expect(readdirSync(join(r.run, "work", "realbin"))).toEqual([]);
      expect(r.facts.has("gh")).toBe(false);
    },
    slow
  );

  // mise says the same words for a bin no pin holds and for a pin it has not installed, so a pin
  // not installed may be gh's: the run stops, naming it.
  test(
    "with a mise that names gh no mise bin while it pins a tool it has not installed: refused, naming that pin, with no link made",
    () => {
      const missing = "gh  2.0.0 (missing)  /x/mise.toml  2.0.0";
      const r = run(link, [wrapperBin, realBin, standIns, hostBin], {
        STAND_IN_MISE_MISSING: missing,
      });
      expect(r.code).toBe(1);
      const refusal = r.err.split("\n").find((line) => line.startsWith("fail: ")) ?? "";
      expect(refusal).toContain("real_bin_path: mise which gh failed");
      expect(refusal).toContain("mise ERROR gh is not a mise bin.");
      expect(refusal).toContain(missing);
      expect(records(r, "mise")).toEqual(["which gh", "ls --current --missing"]);
      expect(readdirSync(join(r.run, "work", "realbin"))).toEqual([]);
      expect(r.facts.has("gh")).toBe(false);
    },
    slow
  );
});

host.describe("the Oh My Pi the run's panes run (resolve_omp)", () => {
  const resolve = `pin=${ompPin}
resolve_omp`;

  test(
    "with LEGION_OMP_PATH set, as in a Legion issue pod: no install of the pin, and a note naming that Oh My Pi and its version",
    () => {
      const r = run(resolve, [standIns, hostBin], { LEGION_OMP_PATH: omp });
      expect(r.err).not.toMatch(/^(FAIL|fail:)/m);
      expect(r.code).toBe(0);
      expect(records(r, "mise")).toEqual([]);
      expect(records(r, "omp")).toEqual(["--version"]);
      expect(r.out.split("\n").filter((line) => line.startsWith("note: "))).toEqual([
        `note: Oh My Pi: LEGION_OMP_PATH=${omp} (omp/9.9.9), in place of ${ompPin}, which the run does not install`,
      ]);
    },
    slow
  );

  test(
    "with LEGION_OMP_PATH unset or empty: mise installs the pin it has no build of",
    () => {
      const unsetOrEmpty: Record<string, string>[] = [{}, { LEGION_OMP_PATH: "" }];
      for (const vars of unsetOrEmpty) {
        const r = run(resolve, [standIns, hostBin], vars);
        expect(r.err).not.toMatch(/^(FAIL|fail:)/m);
        expect(r.code).toBe(0);
        expect(records(r, "mise")).toEqual([`where ${ompPin}`, `install ${ompPin}`]);
        expect(records(r, "omp")).toEqual([]);
      }
    },
    slow
  );
});

host.describe("a Legion role's own environment (drop_role_environment)", () => {
  // A role's own variables, as a Legion issue pod hands them to every process it starts: its Oh My
  // Pi session and profile, its Envoy and Dispatch, its GitHub routing and its Legion role. Every
  // value is a stand-in.
  const role: Record<string, string> = {
    LEGION_ROLE: "implementer",
    LEGION_ISSUE: "ACME-1",
    LEGION_GH_PATH: "/opt/legion/bin/gh",
    LEGION_STATE_DIR: "/legion/scratch/state",
    LEGION_TEST_PG_DSN: "postgres://role@127.0.0.1:5432/role",
    PI_PROFILE: "legion",
    PI_CODING_AGENT_DIR: "/home/role/.omp/profiles/legion/agent",
    PI_CONFIG_FILES: "/legion/role/overlay.yml",
    PI_SESSION_ID: "stand-in-session",
    OMP_PROFILE: "legion",
    OMP_SESSION_STORAGE: "sql",
    OMP_SESSION_SQL_DSN_FILE: "/legion/role/session-dsn",
    OMPCODE: "1",
    ENVOY_URL: "https://envoy.internal.example",
    ENVOY_TOKEN_FILE: "/legion/role/envoy-token",
    DISPATCH_URL: "https://dispatch.internal.example",
    DISPATCH_TOKEN_FILE: "/legion/role/dispatch-token",
    GH_CONFIG_DIR: "/legion/role/gh",
    GH_TOKEN: "",
    GH_HOST: "",
    GIT_CONFIG_COUNT: "1",
    GIT_CONFIG_KEY_0: "credential.https://github.com.helper",
    GIT_CONFIG_VALUE_0: "!legion git-credential",
  };
  // What stays: the run's own inputs, the secrets broker's client, the home, the temporary, mise and
  // cache directories, the proxy, and the GitHub and git names that route nothing.
  const kept: Record<string, string> = {
    LEGION_E2E_MODEL_ROUTE: "key-file",
    LEGION_E2E_PROOF_HUMAN_SECRET: "PROOF_HUMAN_PROFILE",
    LEGION_OMP_PATH: "/opt/omp/bin/omp",
    AGENT_SECRETS_URL: "https://secrets.internal.example",
    AGENT_SECRETS_KEY_DIR: "/legion/role/agent-secrets",
    HOME: "/home/role",
    TMPDIR: dir,
    XDG_CACHE_HOME: "/legion/scratch/cache",
    MISE_DATA_DIR: "/legion/scratch/mise",
    HTTPS_PROXY: "http://proxy.internal.example:3128",
    GOCACHE: "/legion/scratch/cache/go-build",
    BUN_INSTALL_CACHE_DIR: "/legion/scratch/cache/bun",
    GH_PROMPT_DISABLED: "1",
    GIT_AUTHOR_NAME: "stand-in",
  };
  const scrub = `drop_role_environment
fact dropped "\${role_environment_dropped[*]}"
left=$(compgen -e)
fact left "\${left//$'\\n'/ }"
fact home "$HOME"
fact tmpdir "$TMPDIR"
fact path "$PATH"`;

  test(
    "with LEGION_ROLE set, as in a Legion issue pod: the role's own variables are gone, named, and the run's inputs, the broker's client, HOME, PATH and TMPDIR stay",
    () => {
      const r = run(scrub, [standIns, hostBin], { ...role, ...kept });
      expect(r.err).not.toMatch(/^(FAIL|fail:)/m);
      expect(r.code).toBe(0);
      expect((r.facts.get("dropped") ?? "").split(" ").sort()).toEqual(Object.keys(role).sort());
      const left = (r.facts.get("left") ?? "").split(" ");
      for (const name of Object.keys(role)) expect(left).not.toContain(name);
      for (const name of [...Object.keys(kept), "PATH"]) expect(left).toContain(name);
      expect(r.facts.get("home")).toBe(kept.HOME);
      expect(r.facts.get("tmpdir")).toBe(dir);
      expect(r.facts.get("path")).toBe([standIns, hostBin].join(":"));
    },
    slow
  );

  test(
    "with LEGION_ROLE unset, as in an operator's own session on a devbox: nothing is dropped",
    () => {
      const unrolled = Object.fromEntries(
        Object.entries(role).filter(([name]) => name !== "LEGION_ROLE")
      );
      const r = run(scrub, [standIns, hostBin], { ...unrolled, ...kept });
      expect(r.err).not.toMatch(/^(FAIL|fail:)/m);
      expect(r.code).toBe(0);
      expect(r.facts.get("dropped")).toBe("");
      const left = (r.facts.get("left") ?? "").split(" ");
      for (const name of [...Object.keys(unrolled), ...Object.keys(kept), "PATH"]) {
        expect(left).toContain(name);
      }
    },
    slow
  );
});

host.describe("the driver's gh as the proof human (route_proof_human_gh)", () => {
  // A broker proxy profile's name of the rows' own, never a deployment's.
  const profileName = "PROOF_HUMAN_PROFILE";
  // The driver's viewer query, as require_proof_human asks it, under timeout, and its arguments.
  const viewer = `fact login "$(GH_REPO="$repo" timeout 10 gh api graphql -f query='{viewer{login}}' --jq .data.viewer.login)"`;
  const viewerArgs = [
    "api",
    "graphql",
    "-f",
    "query={viewer{login}}",
    "--jq",
    ".data.viewer.login",
  ];
  // A pod's PATH, the wrapper gh first, as /opt/legion/bin leads it, and the real gh after it.
  const podPath = [wrapperBin, nativeGhBin, agentSecretsBin, standIns, hostBin];
  const route = `fact path_before "$PATH"
route_proof_human_gh
fact proof_human_bin "$proof_human_bin"
fact path "$PATH"
fact rig_path "$rig_path"`;

  test(
    "with LEGION_E2E_PROOF_HUMAN_SECRET set, in a role's process: the driver's gh runs the real gh under agent-secrets with the profile's placeholder and a private config, and no service is given its directory",
    () => {
      const r = run(`drop_role_environment\n${route}\n${viewer}\n${services}`, podPath, {
        LEGION_E2E_PROOF_HUMAN_SECRET: profileName,
        LEGION_ROLE: "implementer",
        LEGION_ISSUE: "ACME-1",
      });
      expect(r.err).not.toMatch(/^(FAIL|fail:)/m);
      expect(r.code).toBe(0);
      const work = join(r.run, "work");
      const bin = join(work, "proof-human", "bin");
      const config = join(work, "proof-human", "gh-config");
      const before = r.facts.get("path_before") ?? "";
      expect(before).toBe(podPath.join(":"));
      // The gh is a 0700 file in a 0700 directory under the work directory, first on the driver's
      // PATH, with its 0700 config directory beside it.
      expect(r.facts.get("proof_human_bin")).toBe(bin);
      expect(r.facts.get("path")).toBe(`${bin}:${before}`);
      expect(r.facts.get("rig_path")).toBe(before);
      for (const made of [join(work, "proof-human"), bin, config, join(bin, "gh")]) {
        expect(statSync(made).mode & 0o777).toBe(0o700);
      }
      // agent-secrets got the profile, narrowed to the smoke repository for two hours, with a reason
      // naming the issue the role ran for (read before LEGION_ISSUE was dropped), the Claude Code
      // test deployment, its proof human and the repository, and ran the driver's arguments.
      const argv = records(r, "agent-secrets");
      expect(argv.slice(0, 5)).toEqual([
        profileName,
        "--target",
        "sjawhar/legion-smoke",
        "--ttl",
        "2h",
      ]);
      expect(argv[5]).toBe("--reason");
      const reason = argv[6] ?? "";
      expect(reason).toStartWith("ACME-1: ");
      for (const named of [
        "Claude Code test deployment",
        "sjawhar-agent[bot]",
        "sjawhar/legion-smoke",
      ]) {
        expect(reason).toContain(named);
      }
      expect(argv[7]).toBe("--");
      expect(argv.slice(-viewerArgs.length)).toEqual(viewerArgs);
      // The real gh, past the pod's wrapper, got them with GH_TOKEN the placeholder agent-secrets
      // set and the private config, and its answer reached the driver.
      expect(records(r, "gh-wrapper")).toEqual([]);
      expect(records(r, "gh")).toEqual([
        `${viewerArgs.slice(1).join(" ")}\tplaceholder:${profileName}\t${config}`,
      ]);
      expect(r.facts.get("login")).toBe("the real gh's viewer");
      const said = r.out.split("\n").filter((line) => line.startsWith("note: "));
      expect(said).toHaveLength(1);
      for (const named of [
        `broker proxy profile ${profileName}`,
        "narrowed to sjawhar/legion-smoke",
        `the real gh ${realpathSync(join(nativeGhBin, "gh"))}`,
      ]) {
        expect(said[0]).toContain(named);
      }
      // The daemon, the listener and Dispatch are given the PATH from before, the daemon's behind
      // its real binaries, so none of them, and no pane of the daemon's, finds that gh.
      expect(r.facts.get("daemon_path")).toBe(`${work}/realbin:${before}`);
      expect(r.facts.get("listener_path")).toBe(before);
      expect(r.facts.get("dispatch_path")).toBe(before);
      for (const service of ["daemon", "listener", "dispatch"]) {
        expect((r.facts.get(`${service}_path`) ?? "").split(":")).not.toContain(bin);
      }
    },
    slow
  );

  test(
    "with LEGION_E2E_PROOF_HUMAN_SECRET unset or empty, as on a devbox: no gh of the driver's own, its PATH as it was, and its gh the caller's",
    () => {
      const unsetOrEmpty: Record<string, string>[] = [{}, { LEGION_E2E_PROOF_HUMAN_SECRET: "" }];
      for (const vars of unsetOrEmpty) {
        const r = run(`${route}\n${viewer}\n${services}`, podPath, vars);
        expect(r.err).not.toMatch(/^(FAIL|fail:)/m);
        expect(r.code).toBe(0);
        const work = join(r.run, "work");
        const before = r.facts.get("path_before") ?? "";
        expect(r.facts.get("proof_human_bin")).toBe("");
        expect(r.facts.get("path")).toBe(before);
        expect(r.facts.get("rig_path")).toBe(before);
        expect(existsSync(join(work, "proof-human"))).toBe(false);
        expect(records(r, "gh-wrapper")).toEqual([viewerArgs.join(" ")]);
        expect(records(r, "agent-secrets")).toEqual([]);
        expect(records(r, "gh")).toEqual([]);
        expect(r.out).not.toMatch(/^note: /m);
        expect(r.facts.get("daemon_path")).toBe(`${work}/realbin:${before}`);
        expect(r.facts.get("listener_path")).toBe(before);
        expect(r.facts.get("dispatch_path")).toBe(before);
      }
    },
    slow
  );

  test(
    "a LEGION_E2E_PROOF_HUMAN_SECRET that is no profile name is refused, its value never printed, before anything is written",
    () => {
      const refused = [
        "has-dash",
        "two words",
        "quote'd",
        "dollar$sign",
        "9LEADING",
        `A${"_".repeat(64)}`,
        "LINE\nBREAK",
      ];
      for (const name of refused) {
        const r = run(route, podPath, { LEGION_E2E_PROOF_HUMAN_SECRET: name });
        expect(r.code).toBe(1);
        expect(r.err.split("\n").find((line) => line.startsWith("fail: "))).toContain(
          "LEGION_E2E_PROOF_HUMAN_SECRET is no broker proxy profile name (its value is not printed)"
        );
        expect(`${r.out}${r.err}`).not.toContain(name);
        expect(existsSync(join(r.run, "work", "proof-human"))).toBe(false);
        expect(records(r, "agent-secrets")).toEqual([]);
      }
      // The longest name it takes is 64 characters.
      const r = run(route, podPath, { LEGION_E2E_PROOF_HUMAN_SECRET: `A${"_".repeat(63)}` });
      expect(r.err).not.toMatch(/^(FAIL|fail:)/m);
      expect(r.code).toBe(0);
      expect(r.facts.get("proof_human_bin")).toBe(join(r.run, "work", "proof-human", "bin"));
    },
    slow
  );

  test(
    "with LEGION_E2E_PROOF_HUMAN_SECRET set: refused with no agent-secrets on PATH, with no real gh on PATH, and with a real gh whose path holds a single quote",
    () => {
      const cases: [string[], string][] = [
        [
          [wrapperBin, nativeGhBin, standIns, hostBin],
          "agent-secrets, the secrets broker's client the driver's gh runs under, is not on PATH",
        ],
        [
          [wrapperBin, agentSecretsBin, standIns, hostBin],
          `the driver's gh has no real gh to run: no gh on PATH is the program itself: ${join(wrapperBin, "gh")} is a script`,
        ],
        [
          [wrapperBin, quoteGhBin, nativeGhBin, agentSecretsBin, standIns, hostBin],
          `the real gh ${realpathSync(join(quoteGhBin, "gh"))} has a single quote in its path`,
        ],
      ];
      for (const [path, why] of cases) {
        const r = run(route, path, { LEGION_E2E_PROOF_HUMAN_SECRET: profileName });
        expect(r.code).toBe(1);
        expect(r.err.split("\n").find((line) => line.startsWith("fail: "))).toContain(why);
        expect(existsSync(join(r.run, "work", "proof-human"))).toBe(false);
        expect(records(r, "agent-secrets")).toEqual([]);
      }
    },
    slow
  );
});

host.describe(
  "the run's route to GitHub (read_role_apps, write_role_apps, start_daemon, read_app_logins, note_github_route)",
  () => {
    // The review App's key command a key route's row gives, which the run runs once on the driver:
    // `printf` is the shell's own builtin, so it answers under the row's PATH.
    const keyRoute = { LEGION_E2E_REVIEW_APP_KEY_COMMAND: "printf %s 'a stand-in review App key'" };
    // What the stand-in lib/app-logins.ts answers: the proxy route's one App, the key route's two.
    const oneApp = JSON.stringify({
      implement: "stand-in-implement[bot]",
      review: "stand-in-implement[bot]",
    });
    const twoApps = JSON.stringify({
      implement: "stand-in-implement[bot]",
      review: "stand-in-review[bot]",
    });
    const proxyPath = [airlockBin, standIns, hostBin];
    const proofPath = [proofBunBin, airlockBin, standIns, hostBin];
    // The route chosen and its block written, as prerequisites does, beside lib/github-apps.sh's
    // defaults for the two Apps. A row sources lib/github-apps.sh first, or lib/workflow.sh, which
    // sources it and holds read_app_logins, as the script sources it.
    const route = `read_role_apps
write_role_apps
fact github_route "$github_route"
fact implement_default "$default_implement_app_id"
fact review_default "$default_review_app_id"`;
    const withApps = `. "$root/scripts/e2e/lib/github-apps.sh"\n${route}`;
    const withWorkflow = `. "$root/scripts/e2e/lib/workflow.sh"\n${route}`;
    // write_legion_config's other inputs, as dsns gives them, with MODEL_BASE_URL the model base URL.
    const configInputs = `project=CC1 port_daemon=1 state=$work/state pin=0 port_listener=2 port_nats=3 port_dispatch=4
pg_url=postgres://stand-in@127.0.0.1:5 model_base_url=\${MODEL_BASE_URL-}`;
    const writeConfig = `${configInputs}\nwrite_legion_config`;
    // start_daemon with the keeper and the wait stubbed, as services stubs them, and start_kept
    // recording the command it is handed after its `--` and running it in the foreground, in place of
    // held-port.py's exec of it: the command ends at the stand-in daemon, the run's legion here.
    const startDaemon = `${configInputs}
realbin=$work/realbin omp_home=$work/omp-home profile=stand-in claude_bin=$work/claude daemon_pid=
route_proof_human_gh
cp -- "$STAND_IN_DAEMON" "$work/legion"
export STAND_IN_AIRLOCK_COPY=$airlock_bundle
keep_port() { :; }
await_start() { :; }
start_kept() {
  shift 4
  printf '%s\\0' "$@" | jq -cRs 'split("\\u0000")[:-1]' >"$RECORDS/daemon-start"
  "$@"
}
start_daemon
fact airlock_bundle "$airlock_bundle"`;
    const daemon = { STAND_IN_DAEMON: standInDaemon };
    // The command start_kept was handed, and what the stand-in daemon was given.
    const daemonStart = (r: Run) => JSON.parse(records(r, "daemon-start")[0] ?? "[]") as string[];
    const daemonEnv = (r: Run) => JSON.parse(records(r, "legion-env")[0] ?? "{}") as unknown;
    const smoke = "sjawhar/legion-smoke";

    test(
      "with no review App key command, the proxy route: legion.yaml's github_apps names the implement App for both roles, each with a token_command and no private_key_command, and sets one_app_for_both_roles",
      () => {
        const r = run(`${withApps}\n${writeConfig}`, proxyPath);
        expect(r.err).not.toMatch(/^(FAIL|fail:)/m);
        expect(r.code).toBe(0);
        expect(r.facts.get("github_route")).toBe("proxy");
        const implementApp = r.facts.get("implement_default") ?? "";
        expect(implementApp).toMatch(/^[1-9]\d*$/);
        const apps = legionYaml(r).github_apps ?? {};
        expect(Object.keys(apps).sort()).toEqual(["implement", "one_app_for_both_roles", "review"]);
        expect(apps.one_app_for_both_roles).toBe(true);
        for (const role of ["implement", "review"]) {
          const app = roleApp(r, role);
          expect(String(app.app_id)).toBe(implementApp);
          expect(typeof app.token_command).toBe("string");
          expect(app.private_key_command).toBeUndefined();
        }
        // No key was resolved, since the route has none.
        expect(existsSync(join(r.run, "work", "app-key"))).toBe(false);
      },
      slow
    );

    test(
      "on the proxy route, each role's token_command, run as the daemon runs it, prints a release for the smoke repository's owner whose token is the placeholder of an agent-secrets run narrowed to that repository, of GITHUB_WRITE or, read-only, GITHUB_READ, and no installation for another account",
      () => {
        const r = run(`${withApps}\n${writeConfig}`, proxyPath);
        expect(r.err).not.toMatch(/^(FAIL|fail:)/m);
        expect(r.code).toBe(0);
        let mints = 0;
        for (const role of ["implement", "review"]) {
          const command = String(roleApp(r, role).token_command);
          const field = `github_apps.${role}.token_command`;
          // The daemon's run of a token command (internal/appauth, runTokenCommand): `sh -c`, stdin
          // closed, with LEGION_GITHUB_OWNER the owner it mints for (empty for every installation) and
          // LEGION_GITHUB_READ_ONLY 1 for a read-only token and empty otherwise.
          const mint = (owner: string, readOnly: string) => {
            const kept = join(r.run, `mint-${++mints}`);
            mkdirSync(kept);
            const result = Bun.spawnSync([tool("sh"), "-c", command], {
              env: {
                PATH: [airlockBin, hostBin].join(":"),
                RECORDS: kept,
                LEGION_GITHUB_OWNER: owner,
                LEGION_GITHUB_READ_ONLY: readOnly,
              },
              stdin: "ignore",
              stdout: "pipe",
              stderr: "pipe",
            });
            return {
              code: result.exitCode,
              out: result.stdout.toString(),
              err: result.stderr.toString(),
              runs: airlockRuns(join(kept, "airlock")),
            };
          };
          const cases: [string, string, string][] = [
            ["sjawhar", "", "GITHUB_WRITE"],
            ["sjawhar", "1", "GITHUB_READ"],
            ["", "", "GITHUB_WRITE"],
          ];
          for (const [owner, readOnly, profile] of cases) {
            const before = Date.now();
            const minted = mint(owner, readOnly);
            expect(minted.err).toBe("");
            expect(minted.code).toBe(0);
            // One nested run of the profile, narrowed to the smoke repository, for an hour.
            expect(minted.runs).toHaveLength(1);
            expect(minted.runs[0]?.argv.slice(0, 5)).toEqual([
              profile,
              "--target",
              smoke,
              "--ttl",
              "1h",
            ]);
            // The release parses as the daemon reads one: its token is the run's placeholder.
            expect(firstInstallationToken(minted.out, field, new Date())).toBe(
              placeholder(profile)
            );
            const release = JSON.parse(minted.out) as {
              installations: Record<string, { installation_id: unknown; expires_at: string }>;
            };
            expect(Object.keys(release.installations)).toEqual(["sjawhar"]);
            const installation = release.installations.sjawhar;
            const id = installation?.installation_id;
            expect(typeof id === "number" && Number.isInteger(id) && id > 0).toBe(true);
            // It expires in the future, inside the nested run's hour.
            const expires = Date.parse(installation?.expires_at ?? "");
            expect(expires).toBeGreaterThan(Date.now());
            expect(expires).toBeLessThanOrEqual(before + 3_600_000);
          }
          const other = mint("another-owner", "");
          expect(other.code).toBe(0);
          expect(JSON.parse(other.out)).toEqual({ installations: {} });
          expect(other.runs).toEqual([]);
        }
      },
      slow
    );

    test(
      "on the proxy route, the daemon's start runs legion start inside one agent-secrets run of GITHUB_WRITE narrowed to the smoke repository",
      () => {
        const r = run(`${withApps}\n${startDaemon}`, proxyPath, daemon);
        expect(r.err).not.toMatch(/^(FAIL|fail:)/m);
        expect(r.code).toBe(0);
        const work = join(r.run, "work");
        const start = daemonStart(r);
        expect(start[0]).toBe("env");
        const at = start.indexOf("agent-secrets");
        expect(at).toBeGreaterThan(0);
        expect(start.slice(at + 1, at + 6)).toEqual([
          "GITHUB_WRITE",
          "--target",
          smoke,
          "--ttl",
          "6h",
        ]);
        expect(start[at + 6]).toBe("--reason");
        expect(start[at + 8]).toBe("--");
        expect(start.slice(-4)).toEqual([
          join(work, "legion"),
          "start",
          "--config",
          join(work, "legion.yaml"),
        ]);
        // That run ran legion start, its placeholder, proxy and bundle in the daemon's environment.
        const runs = airlockRuns(join(r.run, "records", "airlock"));
        expect(runs).toHaveLength(1);
        expect(runs[0]?.argv.slice(0, 3)).toEqual(["GITHUB_WRITE", "--target", smoke]);
        expect(records(r, "legion-argv")).toEqual(["start", "--config", join(work, "legion.yaml")]);
        expect(daemonEnv(r)).toEqual({
          GITHUB_WRITE: placeholder("GITHUB_WRITE"),
          HTTPS_PROXY: airlockProxy,
          GIT_SSL_CAINFO: runs[0]?.env.GIT_SSL_CAINFO,
        });
      },
      slow
    );

    test(
      "on the proxy route, read_app_logins proves the App with lib/app-logins.ts inside an agent-secrets run of GITHUB_WRITE narrowed to the smoke repository",
      () => {
        const r = run(`${withWorkflow}\nread_app_logins`, proofPath, { STAND_IN_LOGINS: oneApp });
        expect(r.err).not.toMatch(/^(FAIL|fail:)/m);
        expect(r.code).toBe(0);
        const proof = [
          join(realpathSync(import.meta.dir), "app-logins.ts"),
          "--roles",
          "implement,review",
          join(r.run, "work", "github-apps.yaml"),
        ];
        const runs = airlockRuns(join(r.run, "records", "airlock"));
        expect(runs).toHaveLength(1);
        expect(runs[0]?.argv.slice(0, 5)).toEqual([
          "GITHUB_WRITE",
          "--target",
          smoke,
          "--ttl",
          "1h",
        ]);
        expect(runs[0]?.argv[5]).toBe("--reason");
        expect(runs[0]?.argv.slice(7)).toEqual(["--", "bun", ...proof]);
        // lib/app-logins.ts ran there, with the run's placeholder and proxy, and its logins were read.
        expect(records(r, "bun")).toEqual([proof.join(" ")]);
        expect(JSON.parse(records(r, "bun-env")[0] ?? "{}")).toEqual({
          GITHUB_WRITE: placeholder("GITHUB_WRITE"),
          HTTPS_PROXY: airlockProxy,
        });
        expect(r.out).toContain(
          "note: the implement App acts on GitHub as stand-in-implement[bot] and the review App as stand-in-implement[bot]"
        );
      },
      slow
    );

    test(
      "on the proxy route, legion.yaml's pane_env names GIT_SSL_CAINFO at the fixed path, beside ANTHROPIC_BASE_URL where a model base URL is named, and the daemon's start copies the airlock run's bundle there before legion start",
      () => {
        for (const base of ["", "https://gateway.internal.example"]) {
          const r = run(`${withApps}\n${startDaemon}`, proxyPath, {
            ...daemon,
            MODEL_BASE_URL: base,
          });
          expect(r.err).not.toMatch(/^(FAIL|fail:)/m);
          expect(r.code).toBe(0);
          const bundle = join(r.run, "work", "airlock-bundle.pem");
          expect(r.facts.get("airlock_bundle")).toBe(bundle);
          expect(legionYaml(r).runtime?.tmux?.pane_env).toEqual(
            base === ""
              ? { GIT_SSL_CAINFO: bundle }
              : { ANTHROPIC_BASE_URL: base, GIT_SSL_CAINFO: bundle }
          );
          // The run's own bundle is what legion start found at the fixed path, and what is there.
          const runs = airlockRuns(join(r.run, "records", "airlock"));
          const own = readFileSync(runs[0]?.env.GIT_SSL_CAINFO ?? "", "utf8");
          expect(own).toStartWith("the stand-in airlock bundle of run ");
          expect(readFileSync(join(r.run, "records", "bundle-at-start"), "utf8")).toBe(own);
          expect(readFileSync(bundle, "utf8")).toBe(own);
        }
      },
      slow
    );

    test(
      "the notes name the App and the profile of each role and of the proof human, on the proxy route in a pod and on the key route on a devbox",
      () => {
        const noted = `${withWorkflow}
read_app_logins
route_proof_human_gh
proof_human=$proof_human_login
note_github_route`;
        const podPath = [proofBunBin, wrapperBin, nativeGhBin, airlockBin, standIns, hostBin];
        const routeNote = (r: Run, route: string) =>
          r.out
            .split("\n")
            .filter((line) => line.startsWith(`note: GitHub, on the ${route} route: `));
        const proxy = run(noted, podPath, {
          STAND_IN_LOGINS: oneApp,
          LEGION_E2E_PROOF_HUMAN_SECRET: "PROOF_HUMAN_PROFILE",
        });
        expect(proxy.err).not.toMatch(/^(FAIL|fail:)/m);
        expect(proxy.code).toBe(0);
        const implementApp = proxy.facts.get("implement_default") ?? "";
        const proxyNote = routeNote(proxy, "proxy");
        expect(proxyNote).toHaveLength(1);
        for (const named of [
          `the implement and the review role both act as stand-in-implement[bot] (app id ${implementApp})`,
          "the placeholder of the profile GITHUB_WRITE",
          "that of GITHUB_READ",
          `each narrowed to ${smoke}`,
          "the proof human sjawhar-agent[bot] acts through the broker proxy profile PROOF_HUMAN_PROFILE",
        ]) {
          expect(proxyNote[0]).toContain(named);
        }
        const key = run(noted, podPath, { ...keyRoute, STAND_IN_LOGINS: twoApps });
        expect(key.err).not.toMatch(/^(FAIL|fail:)/m);
        expect(key.code).toBe(0);
        const keyNote = routeNote(key, "key");
        expect(keyNote).toHaveLength(1);
        for (const named of [
          `the implement role acts as stand-in-implement[bot] (app id ${key.facts.get("implement_default")})`,
          "its github-app secret LEGION_IMPLEMENT_APP (LEGION_IMPLEMENT_APP_READ for a read-only request)",
          `the review role as stand-in-review[bot] (app id ${key.facts.get("review_default")}) through its private key from LEGION_E2E_REVIEW_APP_KEY_COMMAND`,
          "the proof human sjawhar-agent[bot] acts through the operator's own session's gh",
        ]) {
          expect(keyNote[0]).toContain(named);
        }
      },
      slow
    );

    test(
      "with a review App key command, the key route: two Apps, the implement App's token_command and the review App's private_key_command, no one_app_for_both_roles, and no agent-secrets run around the daemon or the App proof",
      () => {
        const r = run(
          `${withWorkflow}
read_app_logins
fact implement_token_command "$(app_token_command "$implement_app_secret")"
${startDaemon}`,
          proofPath,
          { ...keyRoute, ...daemon, STAND_IN_LOGINS: twoApps }
        );
        expect(r.err).not.toMatch(/^(FAIL|fail:)/m);
        expect(r.code).toBe(0);
        const work = join(r.run, "work");
        expect(r.facts.get("github_route")).toBe("key");
        const apps = legionYaml(r).github_apps ?? {};
        expect(Object.keys(apps).sort()).toEqual(["implement", "review"]);
        expect(roleApp(r, "implement")).toEqual({
          app_id: r.facts.get("implement_default"),
          token_command: r.facts.get("implement_token_command"),
        });
        expect(roleApp(r, "review")).toEqual({
          app_id: r.facts.get("review_default"),
          private_key_command: `cat -- '${join(work, "app-key", "review", "key.pem")}'`,
        });
        expect(legionYaml(r).runtime).toBeUndefined();
        // No agent-secrets run wrapped the App proof or the daemon.
        expect(airlockRuns(join(r.run, "records", "airlock"))).toEqual([]);
        expect(records(r, "bun")).toEqual([
          [
            join(realpathSync(import.meta.dir), "app-logins.ts"),
            "--roles",
            "implement,review",
            join(work, "github-apps.yaml"),
          ].join(" "),
        ]);
        expect(JSON.parse(records(r, "bun-env")[0] ?? "{}")).toEqual({
          GITHUB_WRITE: null,
          HTTPS_PROXY: null,
        });
        const start = daemonStart(r);
        expect(start).not.toContain("agent-secrets");
        expect(start.slice(-4)).toEqual([
          join(work, "legion"),
          "start",
          "--config",
          join(work, "legion.yaml"),
        ]);
        expect(daemonEnv(r)).toEqual({
          GITHUB_WRITE: null,
          HTTPS_PROXY: null,
          GIT_SSL_CAINFO: null,
        });
      },
      slow
    );

    test(
      "with no review App key command, an input only the key route reads is refused by name, its value unprinted, before a block is written",
      () => {
        const inputs: [string, string][] = [
          ["LEGION_E2E_REVIEW_APP_ID", "918273645"],
          ["LEGION_E2E_IMPLEMENT_APP_SECRET", "STAND_IN_KEY_ROUTE_SECRET"],
          ["LEGION_E2E_REVIEW_APP_SECRET", "STAND_IN_RETIRED_SECRET"],
        ];
        for (const [name, value] of inputs) {
          const r = run(withApps, proxyPath, { [name]: value });
          expect(r.code).toBe(1);
          expect(r.err.split("\n").find((line) => line.startsWith("fail: "))).toContain(
            `${name} is set, and with no LEGION_E2E_REVIEW_APP_KEY_COMMAND the run takes the proxy route`
          );
          expect(`${r.out}${r.err}`).not.toContain(value);
          expect(existsSync(join(r.run, "work", "github-apps.yaml"))).toBe(false);
        }
      },
      slow
    );
  }
);

host.describe("the agents file of the run's own reading (write_step_models_agents)", () => {
  // A run's claims as the daemon lists them, the implementer's on Claude Code with its settings,
  // and the run's Oh My Pi profile's settings, each a stand-in; then the agents file written from
  // them.
  const agents = `state=$work/state profile_agent=$work/omp-home/.omp/profiles/stand-in/agent
claude=$state/claude/legion-cc1-cc1-1-implementer
mkdir -p "$profile_agent" "$claude/projects/cwd" "$work/sessions"
printf 'modelRoles:\\n  default: anthropic/stand-in-omp-model\\n  task: anthropic/stand-in-omp-model\\n' >"$profile_agent/config.yml"
jq -n --arg helper "$work/claude-key-command" '{apiKeyHelper: $helper, model: "stand-in-claude-model"}' >"$claude/settings.json"
printf '{"turn":"of the implementer"}\\n' >"$claude/projects/cwd/ses-implementer.jsonl"
printf '{"turn":"of the architect"}\\n' >"$work/sessions/architect.jsonl"
printf '{"turn":"of the tester"}\\n' >"$work/sessions/tester.jsonl"
jq -n --arg claude "$claude/projects/cwd/ses-implementer.jsonl" --arg architect "$work/sessions/architect.jsonl" --arg tester "$work/sessions/tester.jsonl" '{claims: [
  {token: "legion-cc1-cc1-1-architect", issue: "CC1-1", role: "architect", sessionFile: $architect},
  {token: "legion-cc1-cc1-1-planner", issue: "CC1-1", role: "planner", sessionFile: ""},
  {token: "legion-cc1-cc1-1-implementer", issue: "CC1-1", role: "implementer", sessionFile: $claude},
  {token: "legion-cc1-cc1-1-tester", issue: "CC1-1", role: "tester", sessionFile: $tester},
  {token: "legion-cc1-cc1-1-reviewer", issue: "CC1-1", role: "reviewer"}]}' >"$work/claims.json"
cp -- "$STAND_IN_CLAIMS_LEGION" "$work/legion"
export STAND_IN_CLAIMS=$work/claims.json
write_step_models_agents "$evidence/step-models"`;

  test(
    "names each claim the daemon recorded with a session file by its harness, its transcript's copy and the model the run's settings give it, and keeps a copy of each setting",
    () => {
      const r = run(agents, [standIns, hostBin], { STAND_IN_CLAIMS_LEGION: claimsLegion });
      expect(r.err).not.toMatch(/^(FAIL|fail:)/m);
      expect(r.code).toBe(0);
      const work = join(r.run, "work");
      const kept = join(r.run, "evidence", "step-models");
      const omp = "anthropic/stand-in-omp-model";
      const entry = (token: string, harness: string, setModel: string) => ({
        harness,
        transcript: `transcript-${token}.jsonl`,
        setModel,
      });
      // The planner recorded no session file and the reviewer none at all, so neither is named.
      expect(JSON.parse(readFileSync(join(kept, "agents.json"), "utf8"))).toEqual({
        "legion-cc1-cc1-1-architect": entry("legion-cc1-cc1-1-architect", "omp", omp),
        "legion-cc1-cc1-1-implementer": entry(
          "legion-cc1-cc1-1-implementer",
          "claude",
          "anthropic/stand-in-claude-model"
        ),
        "legion-cc1-cc1-1-tester": entry("legion-cc1-cc1-1-tester", "omp", omp),
      });
      const claude = join(work, "state", "claude", "legion-cc1-cc1-1-implementer");
      const copies: [string, string][] = [
        ["transcript-legion-cc1-cc1-1-architect.jsonl", join(work, "sessions", "architect.jsonl")],
        [
          "transcript-legion-cc1-cc1-1-implementer.jsonl",
          join(claude, "projects", "cwd", "ses-implementer.jsonl"),
        ],
        ["transcript-legion-cc1-cc1-1-tester.jsonl", join(work, "sessions", "tester.jsonl")],
        ["settings-legion-cc1-cc1-1-implementer.json", join(claude, "settings.json")],
        [
          "omp-config.yml",
          join(work, "omp-home", ".omp", "profiles", "stand-in", "agent", "config.yml"),
        ],
      ];
      for (const [copy, from] of copies) {
        expect(readFileSync(join(kept, copy), "utf8")).toBe(readFileSync(from, "utf8"));
      }
      expect(records(r, "legion")).toEqual([
        `claims list --json --config ${work}/legion.yaml --operator-token-file ${work}/operator-token`,
      ]);
    },
    slow
  );
});

host.describe("the run's own reading of its step records (read_step_models)", () => {
  // What the stand-in step-models-check.sh prints, in the comparator's words (judge in
  // lib/step-models-check.ts): the reading as it is, and the lowered steps' FAIL lines with
  // --lower-one. Its c-real verdict, its last line but one, is FAIL where any harness's step
  // failed, so it says nothing of the Claude Code step alone.
  const claudeStep = "CC1-1 default 3 step attempt 1";
  const ompStep = "CC1-1 default 2 step attempt 1";
  const claudePass = `PASS: c-real: harness claude: ${claudeStep}: anthropic/stand-in-claude-model=2`;
  const ompFail = `FAIL: c-real: harness omp: ${ompStep}: its counts are anthropic/stand-in-omp-model=2, and its transcript holds anthropic/stand-in-omp-model=3 between the two reads`;
  const claudeFail = `FAIL: c-real: harness claude: ${claudeStep}: its counts are anthropic/stand-in-claude-model=1, and its transcript holds anthropic/stand-in-claude-model=2 between the two reads`;
  const plain = [
    `PASS: c-real: harness omp: ${ompStep}: anthropic/stand-in-omp-model=3`,
    claudePass,
    "c-real: PASS",
    "live-at-both-reads: UNKNOWN",
  ].join("\n");
  // The verdicts a --lower-one reading ends in: c-real's FAIL, its last line but one.
  const loweredVerdicts = ["c-real: FAIL", "live-at-both-reads: UNKNOWN"];
  // The run's inputs to the reading, and the stand-in's two outputs written where it reads them.
  const reading = `ptoken=cc1 issue=CC1-1 dispatch_base=http://127.0.0.1:1 realbin=$work/realbin root=$STAND_IN_STEP_MODELS_ROOT
export LEGION_E2E_RUN=$work
printf 'stand-in\\n' >"$work/dispatch-token"
printf '%s\\n' "$STAND_IN_PLAIN" >"$work/plain.txt"
printf '%s\\n' "$STAND_IN_LOWERED" >"$work/lowered.txt"
read_step_models "$evidence/step-models"`;
  const inputs = { STAND_IN_STEP_MODELS_ROOT: stepModelsRoot, STAND_IN_PLAIN: plain };

  test(
    "accepts a reading with the harness claude's PASS line whose --lower-one reading prints that harness's FAIL line, and keeps both outputs",
    () => {
      const lower = [ompFail, claudeFail, ...loweredVerdicts].join("\n");
      const r = run(reading, [standIns, hostBin], { ...inputs, STAND_IN_LOWERED: lower });
      expect(r.err).not.toMatch(/^(FAIL|fail:)/m);
      expect(r.code).toBe(0);
      const evidence = join(r.run, "evidence");
      expect(readFileSync(join(evidence, "step-models-check.txt"), "utf8")).toBe(`${plain}\n`);
      expect(readFileSync(join(evidence, "step-models-check-lower-one.txt"), "utf8")).toBe(
        `${lower}\n`
      );
      expect(r.out).toContain(`note: step-models-check-lower-one.txt: ${claudeFail}`);
    },
    slow
  );

  test(
    "refuses a --lower-one reading whose c-real verdict is FAIL from the harness omp's step alone, naming the missing FAIL line of the harness claude",
    () => {
      const r = run(reading, [standIns, hostBin], {
        ...inputs,
        STAND_IN_LOWERED: [claudePass, ompFail, ...loweredVerdicts].join("\n"),
      });
      expect(r.code).toBe(1);
      expect(r.err.split("\n").find((line) => line.startsWith("fail: "))).toContain(
        "step-models-check.sh --lower-one, its negative control, printed no 'FAIL: c-real: harness claude: …' line (exit 1; "
      );
    },
    slow
  );
});

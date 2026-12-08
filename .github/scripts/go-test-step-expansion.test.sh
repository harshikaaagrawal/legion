#!/usr/bin/env bash
# Tests for `go-test-step-expansion.py`'s reading of one line of a step's script: which command a
# line runs, and which shapes it refuses rather than guesses at; that its step reader reads every
# `go test` step of this head's workflows; that each script AUDITED_SCRIPTS reads still has the
# SHA-256 its entry pins; and that it and check-ci-filters.sh's TAG_RUNS rule read every step that
# is an audited script alike.
#
# Only the reader, the pins and that agreement. What the script makes of a command - the packages a
# `go test -list` names, the pairs two steps share, the exceptions - needs all three Go modules'
# test binaries built, which is minutes of compile and why no CI job runs that script (its own
# header says so). This harness needs no Go at all: every case is text, read as the script reads
# it, or a file's hash.
#
# The case that named this harness: a step whose line sets a variable before its command, or runs
# it under the memory wrapper, was refused, and the refusal stopped the whole run at exit 2 with
# no pair list at all - so the rule answered nothing about any pair while
# `RACE_MEM_LIMIT_KB=… race_memory.py go test …` stood in ci-job-envoy-go-race-docs.yaml and
# ci-job-envoy-go-docs-finalizers.yaml, a job since deleted, held
# `GODEBUG=checkfinalizers=1 go test …`; both now stand on the race-docs line, which the case
# below reads.
#
# The module is imported from the directory it lives in, the way check-ci-filters.sh imports its
# own (PYTHONPATH, no bytecode), so the code under test is the file a person runs. It needs a
# python3 with PyYAML, which the module imports.
#
# Run from anywhere: .github/scripts/go-test-step-expansion.test.sh
# CI runs it in ci.yaml's test job.
set -euo pipefail
shopt -s inherit_errexit

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
repo=$(cd "$script_dir/../.." && pwd)

# shellcheck source=.github/scripts/test-lib.sh
source "$script_dir/test-lib.sh"

# py <statements> [argument ...]: the statements with the module as `ex` and the arguments in
# sys.argv[1:]. The file's name holds dashes, which no import statement can spell, so it is
# loaded by path - the file a person runs, not a copy - with PYTHONPATH naming the directory
# beside it so its own `from ci_filter_coverage import …` resolves as it does for the script.
py() {
  local statements=$1
  shift
  PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$script_dir" python3 -c "import importlib.util, sys
spec = importlib.util.spec_from_file_location('expansion', '$script_dir/go-test-step-expansion.py')
ex = importlib.util.module_from_spec(spec)
# @dataclass reads sys.modules for the class's own module, so register it before it executes.
sys.modules['expansion'] = ex
spec.loader.exec_module(ex)
$statements" "$@"
}

# command_of <line>: the words of the go command the line runs, space-separated.
command_of() { py 'print(" ".join(ex.go_command(sys.argv[1])[0]))' "$1"; }

# text_of <line>: the command's text, which keeps the line's own quoting.
text_of() { py 'print(ex.go_command(sys.argv[1])[1])' "$1"; }

echo "case: a plain go test line is itself"
line='go test -count=1 ./internal/dispatch/docs/'
check "its words are the command's" "$(is "$(command_of "$line")" "go test -count=1 ./internal/dispatch/docs/")"
check "its text is the line" "$(is "$(text_of "$line")" "$line")"

echo "case: a variable set before the command (the cleanup detector)"
line='GODEBUG=checkfinalizers=1 go test -v -count=1 -timeout 29m ./internal/dispatch/docs/'
check "the variable is dropped" "$(is "$(command_of "$line")" "go test -v -count=1 -timeout 29m ./internal/dispatch/docs/")"
check "the text begins at go" "$(is "$(text_of "$line")" "go test -v -count=1 -timeout 29m ./internal/dispatch/docs/")"

echo "case: two variables and the memory wrapper (the race-docs lane, under the cleanup detector)"
line='GODEBUG=checkfinalizers=1 RACE_MEM_LIMIT_KB=8388608 ../../.github/scripts/race_memory.py go test -json -race -count=1 -timeout 60m ./internal/dispatch/docs/'
check "all three are dropped" "$(is "$(command_of "$line")" "go test -json -race -count=1 -timeout 60m ./internal/dispatch/docs/")"

echo "case: more than one variable before the command"
check "each is dropped" "$(is "$(command_of 'A=1 B=2 go test ./pkg')" "go test ./pkg")"

echo "case: the wrapper's own path is read from its end, as a step writes it"
check "a deeper relative path is still the wrapper" \
  "$(is "$(command_of '../../../.github/scripts/race_memory.py go test ./pkg')" "go test ./pkg")"

echo "case: a -run pattern keeps its quoting"
line="GODEBUG=checkfinalizers=1 go test -run '^(TestOne|TestTwo)\$' ./pkg"
check "the text keeps the quotes the line wrote" \
  "$(is "$(text_of "$line")" "go test -run '^(TestOne|TestTwo)\$' ./pkg")"

echo "case: gotestsum's CI form reads as its go test"
gotestsum_jsonfile='gotestsum --jsonfile "$RUNNER_TEMP/go-test-events/natslive.sh_unit-2.jsonl"'
gotestsum_quiet="$gotestsum_jsonfile --format standard-quiet --raw-command --"
line="$gotestsum_quiet go test -json -count=1 ./pkg"
check "the prefix and its -json are dropped" "$(is "$(command_of "$line")" "go test -count=1 ./pkg")"
check "the prefix is dropped after a variable assignment" \
  "$(is "$(text_of "GODEBUG=checkfinalizers=1 $line")" "go test -count=1 ./pkg")"
line="$gotestsum_jsonfile --format standard-verbose --raw-command -- go test -json -v -run '^(TestOne|TestTwo)\$' ./pkg"
check "the verbose format keeps -v and the quoting of -run" \
  "$(is "$(text_of "$line")" "go test -v -run '^(TestOne|TestTwo)\$' ./pkg")"

echo "case: a harness pool start reads as the command it queues"
pool=../../.github/scripts/harness-pool.sh
line="GODEBUG=checkfinalizers=1 $pool start docs $gotestsum_quiet go test -json -count=1 ./pkg"
check "a variable and the pool prefix are dropped before gotestsum is read" \
  "$(is "$(command_of "$line")" "go test -count=1 ./pkg")"
check "the optional minutes and the quoted name are dropped" \
  "$(is "$(command_of "$pool start --minutes 15 'plain tests' go test ./pkg")" "go test ./pkg")"
check "a queued non-go command is left for the caller to refuse" \
  "$(is "$(command_of "$pool start check printf ok")" "printf ok")"
line="$pool start --minutes 15 supervise-table $gotestsum_quiet go test -json -count=1 -run '^(TestOne|TestTwo)\$' ./pkg"
check "the text after a --minutes bound and gotestsum keeps the quoting of -run" \
  "$(is "$(text_of "$line")" "go test -count=1 -run '^(TestOne|TestTwo)\$' ./pkg")"
check "the pool's path from the repository root is the pool too" \
  "$(is "$(command_of ".github/scripts/harness-pool.sh start tools $gotestsum_quiet go test -json ./...")" "go test ./...")"
check "a wait, which queues no command, is left for the caller, which passes over it" \
  "$(is "$(command_of '.github/scripts/harness-pool.sh wait --allow-none')" ".github/scripts/harness-pool.sh wait --allow-none")"

echo "case: a pooled step yields its go tests and passes over the wait"
found=$(py 'pool, gotestsum = sys.argv[1:]
script = (f"{pool} start plain go test ./pkg\n"
          f"GODEBUG=checkfinalizers=1 {pool} start docs {gotestsum} go test -json -count=1 ./docs\n"
          f"exec {pool} wait")
step = ex.Step(workflow="fixture.yaml", job="pooled", name="Pooled tests",
               workdir="packages/envoy", script=script)
for test in ex.commands_of(step):
    print(test.text)' "$pool" "$gotestsum_quiet")
check "only the two queued go tests are read" \
  "$(is "$found" $'go test ./pkg\ngo test -count=1 ./docs')"

echo "case: legs pipe packages into gotestsum behind xargs -r"
legs=$(py 'ex.shell = lambda script, cwd, what: "./pkg ./other"
for env in ("", "env GODEBUG=checkfinalizers=1 "):
    run = f"set -o pipefail\nprintf packages | xargs -r {env}{sys.argv[1]} go test -json -count=1"
    step = {"run": run, "working-directory": "packages/envoy"}
    steps = ex.steps_of({"fixture.yaml": {"jobs": {"legs": {"steps": [step]}}}})
    for s in steps:
        for test in ex.commands_of(s):
            print(test.text, *test.packages)' "$gotestsum_quiet")
check "the legs reader reads the same go test with and without env" \
  "$(is "$legs" $'go test -count=1 ./pkg ./other\ngo test -count=1 ./pkg ./other')"

echo "case: gotestsum near-misses are left for the caller to refuse"
line="$gotestsum_jsonfile --format standard-quiet -- go test -json ./pkg"
check "a missing --raw-command is not rewritten" "$(is "$(text_of "$line")" "$line")"
line="${gotestsum_quiet/go-test-events/other-events} go test -json ./pkg"
check "another jsonfile directory is not rewritten" "$(is "$(text_of "$line")" "$line")"
line="$gotestsum_jsonfile --format standard-quiet --raw-command go test -json ./pkg"
check "a missing -- is not rewritten" "$(is "$(text_of "$line")" "$line")"

echo "case: what it leaves for the caller to refuse"
check "a value needing the shell is left in place" \
  "$(is "$(command_of 'GOFLAGS=$EXTRA go test ./pkg')" 'GOFLAGS=$EXTRA go test ./pkg')"
check "a wrapper GO_WRAPPERS does not name is left in place" \
  "$(is "$(command_of 'timeout 60 go test ./pkg')" "timeout 60 go test ./pkg")"
check "a wrapper with no go command behind it is left in place" \
  "$(is "$(command_of '../../.github/scripts/race_memory.py --help')" "../../.github/scripts/race_memory.py --help")"
check "a bare assignment is left in place" "$(is "$(command_of 'NAME=value')" "NAME=value")"

echo "case: the step whose line this harness exists for is read as ci.yaml writes it"
file=.github/workflows/ci-job-envoy-go-race-docs.yaml
# Its go test is behind an xargs now: the step pipes go_legs.py's lines into `env NAME=value …
# race_memory.py go test …`, so the reading is the xargs tail with the variables and the wrapper
# dropped.
found=$(py 'import pathlib, yaml
document = yaml.safe_load(pathlib.Path(ex.ROOT / sys.argv[1]).read_text())
lines = [line.strip() for job in document["jobs"].values() for step in job["steps"] if "run" in step
         for line in step["run"].splitlines()]
tails = [match.group("test") for line in lines for match in [ex.XARGS.match(line)] if match]
print(sum(1 for tail in tails for words, _ in [ex.go_command(tail)]
          if len(words) > 1 and words[0] == "go" and words[1] == "test"))' "$file")
check "$file pipes into a go test line this reader reads, under its variables and its wrapper" "$(is "$found" "1")"

# The one `-skip` line of this repository is daemon-go's race step, and the rule expands
# packages/daemon now, so the space form below is reachable from a real step and the equals form
# from none, which is why this case holds both. The parse is what these cases hold: measured at
# b9e4127d0d78, `-skip '<pattern>'` left the pattern in the command's packages, where `go list`
# refuses it as a malformed import path and the whole run stops at exit 2 naming a `go list`
# failure rather than the flag; `-skip=<pattern>` was dropped whole, and the step was reported as
# running every test of its packages, the skipped ones included, which is the shape that makes the
# exactly-once rule wrong: a test that runs nowhere reads as covered, and one the step skips reads
# as a duplicate.
echo "case: a -skip is read rather than dropped, in either form a step may write it"
pattern='^(TestTheShippedWordsNameTheWaitingLineBand)$'
for form in "-skip '$pattern'" "-skip=$pattern"; do
  read -r in_packages retained <<<"$(py 'step = ex.Step(workflow="(a test case)", job="(a job)",
               name="(a step)", workdir="packages/envoy", script="")
text = f"go test -count=1 {sys.argv[1]} ./internal/textcheck/"
try:
    command = ex.parse_go_test(step, text, [])
except ex.Refused:
    # A refusal is no reading: it leaves the rule with nothing to say about the pattern, which is
    # the hole the two checks below are here to find. A refusal must therefore fail this case, so
    # print what neither check accepts rather than an answer one of them would take.
    print("refused refused")
else:
    # `text` is the line itself and holds the pattern whatever the parse made of it, so the
    # question is whether any field the parse writes holds it.
    parsed = {name: value for name, value in vars(command).items()
              if name not in ("step", "text", "packages", "resolved")}
    print("yes" if sys.argv[2] in command.packages else "no",
          "yes" if any(sys.argv[2] in str(value) for value in parsed.values()) else "no")' \
    "$form" "$pattern")"
  check "$form does not leave its pattern among the packages" "$(is "$in_packages" "no")"
  check "$form is kept, so the tests it skips can be subtracted" "$(is "$retained" "yes")"
done

# Two steps run database-skips.sh, each through an xargs argument list its entry reads: envoy-go's
# unit step, whose legs pipe go_legs.py's packages into it, and envoy-go-race-api's race step,
# whose legs pipe their group's -run and the API package into it. Each step is read out of the file
# that holds it, in the directory GitHub runs it from, so the case holds the entry to the steps as
# written; an argument list the entry does not list is refused, since what the script runs then is
# a reading nobody made.
echo "case: a step that runs an audited script is read through its entry, by its argument list"
read_audited() { py 'import pathlib, yaml
document = yaml.safe_load(pathlib.Path(ex.ROOT / sys.argv[1]).read_text())
found = [(job, step) for job in document["jobs"].values() for step in job["steps"]
         if step.get("name") == sys.argv[2]]
job, step = found[0]
try:
    read = ex.audited_step(sys.argv[1], "(a job)", sys.argv[2], ex.step_workdir(document, job, step),
                           step["run"] + sys.argv[3])
except ex.Refused:
    print("refused")
else:
    print("none" if read is None else f"{read.workdir} {read.script}")' "$@"; }
unit_listing=$(cd "$repo" && py 'from ci_job_reads import UNIT_SKIP_TESTS, names_pattern
print("packages/envoy set -o pipefail\npython3 ../../.github/scripts/go_legs.py packages/envoy envoy-go "
      "${{ matrix.leg }} ${{ strategy.job-total }} | xargs -r go test -json -count=1 -skip " + names_pattern(UNIT_SKIP_TESTS) + " -timeout 20m")')
check "envoy-go's unit legs pipe go_legs.py's packages into the counter's go test, less the fixture's, the backend count's and the alone rows' tests" \
  "$(is "$(read_audited .github/workflows/ci-job-envoy-go.yaml "Unit test envoy Go package" "")" "$unit_listing")"
check "the unit legs' step with one more argument, which the entry's xargs does not list, is refused" \
  "$(is "$(read_audited .github/workflows/ci-job-envoy-go.yaml "Unit test envoy Go package" " --race")" "refused")"
# The API's legs pipe their packages and their group's -run into the counter, through the same
# entry's xargs argument lists, with the -race the counter spells `--race` handed to go_legs.py.
api_listing=$(py 'print("packages/envoy set -o pipefail\npython3 ../../.github/scripts/go_legs.py packages/envoy envoy-go-race-api "
      "${{ matrix.leg }} ${{ strategy.job-total }} -race | xargs -r go test -json -count=1 -race -timeout 70m")')
check "envoy-go-race-api's legs pipe go_legs.py's group and package into the counter's go test under -race" \
  "$(is "$(read_audited .github/workflows/ci-job-envoy-go-race-api.yaml "Race-test the Dispatch API" "")" "$api_listing")"
check "the API legs' step with one more argument, which the entry's xargs does not list, is refused" \
  "$(is "$(read_audited .github/workflows/ci-job-envoy-go-race-api.yaml "Race-test the Dispatch API" " --count-the-world")" "refused")"

# envoy-go's "Count the store-form rows on each backend" runs backend-count.sh from the
# repository root and holds no `go test` of its own, so until AUDITED_SCRIPTS read that script
# the reader skipped the step, and the second run of its five tests (both packages also run whole
# in other steps of the job) was in neither verdict: O15 of dispatch://INFRA-1408. The step is
# read here as the verdicts read it, out of every step of this head. The count runs them in the
# same job, env and build as the steps that run their packages whole, so those steps skip them
# and the count is their one run: the second check holds each to the one step that skips it, read
# as the first case below reads, with no command run.
echo "case: envoy-go's backend count is read as the go test its five tests run in"
check "the step runs its five tests in its two packages, from packages/envoy" \
  "$(is "$(py 'found = [step for step in ex.steps_of(ex.documents()) if step.key ==
         (".github/workflows/ci-job-envoy-go.yaml", "Count the store-form rows on each backend")]
if not found:
    print("not read")
else:
    command, = ex.commands_of(found[0])
    print(command.step.workdir, " ".join(command.packages), command.run)')" \
    "packages/envoy ./cmd/cipher/ ./internal/cipher/api/ ^(TestEverySecretFormNamesTheSourceItUses|TestNoSecretFormAsksTheBrokerForACredential|TestUseCommandOutsideASessionReachesTheMachineSource|TestTheChainSkipsAbsenceAndStopsOnABrokenSource|TestSettingsNameTheGoogleExchangeAudienceOnEitherStore)\$")"
check "every unit leg skips all five, the four of cmd/cipher and the one of internal/cipher/api" \
  "$(is "$(cd "$repo" && py 'from ci_job_reads import BACKEND_COUNT_TESTS
ex.shell = lambda script, cwd, what: "(not-run)"
steps = {step.row: step for step in ex.steps_of(ex.documents())
         if step.key == (".github/workflows/ci-job-envoy-go.yaml", "Unit test envoy Go package") and step.row}
skipping = {name: {test for command in ex.commands_of(step) for test in ex.skip_names(command.skip) or ()}
            for name, step in steps.items()}
print(len(steps), " ".join(test + ":" + str(sum(test in tests for tests in skipping.values()))
                           for names in BACKEND_COUNT_TESTS.values() for test in names))')" \
    "5 TestEverySecretFormNamesTheSourceItUses:5 TestNoSecretFormAsksTheBrokerForACredential:5 TestUseCommandOutsideASessionReachesTheMachineSource:5 TestTheChainSkipsAbsenceAndStopsOnABrokenSource:5 TestSettingsNameTheGoogleExchangeAudienceOnEitherStore:5")"

# The script stops at exit 2 on the first step it cannot read, and it runs by hand, so nothing
# told the pull request that made a step unreadable: #4319 moved the skips step behind
# database-skips.sh, #2856 edited that script past its pin, and each time the next by-hand run
# ended with no verdict. This case reads every go test step of this head's ci.yaml and the
# workflows its jobs call, as expansion() does, and fails naming each step the reader refuses and
# why. It runs no command: `go`, which only the listings call, is replaced by a failure, and
# `shell`, which runs a step's `go list … | xargs` lister and its go-tagged-tests.sh call, by a
# stand-in word, since what those print is the go command's answer and not the step's text. Two
# fixtures, each a step the reader must refuse, show the case can fail. The last case holds each
# workflow the reader reads to this gate's declared reads, so the pull request that edits one
# runs this case.
echo "case: the step reader refuses no go test step of this head"
# reader_refusals <root>: each refusal of the reader over the workflows under root, one per line.
reader_refusals() { py 'import pathlib
ex.ROOT = pathlib.Path(sys.argv[1])
def no_go(args, cwd, what):
    raise AssertionError(f"{what}: the reader ran {args}")
ex.go = no_go
ex.shell = lambda script, cwd, what: "(not-run)"
try:
    steps = ex.steps_of(ex.documents())
except ex.Refused as refusal:
    print(refusal)
    raise SystemExit
if not steps:
    print("no go test step")
for step in steps:
    try:
        ex.commands_of(step)
    except ex.Refused as refusal:
        print(refusal)' "$1"; }
refusals=$(reader_refusals "$repo")
check "every go test step is read${refusals:+; refused: $refusals}" "$(is "$refusals" "")"

echo "case: the formal-models step lists the Go commands selected by the manifest"
model_runs=$(py '
for step in ex.steps_of(ex.documents()):
    if step.key == (ex.MODELS_WORKFLOW, ex.MODELS_STEP):
        for test in ex.commands_of(step):
            print(step.row, step.workdir, *test.packages, test.run)')
check "the fixture leg reads the fixture replay" \
  "$(contains "$model_runs" '^fixture packages/envoy \./modelreplay/fixturelock \^TestTheLockAgreesWithTheFixtureModel\$$')"
check "the airlock leg reads all three comparisons" \
  "$(contains "$model_runs" '^airlock packages/envoy \./internal/cipher/proxyrules \^(FuzzAirlock|TestModelAgreesOnHostShapes|TestTheModelRefusesAHostlessEntry)\$$')"
model_refusals=$(py '
found = ex.documents()
steps = found[ex.MODELS_WORKFLOW]["jobs"]["formal-models-legs"]["steps"]
step = next(s for s in steps if s.get("name") == ex.MODELS_STEP)
script = step["run"]
for name, arg in (("leg", " ${MODEL_LEG:+--leg \"$MODEL_LEG\"}"), ("limit", " --enforce-limit")):
    step["run"] = script.replace(arg, "", 1)
    try:
        ex.steps_of(found)
    except ex.Refused as refusal:
        print(f"{name}: {refusal}")')
check "the model command without the optional --leg expansion is refused" \
  "$(contains "$model_refusals" '^leg: .*expected the command to run the selected model with optional --leg and required --enforce-limit$')"
check "the model command without --enforce-limit is refused" \
  "$(contains "$model_refusals" '^limit: .*expected the command to run the selected model with optional --leg and required --enforce-limit$')"

fixture=$(mktemp -d)
trap 'rm -rf "$fixture"' EXIT
mkdir -p "$fixture/.github/workflows" "$fixture/packages/envoy/scripts"
printf 'jobs:\n  envoy-go:\n    uses: ./.github/workflows/ci-job-envoy-go.yaml\n' >"$fixture/.github/workflows/ci.yaml"
# The fixture's legs job is this head's own, its unit step alone, so the step's text is the one the
# entry's xargs reads and the refusal can only be the script's moved text.
(cd "$repo" && python3 -c 'import sys, yaml
legs = yaml.safe_load(open(".github/workflows/ci-job-envoy-go.yaml"))["jobs"]["envoy-go-legs"]
step = next(s for s in legs["steps"] if s.get("name") == "Unit test envoy Go package")
yaml.safe_dump({"jobs": {"envoy-go-legs": {"strategy": {"matrix": {"leg": [1]}}, "steps": [step]}}},
               open(sys.argv[1], "w"), width=100000)' "$fixture/.github/workflows/ci-job-envoy-go.yaml")
skips=packages/envoy/scripts/database-skips.sh
{ cat "$repo/$skips"; echo '# an edit after the reading its pin is of'; } >"$fixture/$skips"
check "a step whose script has moved past its pin is refused, by step and reason" \
  "$(contains "$(reader_refusals "$fixture")" "^\.github/workflows/ci-job-envoy-go\.yaml's envoy-go-legs / Unit test envoy Go package (leg 1): $skips has SHA-256 ")"
cat >"$fixture/.github/workflows/ci-job-envoy-go.yaml" <<'EOF'
jobs:
  envoy-go:
    steps:
      - name: Time-box the tests
        run: timeout 60 go test ./internal/bus/
        working-directory: packages/envoy
EOF
check "a line the reader cannot read is refused, by step and line" \
  "$(is "$(reader_refusals "$fixture")" ".github/workflows/ci-job-envoy-go.yaml's envoy-go / Time-box the tests: this script cannot read \`timeout 60 go test ./internal/bus/\`")"

echo "case: malformed audit records are refused on load"
py 'import json
import tempfile
from pathlib import Path
import audited_scripts as audited

valid = {"path": "scripts/example.sh", "module": "packages/envoy",
         "commands": {"": "go test ./..."}, "xargs": {}, "sha256": "1" * 64}
bad_fields = (("module", 5), ("module", ""), ("commands", None), ("commands", []),
              ("commands", {"": 5}), ("xargs", None), ("xargs", {"run": []}))
with tempfile.TemporaryDirectory() as directory:
    directory = Path(directory)
    audited.__file__ = str(directory / "audited_scripts.py")
    records = directory / "audited-scripts"
    records.mkdir()
    record = records / "example.sh.json"
    record.write_text(json.dumps(valid))
    assert audited._load_audited_scripts()["scripts/example.sh"].commands == {"": "go test ./..."}
    for field, value in bad_fields:
        record.write_text(json.dumps({**valid, field: value}))
        try:
            audited._load_audited_scripts()
        except ValueError as error:
            assert record.name in str(error) and field in str(error), error
        else:
            raise AssertionError(f"accepted invalid {field}: {value!r}")'

# AUDITED_SCRIPTS holds a person's reading of each script, pinned by its SHA-256, and the script
# refuses a step whose script's text has moved on. The script runs by hand, so nothing else tells
# the pull request that edits an audited script: #2856 changed database-skips.sh's
# EXPECTED_SKIPS, the pin went stale, and the next by-hand run ended at exit 2 with no verdict.
# The go_test_step_expansion_test filter, which the changes job computes from this harness's gate
# (.github/ci-gates/test.go_test_step_expansion_test.py), names each audited script, so this case
# runs on that pull request. It also holds each audited script, and each workflow the step reader
# reads, to the reads that gate declares. The gate builds its reads of the audited scripts from
# AUDITED_SCRIPTS, so a new entry selects this harness by itself, and the check of the scripts
# catches an edit of the gate file that drops those reads; a new called workflow fails here until
# its file selects this harness. Both lists are read into variables first: a failed
# read then stops the harness under `set -e`, where a process substitution's failure would leave
# the loop with nothing to check.
echo "case: each script AUDITED_SCRIPTS reads still has the text its entry was read from"
pins=$(py 'import audited_scripts
for path, audited in audited_scripts.AUDITED_SCRIPTS.items(): print(path + "\t" + audited.sha256)')
check "AUDITED_SCRIPTS names at least one script" "$(is "$([ -n "$pins" ] && echo yes || echo no)" yes)"
declared=$(cd "$repo" && py 'import ci_job_reads
print("\n".join(read.glob for gate in ci_job_reads.GATES
                if gate.filter == "go_test_step_expansion_test" for read in gate.reads))')
while IFS=$'\t' read -r path pinned; do
  actual=$(sha256sum "$repo/$path" | cut -d' ' -f1)
  check "$path has its entry's SHA-256 (reread the script and update its record in .github/scripts/audited-scripts/)" \
    "$(is "$actual" "$pinned")"
  check "$path selects the go_test_step_expansion_test gate" \
    "$(is "$(grep -Fxq -- "$path" <<<"$declared" && echo yes || echo no)" yes)"
done <<<"$pins"
unread=$(py 'import workflow_paths
globs = sys.argv[1].splitlines()
print(" ".join(path for path in ex.documents()
               if not any(workflow_paths.glob_regex(glob).fullmatch(path) for glob in globs)))' "$declared")
check "each workflow the step reader reads is among those reads${unread:+ (add it to .github/ci-gates/test.go_test_step_expansion_test.py): $unread}" \
  "$(is "$unread" "")"

echo "case: both envoy lanes run in legs, and the reader reads every leg, keyed on its step"
# Each leg is a job of its own with its row's values written in, so each is read apart; and each
# runs a share of one step's tests, so each is keyed on the step's own name, which is what an
# EXCEPTIONS entry declares (the document service's pair with envoy-go's plain race-impossible
# step among them). The API's legs name no `go test` of their own: they pipe into the skip
# counter, and the reader must still yield them.
rows=$(py 'steps = ex.steps_of(ex.documents())
for name in ("Race-test the Dispatch API", "Race-test the document service"):
    found = [s for s in steps if s.name == name]
    print(name, len(found), ",".join(sorted(s.row for s in found)), len({s.key for s in found}))')
check "the API's three legs are read, one step" \
  "$(contains "$rows" '^Race-test the Dispatch API 3 leg 1,leg 2,leg 3 1$')"
check "the document service's three legs are read, one step" \
  "$(contains "$rows" '^Race-test the document service 3 leg 1,leg 2,leg 3 1$')"
stale=$(py 'import go_test_step_exceptions
keys = {s.key for s in ex.steps_of(ex.documents())}
print(" ".join(sorted(f"{w}:{n}" for e in go_test_step_exceptions.EXCEPTIONS for (w, n) in e.steps if (w, n) not in keys)) or "none")')
check "every EXCEPTIONS entry names steps the reader yields, so none is left unable to match" "$(is "$stale" "none")"

# Two tools read what a step that is an audited script runs: this one (audited_step, which the
# verdicts read every step through) and check-ci-filters.sh's TAG_RUNS rule (step_go_lines). Each
# asks audited_scripts.reading_of whether a run: is such a script, and #5812 found what happens when
# they ask two different matchers instead: TAG_RUNS read a run from outside the script's module,
# and every legs step's xargs form, as naming no script, so a tag step run that way passed it with
# no entry and was told to drop the one it had. This case holds the two call sites to the same
# reading of every run: step of this head, read from the same text: the same refusal, or the same
# go test lines, whether the run: is an audited script or not. Both sides are cut to their go test
# lines here, so what the case compares is which reading each takes, not how much of it each
# returns. A script whose text has moved past its digest is the case above's to report, and is
# passed over here. Three steps written here show it can fail where it must: the natslive script
# run from the repository root, which both read as the entry's go test; the same script with an
# argument list no entry reads, which both refuse; and the unit legs' xargs form run from the root,
# outside the module its lister must run in, refused by both. Before reading_of, TAG_RUNS read each
# of the three as naming no script, and so read three real steps unlike this tool: the backend
# count, run from the root, and both legs steps. The case also names the real steps it read
# through an entry, so a reading of none is not a pass, and holds each of them to the steps the
# verdicts' own steps_of yields: steps_of decides which steps reach audited_step at all, with
# audited_scripts.names_audited, so a narrower test there would skip a step TAG_RUNS reads, and
# only that last check would see it.
echo "case: this tool and TAG_RUNS read every step that is an audited script alike"
agreement=$(py 'import ci_filter_coverage as cfc
from audited_scripts import Unreadable
def lines(text):
    return [line for line in cfc.script_lines(text) if cfc.TAG_RUN_TEST.search(line)]
def both(path, document, job, body, step):
    name = step.get("name") or "(a step)"
    try:
        read = ex.audited_step(path, job, name, cfc.step_workdir(document, body, step), step["run"])
        expansion = lines(step["run"] if read is None else read.script)
    except ex.Refused as refusal:
        if " has SHA-256 " in str(refusal):
            return None, None
        read, expansion = None, "refused"
    try:
        tag_runs = [line for line in cfc.step_go_lines(document, body, step) if cfc.TAG_RUN_TEST.search(line)]
    except Unreadable:
        tag_runs = "refused"
    if expansion != tag_runs:
        print(f"disagree: {path} {job} / {name}: this tool {expansion!r}, TAG_RUNS {tag_runs!r}")
    return read, expansion
audited = []
for path, document in ex.documents().items():
    for job, body in (document.get("jobs") or {}).items():
        for step in (body or {}).get("steps") or []:
            if step.get("run"):
                read, _ = both(path, document, job, body, step)
                if read is not None:
                    audited.append((path, step.get("name")))
print("audited: " + "; ".join(sorted(name for _, name in audited)))
yielded = {step.key for step in ex.steps_of(ex.documents())}
print("unyielded: " + (" ".join(sorted(f"{path}:{name}" for path, name in audited if (path, name) not in yielded)) or "none"))
unit = next(step for step in ex.documents()[".github/workflows/ci-job-envoy-go.yaml"]["jobs"]["envoy-go-legs"]["steps"]
            if step.get("name") == "Unit test envoy Go package")
for label, run in (("root", "packages/envoy/infra/scripts/natslive.sh ./core ./seed ./gcp"),
                   ("other arguments", "scripts/natslive.sh ./core"),
                   ("xargs from the root", unit["run"].replace("scripts/database-skips.sh", "packages/envoy/scripts/database-skips.sh"))):
    workdir = {"other arguments": "packages/envoy/infra"}.get(label)
    step = {"name": label, "run": run, **({"working-directory": workdir} if workdir else {})}
    _, expansion = both("(written here)", {}, "job", {}, step)
    print(f"{label}: " + (expansion if isinstance(expansion, str) else " | ".join(expansion)))')
disagreements=$(grep '^disagree' <<<"$agreement" || true)
check "the two read every step alike${disagreements:+; $(tr '\n' ' ' <<<"$disagreements")}" \
  "$(is "$disagreements" "")"
for name in "Count the store-form rows on each backend" "Live tests of envoy-infra against nats-server (natslive)" \
  "Race-test the Dispatch API" "Unit test envoy Go package" "Unit test envoy-infra"; do
  check "and it read \"$name\" through its entry" "$(contains "$(grep '^audited: ' <<<"$agreement")" "$name")"
done
check "and every step read through an entry is one the verdicts' steps_of yields" \
  "$(contains "$agreement" '^unyielded: none$')"
check "the natslive script run from the repository root is the entry's go test to both" \
  "$(contains "$agreement" '^root: go test -count=1 -timeout 25m -tags natslive -run "$pattern" "$pkg"$')"
check "the same script with an argument list no entry reads is refused by both" \
  "$(contains "$agreement" '^other arguments: refused$')"
check "the unit legs' xargs form run from the root is refused by both" \
  "$(contains "$agreement" '^xargs from the root: refused$')"

summary "go-test-step-expansion.py reads a go command behind the variables and wrapper a step writes"

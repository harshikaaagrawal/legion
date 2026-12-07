#!/usr/bin/env python3
"""The test functions each `go test` step of ci.yaml's router runs, which two run and which none.

This is the tool check k1 of dispatch://INFRA-1408 asks for (its A1): it expands every `go test`
step of `.github/workflows/ci.yaml`, and of every workflow a job of it calls, whose working
directory is `packages/envoy`, `packages/envoy/infra` or `packages/daemon` into the test
functions the step really runs - through the step's own packages, `-tags`, `-race`, `-run` and
`-skip`, with `go test -list` - and prints two verdicts over them:

  * every (package, function) pair more than one step runs;
  * every pair some expanded step compiles and no expanded step runs: the package is in that
    step's resolved package list, so the step's test binary holds the function, and no step runs
    it. A `-skip` naming a test no other step's `-run` covers leaves exactly that behind, and
    nothing else here looks for it.

The second verdict is over the packages the expansion already touches, never over every test of
the three modules. A package no step lists at all is outside both verdicts: a tag-gated live
proof no job runs would read as unrun, which is true and tells a reader nothing. A test that is
unrun because its package is only ever listed under a `-run` that leaves it out is the ordinary
case this prints.

It exits 1 when either verdict holds a pair nothing accounts for, and 0 when every pair two
steps run is declared with the requirement that makes it run twice (EXCEPTIONS, in
go_test_step_exceptions.py beside it) and no pair is unrun. EXCEPTIONS covers the first verdict
alone: an entry is keyed on exactly the steps that run the pair, and its requirement answers what
makes it run twice, so neither field has an answer to give about a pair no step runs. An unrun
pair is a hole to close where it is - give
the function to some step's `-run`, or take its package off the step that only builds it - and
the tree held none of them when this verdict was written.

No CI job runs it, and none should. It compiles every test binary of all three modules, the
`-race` ones included. Measured in a Legion pod on a warm module and build cache, the daemon
module alone costs about six minutes of that: `go test -count=1 -list '.*' ./...` over
packages/daemon takes 135 s and prints 4,644 names, and the race listing over
`./internal/daemon/ ./internal/sessionproxy/ ./internal/launcher/` takes 234 s and prints 933.
Five whole runs in that pod took 648 s, 402 s, 387 s, 461 s and 430 s, and a cold cache costs
tens of minutes, for an answer a person needs twice per change (at the head and at the merge
base) rather than once per run. The checks it serves run by hand, before the merge.

Between those hand runs CI holds the plugin-pack part of the property itself. The plugin-pack
step's `-run` and the daemon-go race step's `-skip` are both built from one list,
PLUGIN_PACK_TESTS in ci_job_reads.py, and check-ci-filters.sh pins each step's whole script, so an
edit to either step's text is refused (a step whose script is not its pinned text fails, naming
the step and the first line that differs, and on that line each test its -run or -skip names and
the pin does not, or the other way round) and the two cannot come to name different tests.
ci_job_reads.py's hold_plugin_pack_tests() refuses, at import, a name in that list that the
package no longer declares and a test of agentmodels_omp_test.go the list does not name. And
go-test-step-expansion.test.sh runs this script's step reader, with no `go` command, over every
`go test` step of the head, so a step this script would refuse fails the pull request that makes
it unreadable rather than the next hand run. What CI does not see is what this script decides: a
(package, function) pair two steps of one run run without a declared reason, and one some step
compiles while no step runs it.

It starts no service and needs no Postgres, no NATS, no Docker and no Pulumi: it never runs a
test. `go test -list` builds the test binary and asks it for its names, and each `TestMain` of the
packages here returns before it starts its database, NATS server, container or Pulumi stack when
the run is a listing.

`-race` needs cgo, so run it with `CGO_ENABLED=1` and a C compiler on PATH; a race step otherwise
fails to build and this script stops on that step.

Run it at two commits and compare, which is what k1 asks for - the head in your workspace, the
merge base in a clone under a temporary directory:

    store="$(cd "$WORKSPACE/.jj" && realpath "$(cat repo)")/store"
    cd "$WORKSPACE"
    python3 .github/scripts/go-test-step-expansion.py > "$TMPDIR/head.txt"; echo "head: $?"
    git clone --no-local "$(cd "$store" && realpath "$(cat git_target)")" "$TMPDIR/base"
    git -C "$TMPDIR/base" checkout <merge base>
    cp .github/scripts/go-test-step-expansion.py .github/scripts/audited_scripts.py .github/scripts/go_test_step_exceptions.py "$TMPDIR/base/.github/scripts/"
    (cd "$TMPDIR/base" && python3 .github/scripts/go-test-step-expansion.py) > "$TMPDIR/base.txt"
    echo "base: $?"
    grep '^PAIR' "$TMPDIR/head.txt" > "$TMPDIR/head.pairs"
    grep '^PAIR' "$TMPDIR/base.txt" > "$TMPDIR/base.pairs"
    diff "$TMPDIR/base.pairs" "$TMPDIR/head.pairs"   # empty: the change loses no test

It reads the repository root off its own path, so the copy under the temporary directory checks
itself and not the workspace it was copied from, and it reads a step's directory and its
comment-free lines with `ci_filter_coverage`'s own helpers, which sit beside it in both trees.
Which steps run an audited script, and what they then run, it reads from `audited_scripts.py`,
which it imports; a merge base older than that module does not hold it, so the recipe copies it
beside the tool, with this head's AUDITED_SCRIPTS and the base's scripts, whose digests it checks.
It imports the declared exceptions from `go_test_step_exceptions.py`, which the recipe copies too,
for a merge base older than that module: the `PAIR` lines the diff compares do not read them.
Each job of ci.yaml holds its steps in a `ci-job-<id>.yaml` of its own, so the set of documents
it reads is ci.yaml and every workflow a job of it calls, which it derives with that module's
`called_workflows` (`documents()` below says why it loads them itself).
Keep `GOMODCACHE` and `GOCACHE` the same for both runs: the second run then reuses the first
run's compile.

How it reads a step:

  * the working directory is the step's own `working-directory`, else the job's, else the
    workflow's `defaults.run.working-directory`, else the repository root, as GitHub reads it and
    as check-ci-filters.sh reads it (`ci_filter_coverage.step_workdir`);
  * a `go vet`, `go build`, `go list` or `go install` line runs no test and is skipped; a line it
    cannot read stops the run, since silently skipping a `go test` would hide both a duplicate
    and a function that step is the only one to compile;
  * `-run "$pattern"` assigned from a `$(…)` call of `.github/scripts/go-tagged-tests.sh` is run,
    in the step's own directory, and its output used; a step looping over packages
    (`for pkg in ./core ./seed ./gcp`) is one `go test` per package, each with its own call;
  * a `-skip '^(Name|Name|…)$'` names tests the step leaves out, which are subtracted from what
    the step runs and left in what it compiles, since the binary holds a skipped test and never
    runs it; every other `-skip` pattern is refused rather than read (SKIP_ALTERNATION says why);
  * what a step compiles is a second `go test -list` over the same packages under the same build
    flags and the pattern `.*`, run where the step carries a `-run`, because `-list` answers the
    pattern it is given and a `-run` listing names only the functions the step runs. The second
    listing reuses the first's build, so it costs the test binaries' own run and no compile;
  * `go list … | grep -Ev '…' | xargs go test …` is run as written, in the step's own directory,
    and the packages it prints are the command's packages;
  * a line that sets variables before its command (`GODEBUG=checkfinalizers=1 go test …`) or runs
    it under one of the wrappers GO_WRAPPERS names (`race_memory.py go test …`) is the go command
    behind them: neither changes which test functions run. A value holding `$` and a wrapper that
    tuple does not name are refused rather than guessed at;
  * the CI gotestsum form, `gotestsum --jsonfile "$RUNNER_TEMP/go-test-events/<name>.jsonl"
    --format standard-quiet|standard-verbose --raw-command -- go test -json …`, is read as
    `go test …` by `ci_filter_coverage.as_go_test`, also after assignments or in an xargs tail;
  * a line that queues its command through the harness pool, `<path>harness-pool.sh start
    [--minutes <n>] <name> <command>` (text-checks', envoy-go-build's and
    envoy-go-race-impossible's steps write it), is the command it queues, read as any other line
    is: the pool runs it in the step's own directory and environment, and neither the entry's
    name nor its bound changes which test functions run. The pool's `wait`, with or without
    `exec` and with its `--` options alone, is passed over, since it runs no test;
  * a step of a matrix job that writes `${{ matrix.<key> }}` in its run: is one step per row of
    the job's matrix, each with the row's value written in, since each row is a job of its own:
    a legs job's go test step (`go_legs.py … ${{ matrix.leg }} ${{ strategy.job-total }} |
    xargs go test …`) runs each leg's packages in that leg alone, and `${{ strategy.job-total }}`
    is the number of rows. A matrix of lists is read, and nothing else: an
    `include`, an `exclude` or a matrix an expression computes is refused, as is a key no row
    has;
  * a step whose run: is the path of a script AUDITED_SCRIPTS names
    (`packages/envoy/scripts/database-skips.sh` and `packages/envoy/scripts/backend-count.sh`), alone
    or followed by one of the argument lists
    its entry reads, is read as the `go test` command that entry gives for those arguments, in
    the module it names; a legs step whose run: is `set -o pipefail` and a lister piped to `xargs
    <that path> <an argument list its entry's xargs reads>`, run from that module (envoy-go's unit
    legs), is read as the lister piped to the go test that entry gives, the leg's packages
    appended. A step whose run: holds that script's file name anywhere else, or with
    arguments its entry does not list, is refused, since each entry reads its script only as
    called with what it lists; the test is on the run's raw text, so no quoting, substitution or
    comment hides the script from it. A
    name the shell builds at run time (from a variable, or quoted in pieces) is not in the text,
    and no reading of the text sees it; This script reads no shell script itself: what a script runs
    depends on its control flow, which a line-by-line reading cannot see (a `go test` under
    `if false`, a `cd` in a branch, a test run inside `$(…)`), so each entry is a person's reading
    of the script, pinned by the script's SHA-256. An edit to the script makes the entry stale,
    and this script refuses the step, naming the file, until someone reads the script again and
    updates the entry. A step that runs any other script is read as before, from its own run:
    alone, so a `go test` inside that script is not seen: a step that runs a script from the
    repository root and holds no `go test` of its own is skipped, which is how envoy-go's
    "Count the store-form rows on each backend" (backend-count.sh) was read as running nothing
    until its entry in .github/scripts/audited_scripts.py, and its five tests' second run was in
    neither verdict;
  * a `Benchmark…` name a listing prints is left out of both verdicts: no step passes `-bench`,
    so `go test` builds those functions and runs none of them, and reading every one of them as
    compiled and unrun would say that over and over and name no hole anyone can close.

What it prints: the steps it expanded, the pairs more than one step runs, the pairs some step
compiles and no step runs, the declared exceptions it applied and the ones it did not need, and
every pair a step runs, one per line behind a `PAIR` marker for the diff above. Exit 0 when no
pair is run twice undeclared and none is unrun, 1 when one is, 2 when it cannot read a step or a
`go` command fails.
"""

from __future__ import annotations

import hashlib
import itertools
import re
import shlex
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path

import yaml
from audited_scripts import Unreadable, names_audited, reading_of
from ci_filter_coverage import as_go_test, called_workflows, model_test_specs, script_lines, step_workdir
from go_test_step_exceptions import EXCEPTIONS, MODELS_STEP, MODELS_WORKFLOW, Exception_

ROOT = Path(__file__).resolve().parents[2]
# Repository-relative, as the documents below are keyed and as every message names them.
WORKFLOW = ".github/workflows/ci.yaml"
MODELS_MANIFEST = "tests/models/manifest.json"
# The three Go modules this check covers. packages/daemon joined them with the first pair of
# steps in this repository that share a package through a `-run` and a `-skip` naming the same
# three tests (ci-job-plugin-pack.yaml and ci-job-daemon-go.yaml's race step): the pairing is
# what makes each of the three run exactly once, and a check that cannot see both steps cannot
# see it.
MODULE_DIRS = ("packages/envoy", "packages/envoy/infra", "packages/daemon")


# `go test -list` prints one name per line, then a status line per package.
NAME = re.compile(r"^(Test|Fuzz|Example|Benchmark)[A-Za-z0-9_]*$")
STATUS = re.compile(r"^(ok|FAIL|\?)\s+(\S+)")
# A shell variable, as the steps write it: $pkg or ${pkg}.
SHELL_VAR = re.compile(r"\$(?:([A-Za-z_][A-Za-z0-9_]*)|\{([A-Za-z_][A-Za-z0-9_]*)\})")
FOR_LINE = re.compile(r"^for\s+([A-Za-z_][A-Za-z0-9_]*)\s+in\s+(.+?)\s*;\s*do$")
ASSIGNMENT = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*)=\$\((.+)\)$")
# `… | xargs <command>`: the command is resolved through AUDITED_SCRIPTS where it is a script the
# table names (the API's legs: `xargs scripts/database-skips.sh …`), then read as any other line
# is (go_command below), and refused unless what is left is a go test. So a step that pipes a
# lister into a go test under `env`, variables and a wrapper (the document service's legs:
# `xargs env GODEBUG=… RACE_MEM_LIMIT_KB=… race_memory.py go test …`) is read as that go test,
# and `xargs timeout 60 go test`, `xargs env -C dir go test` or `xargs go vet` are refused.
# `xargs -r` (`--no-run-if-empty`) runs nothing on empty input, which changes no test the command
# runs when it runs, so it is read past.
XARGS = re.compile(r"^(?P<lister>.+?)\s*\|\s*xargs\s+(?:(?:-r|--no-run-if-empty)\s+)?(?P<test>\S.*)$")
# A matrix value as a run: writes it, which GitHub replaces before the shell reads the line.
MATRIX_VALUE = re.compile(r"\$\{\{\s*matrix\.([A-Za-z_][A-Za-z0-9_-]*)\s*\}\}")
# How many jobs the matrix makes, as a run: writes it (a legs step hands it to go_legs.py).
JOB_TOTAL = re.compile(r"\$\{\{\s*strategy\.job-total\s*\}\}")
TAGGED_TESTS = ".github/scripts/go-tagged-tests.sh"


# A variable a step sets before its command, as the steps write it: GODEBUG=checkfinalizers=1.
# A value holding `$` is left for the caller to refuse, since what it expands to is the shell's.
ENV_PREFIX = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=[^$]*$")
# The wrappers a step runs a go command under. Each bounds how the test binary runs and changes
# which tests it runs in no way, so the command behind it is read as though it stood alone; one
# this tuple does not name is refused rather than guessed at. Matched by the end of the word,
# since a step writes the path from its own working directory.
GO_WRAPPERS = (".github/scripts/race_memory.py",)
# go commands that run no test, so a step may hold one and this script need not read it.
NO_TEST_GO = ("build", "vet", "list", "install", "mod", "work", "env", "generate", "tool", "run")
# go test flags whose value is the next argument.
VALUE_FLAGS = ("-run", "-skip", "-tags", "-timeout", "-count", "-parallel", "-cpu", "-bench",
               "-o", "-fuzz", "-fuzztime", "-shuffle", "-exec", "-coverprofile", "-covermode",
               "-p")
# The one `-skip` shape this script reads: the anchored alternation of whole test names
# ci_job_reads.py builds for both steps of this repository that carry one, `^(Name|Name|…)$`.
# Its names are read off the pattern's own text, and every other pattern is refused by name,
# because `go test` runs the real `-skip` through Go's regexp: a Python `re` matched against a
# listing would be a second engine, and two engines that agree on every pattern anyone wrote
# down disagree on the one nobody tried, leaving this script wrong about what a step runs.
SKIP_ALTERNATION = re.compile(r"^\^\(([^()|]+(?:\|[^()|]+)*)\)\$$")


class Refused(Exception):
    """A shape this script will not guess at."""


@dataclass
class Step:
    workflow: str  # repository-relative: the file that holds this step
    job: str
    name: str
    workdir: str  # repository-relative, as the file writes it
    script: str
    # The matrix row this copy of the step is, `leg 2`, or "" for a step of no matrix. Each row
    # is a job of its own with the row's values written into the run:, so each is read apart, but
    # all of them are the one step the file writes.
    row: str = ""

    @property
    def label(self) -> str:
        shown = f"{self.name} ({self.row})" if self.row else self.name
        return f"{self.workflow}'s {self.job} / {shown}"

    # The file and the step's name, which is what an EXCEPTIONS entry declares: a step name is
    # unique within the file that holds it, while a job id is ci.yaml's and the name of the step
    # may be another file's too (release-envoy-infra.yaml has its own "Unit test envoy-infra").
    # A matrix row is keyed on its step's own name, not the row: the rows of a legs step run
    # disjoint shares of one step's tests, so a pair one row runs is a pair that step runs, and an
    # entry declared on the step holds for whichever row its tests fall in.
    @property
    def key(self) -> tuple[str, str]:
        return (self.workflow, self.name)

    @property
    def directory(self) -> Path:
        return ROOT / self.workdir


@dataclass
class GoTest:
    """One `go test` command of one step."""

    step: Step
    text: str
    packages: list[str]
    tags: str = ""
    race: bool = False
    run: str = ""
    skip: str = ""  # the pattern as the step writes it; skip_names reads the names out of it
    resolved: list[str] = field(default_factory=list)  # import paths


def shell(script: str, cwd: Path, what: str) -> str:
    """A line of a step's own script, run in the step's own directory."""
    done = subprocess.run(["bash", "-c", f"set -euo pipefail\n{script}"],
                          cwd=cwd, capture_output=True, text=True)
    if done.returncode != 0:
        raise Refused(f"{what} exited {done.returncode}\n"
                      f"    $ {script}\n{indent(done.stderr or done.stdout)}")
    return done.stdout


def go(args: list[str], cwd: Path, what: str) -> str:
    done = subprocess.run(args, cwd=cwd, capture_output=True, text=True)
    if done.returncode != 0:
        hint = ("\n    -race needs CGO_ENABLED=1 and a C compiler."
                if "-race" in args and "cgo" in (done.stderr or "") else "")
        raise Refused(f"{what} exited {done.returncode}\n"
                      f"    $ {shlex.join(args)} (in {cwd}){hint}\n{indent(done.stderr)}")
    return done.stdout


def indent(text: str) -> str:
    return "".join(f"    | {line}\n" for line in (text or "").strip().splitlines())


def expand(text: str, variables: dict[str, str]) -> str:
    def one(match: re.Match[str]) -> str:
        name = match.group(1) or match.group(2)
        if name not in variables:
            raise Refused(f"the shell variable ${name} is set outside the step, or not at all")
        return variables[name]

    return SHELL_VAR.sub(one, text)


def documents() -> dict:
    """ci.yaml and every workflow a job of it calls, keyed by repository-relative path. A job of
    ci.yaml keeps its id, its `needs: changes` and its whole `if:` there and holds its steps in
    the `ci-job-<id>.yaml` its `uses:` names, so ci.yaml alone holds none of the `go test` steps
    below. The set is the one check-ci-filters.sh reads, derived with that check's own
    `called_workflows`; it is loaded here rather than through `ci_filter_coverage`'s
    `workflow_documents`, which roots itself at the current working directory and appends to the
    checker's problem list, because this script roots itself at its own path (the module header
    says why) and refuses instead."""
    found = {WORKFLOW: yaml.safe_load((ROOT / WORKFLOW).read_text()) or {}}
    for path, job_id in called_workflows(found[WORKFLOW]).items():
        if not (ROOT / path).is_file():
            raise Refused(f"job {job_id} of {WORKFLOW} calls {path}, which is not in the "
                          f"repository, so the steps it runs are read by nothing here")
        found[path] = yaml.safe_load((ROOT / path).read_text()) or {}
    return found


def model_steps(path: str, job: str, name: str, script: str) -> list[Step]:
    """List the manifest's Go tests across all legs of each model."""
    if not re.search(r'(?m)^\s*"\$RUNNER_TEMP/models" run "\$MODEL" \$\{MODEL_LEG:\+--leg "\$MODEL_LEG"\}'
                     r' --depth "\$MODELS_DEPTH" --enforce-limit(?:\s|$)', script):
        raise Refused(f"{path}'s {job} / {name}: expected the command to run the selected model "
                      "with optional --leg and required --enforce-limit")
    try:
        steps = []
        for model, module, package, pattern, tags in model_test_specs(ROOT):
            if module not in MODULE_DIRS:
                continue
            argv = ["go", "test", *(["-tags", ",".join(tags)] if tags else []),
                    "-trimpath", "-count=1", "-json", "-run", pattern, package]
            steps.append(Step(path, job, name, module, shlex.join(argv), row=model))
        return steps
    except (KeyError, OSError, ValueError, TypeError, AttributeError, RecursionError) as exc:
        raise Refused(f"{path}'s {job} / {name}: cannot read {MODELS_MANIFEST}: {exc}") from exc


def steps_of(found: dict) -> list[Step]:
    """Every step of those documents whose run: holds a `go test`, or names an AUDITED_SCRIPTS
    script, and whose directory is one of the three modules. A step of a matrix job that writes a
    matrix value is one step per row, read with the row's values written in. The directory and the
    comment-free lines are read with check-ci-filters.sh's own helpers
    (ci_filter_coverage.step_workdir, script_lines), so this tool and the gate agree on what a
    step runs and where."""
    steps = []
    for path, document in found.items():
        for job, body in (document.get("jobs") or {}).items():
            for index, step in enumerate((body or {}).get("steps", []) or []):
                script = step.get("run")
                if not script:
                    continue
                workdir = step_workdir(document, body, step)
                name = step.get("name") or f"step {index + 1}"
                if (path, name) == (MODELS_WORKFLOW, MODELS_STEP):
                    steps.extend(model_steps(path, job, name, script))
                    continue
                # The one test of whether a run: names an audited script, which reading_of starts
                # from too, so a step that reaches it here is one that test names.
                audited = bool(names_audited(as_go_test(script)))
                if not audited and (workdir not in MODULE_DIRS
                                    or not re.search(r"\bgo\s+test\b", "\n".join(script_lines(script)))):
                    continue
                for row, text in rows_of(path, job, name, body, script):
                    read = audited_step(path, job, name, workdir, text, row)
                    if read is not None:
                        steps.append(read)
                    elif workdir in MODULE_DIRS:
                        steps.append(Step(workflow=path, job=job, name=name, workdir=workdir, script=text, row=row))
    return steps


def rows_of(path: str, job: str, name: str, body: dict, script: str) -> list[tuple[str, str]]:
    """The step's run: text once, with no row (""), or, when the run: writes a matrix value, once
    per row of the job's matrix, with the row's label (`leg 2`) and its values written in, since
    each row is a job of its own: a legs job's step (`go_legs.py … ${{ matrix.leg }} ${{
    strategy.job-total }} | xargs …`) runs each leg's packages in that leg alone. The step keeps its
    own name in every row (Step.row holds the row), so an EXCEPTIONS entry declared on the step
    holds whichever leg its tests fall in."""
    if not MATRIX_VALUE.search(script):
        return [("", script)]
    rows = matrix_rows(f"{path}'s {job} / {name}", body)
    found = []
    for row in rows:
        def value(match: re.Match[str], row: dict = row) -> str:
            if match.group(1) not in row:
                raise Refused(f"{path}'s {job} / {name}: its run: writes matrix.{match.group(1)}, "
                              f"which no row of the job's matrix has")
            return str(row[match.group(1)])
        label = ", ".join(f"{key} {row[key]}" for key in row)
        found.append((label, JOB_TOTAL.sub(str(len(rows)), MATRIX_VALUE.sub(value, script))))
    return found


def matrix_rows(label: str, body: dict) -> list[dict]:
    """The rows of a job's matrix of lists, each the values one of its jobs gets, in GitHub's
    order. Any other shape is refused rather than guessed at: an `include` or `exclude` changes the
    rows in ways this reading does not follow, and a matrix an expression computes is known only
    when the run starts."""
    matrix = ((body or {}).get("strategy") or {}).get("matrix")
    if not isinstance(matrix, dict) or not matrix:
        raise Refused(f"{label}: its run: writes a matrix value, and the job has no matrix of lists to read it from")
    if "include" in matrix or "exclude" in matrix or not all(isinstance(v, list) and v for v in matrix.values()):
        raise Refused(f"{label}: its job's matrix is not a matrix of lists alone, which is the one shape read here")
    keys = list(matrix)
    return [dict(zip(keys, values)) for values in itertools.product(*(matrix[key] for key in keys))]


def audited_step(workflow: str, job: str, name: str, workdir: str, script: str, row: str = "") -> Step | None:
    """The step a run: that is an AUDITED_SCRIPTS script makes: audited_scripts.reading_of's
    reading of it, in its entry's module - the one reading of such a step, which check-ci-filters.sh's
    TAG_RUNS rule takes too - or None where the run's text holds no such script's file name. A
    run: that names one in a form no entry reads (reading_of's Unreadable) is refused by step, as is a
    script whose text no longer has its entry's SHA-256. For a legs step the reading is the lister
    piped into the entry's go test, which read_block's xargs branch then reads, with the packages
    the lister prints. `row` is the matrix row the run: is, kept on the step."""
    label = f"{workflow}'s {job} / {name}" + (f" ({row})" if row else "")
    try:
        reading = reading_of(workdir, as_go_test(script))
    except Unreadable as unreadable:
        raise Refused(f"{label}: {unreadable}") from None
    if reading is None:
        return None
    digest = hashlib.sha256((ROOT / reading.path).read_bytes()).hexdigest()
    if digest != reading.entry.sha256:
        raise Refused(f"{label}: {reading.path} has SHA-256 {digest}, and its entry in "
                      f".github/scripts/audited_scripts.py's AUDITED_SCRIPTS was read from "
                      f"{reading.entry.sha256}; read the script again and update the entry's "
                      "commands and digest")
    return Step(workflow=workflow, job=job, name=name, workdir=reading.entry.module, row=row,
                script=reading.script)


def commands_of(step: Step) -> list[GoTest]:
    """Every `go test` a step's script starts, each with its packages, tags, -race and -run."""
    found: list[GoTest] = []
    read_block(step, step.script.splitlines(), {}, found)
    if not found:
        raise Refused(f"{step.label}: its run: holds `go test` and no command this script can read")
    return found


def read_block(step: Step, lines: list[str], variables: dict[str, str],
               found: list[GoTest]) -> None:
    index = 0
    while index < len(lines):
        line = lines[index].strip()
        index += 1
        if not line or line.startswith("#") or line.startswith("set "):
            continue
        if re.fullmatch(r"(?:exec\s+)?\S*\.github/scripts/harness-pool\.sh\s+wait(?:\s+--[\w-]+)*", line):
            continue

        loop = FOR_LINE.match(line)
        if loop:
            body, index = loop_body(step, lines, index)
            for value in shlex.split(expand(loop.group(2), variables)):
                read_block(step, body, {**variables, loop.group(1): value}, found)
            continue

        assignment = ASSIGNMENT.match(line)
        if assignment:
            name, inner = assignment.group(1), expand(assignment.group(2), variables)
            if TAGGED_TESTS not in inner:
                raise Refused(f"{step.label}: this script runs only a $(…) call of "
                              f"{TAGGED_TESTS}, not `{inner}`")
            variables[name] = shell(inner, step.directory, f"{step.label}: {inner}").strip()
            continue

        piped = XARGS.match(line)
        if piped:
            lister = expand(piped.group("lister"), variables)
            printed = shell(lister, step.directory, f"{step.label}: {lister}").split()
            if not printed:
                raise Refused(f"{step.label}: `{lister}` printed no package")
            # An AUDITED_SCRIPTS script piped into here was resolved to its go test by audited_step
            # before this step was made. go_command reads the tail past `env`, assignments and
            # the supported wrappers.
            # The jsonfile path is not a test argument. Remove it before expanding shell variables.
            tail = expand(as_go_test(piped.group("test")), variables)
            words, command = go_command(tail)
            if not (len(words) > 1 and words[0] == "go" and words[1] == "test"):
                raise Refused(f"{step.label}: `{tail}`, what this step pipes into xargs, is no go test")
            found.append(parse_go_test(step, command, printed))
            continue

        words, command = go_command(line)
        if len(words) > 1 and words[0] == "go" and words[1] in NO_TEST_GO:
            continue
        if len(words) > 1 and words[0] == "go" and words[1] == "test":
            found.append(parse_go_test(step, expand(command, variables), []))
            continue
        raise Refused(f"{step.label}: this script cannot read `{line}`")


def go_command(line: str) -> tuple[list[str], str]:
    """The command a line runs, with the variables it sets before it, the pool it queues it through
    and the wrapper it runs it under dropped: its words, and its text with those words removed.

    A step writes `GODEBUG=checkfinalizers=1 go test …`,
    `RACE_MEM_LIMIT_KB=8388608 ../../.github/scripts/race_memory.py go test …` and
    `../../.github/scripts/harness-pool.sh start [--minutes <n>] <name> go test …`. None of the
    variables, the pool and the wrapper changes which test functions the command runs, which is
    all this script reads, so all three are dropped. The CI gotestsum form likewise reads as its go
    test. A value holding `$`, an unknown wrapper and a pool line that queues nothing (a `wait`)
    are left for the caller, which passes over the wait and refuses the rest. The text is cut word
    by word off the line itself, so the quoting of the arguments is the line's own.
    """
    rest = line.strip()
    # `xargs env NAME=value … <command>`: xargs runs a program, not a shell, so a step that must
    # set a variable for the command it pipes into writes `env`. It changes no test the command
    # runs, so it is dropped as the variables themselves are.
    if rest.split(None, 1)[:1] == ["env"] and len(rest.split(None, 1)) == 2:
        rest = rest.split(None, 1)[1]
    while True:
        head = rest.split(None, 1)
        if len(head) == 2 and ENV_PREFIX.match(head[0]):
            rest = head[1]
            continue
        break
    # `<path>harness-pool.sh start [--minutes <n>] <name> <command>`: the pool runs the command
    # in the step's own directory and environment, so the command it queues is read in its place.
    head = rest.split(None, 2)
    if len(head) == 3 and head[0].endswith(".github/scripts/harness-pool.sh") and head[1] == "start":
        args = head[2]
        if args.split(None, 1)[0] == "--minutes":
            minutes = re.fullmatch(r"--minutes\s+[0-9]+\s+(.+)", args)
            if not minutes:
                return rest.split(), rest
            args = minutes[1]
        # Drop one shell word for the name, leaving the queued command's own quoting intact.
        queued = re.fullmatch(r"""(?:[^\s'"\\;&|<>()]|'[^']*'|"(?:[^"\\]|\\.)*"|\\.)+\s+(.+)""", args)
        if queued:
            return go_command(queued[1])
    rest = as_go_test(rest)
    head = rest.split(None, 1)
    if len(head) == 2 and head[0].endswith(GO_WRAPPERS) and head[1].split(None, 1)[0] == "go":
        rest = head[1]
    return rest.split(), rest


def loop_body(step: Step, lines: list[str], index: int) -> tuple[list[str], int]:
    body, depth = [], 1
    while index < len(lines):
        line = lines[index].strip()
        index += 1
        if FOR_LINE.match(line) or line.startswith("while ") or line.startswith("until "):
            depth += 1
        elif line == "done":
            depth -= 1
            if depth == 0:
                return body, index
        body.append(line)
    raise Refused(f"{step.label}: a `for` loop with no `done`")


def skip_names(pattern: str) -> list[str] | None:
    """The test names an anchored alternation leaves out, or None for a pattern of any other
    shape, which the caller refuses by name rather than guessing at."""
    match = SKIP_ALTERNATION.match(pattern)
    if not match:
        return None
    names = match.group(1).split("|")
    return names if all(NAME.match(name) for name in names) else None


def parse_go_test(step: Step, text: str, appended: list[str]) -> GoTest:
    """The packages, -tags, -race, -run and -skip of one `go test` command, read with the words
    `appended` after its own, as xargs appends what its lister printed: a packages list, and, for
    a leg that runs a group of a package's tests, an anchored `-run=^(…)$` before the package."""
    command = GoTest(step=step, text=text, packages=[])
    words = shlex.split(text) + list(appended)
    position = words.index("test") + 1
    while position < len(words):
        word = words[position]
        position += 1
        if word == "-race":
            command.race = True
        elif word.startswith("-"):
            flag, _, value = word.partition("=")
            if not value and flag in VALUE_FLAGS:
                value = words[position]
                position += 1
            if flag == "-run":
                command.run = value
            elif flag == "-skip":
                if skip_names(value) is None:
                    raise Refused(f"{step.label}: `{text}` skips by `{value}`, and this script "
                                  "reads only the anchored alternation of whole test names, "
                                  "`^(Name|Name|…)$`, that ci_job_reads.py writes")
                command.skip = value
            elif flag == "-tags":
                command.tags = value
            elif flag == "-bench":
                raise Refused(f"{step.label}: `{text}` runs benchmarks, which this script "
                              "does not expand")
        else:
            command.packages.append(word)
    if not command.packages:
        raise Refused(f"{step.label}: `{text}` names no package")
    return command


def build_flags(command: GoTest) -> list[str]:
    flags = []
    if command.tags:
        flags += ["-tags", command.tags]
    if command.race:
        flags.append("-race")
    return flags


def resolve(command: GoTest) -> None:
    out = go(["go", "list", "-f", "{{.ImportPath}}", *build_flags(command), *command.packages],
             command.step.directory, f"{command.step.label}: go list of `{command.text}`")
    command.resolved = out.split()
    if not command.resolved:
        raise Refused(f"{command.step.label}: `{command.text}` lists no package")


def listing(command: GoTest, pattern: str) -> dict[str, list[str]]:
    out = go(["go", "test", "-count=1", "-list", pattern, *build_flags(command), *command.resolved],
             command.step.directory,
             f"{command.step.label}: go test -list {pattern} of `{command.text}`")
    names: dict[str, list[str]] = {}
    pending: list[str] = []
    for line in out.splitlines():
        line = line.strip()
        if NAME.match(line):
            pending.append(line)
            continue
        status = STATUS.match(line)
        if not status:
            continue  # a test binary's own output, which names no test
        kind, package = status.group(1), status.group(2)
        if kind == "FAIL":
            raise Refused(f"{command.step.label}: `go test -list` failed on {package}\n{indent(out)}")
        names[package] = pending
        pending = []
    missing = [p for p in command.resolved if p not in names]
    if missing:
        raise Refused(f"{command.step.label}: `go test -list` printed no result line for "
                      f"{', '.join(missing)}\n{indent(out)}")
    return names


def list_tests(command: GoTest) -> tuple[dict[str, list[str]], dict[str, list[str]]]:
    """What each package of one command runs, and what it compiles.

    `go test -list` answers the pattern it is given, so what the step runs is a listing under the
    step's own `-run` and what its test binary holds is a listing under `.*`: the same packages
    under the same build flags, and a second run of binaries the first listing already built. A
    command carrying no `-run` lists once, and both answers are that one listing.

    A `-skip` prints in either listing, since `-list` names the tests a `-skip` would keep from
    running, so it is subtracted from what the step runs and left in what it compiles - which is
    what a skipped test is: built into the binary and never run by it.
    """
    compiled = listing(command, ".*")
    skipped = set(skip_names(command.skip) or ())  # the parse refused every other shape
    run = compiled if not command.run else listing(command, command.run)
    return ({package: [name for name in names if name not in skipped]
             for package, names in run.items()}, compiled)


Expansion = tuple[list[Step], dict[tuple[str, str], list[Step]],
                  dict[tuple[str, str], list[Step]], list[str]]


def expansion() -> Expansion:
    """Every (package, function) pair, the steps that run it, the steps whose test binary holds
    it whether they run it or not, and a line per step. A step runs no function it does not
    compile, so the second map holds every key of the first and the pairs no step runs besides."""
    found = documents()
    steps = steps_of(found)
    if not steps:
        raise Refused(f"{WORKFLOW} and the {len(found) - 1} workflow(s) its jobs call have no "
                      f"`go test` step in {' or '.join(MODULE_DIRS)}")
    pairs: dict[tuple[str, str], list[Step]] = {}
    built: dict[tuple[str, str], list[Step]] = {}
    report = []
    for step in steps:
        commands = commands_of(step)
        functions = 0
        compiled_count = 0
        packages: set[str] = set()
        for command in commands:
            resolve(command)
            run, compiled = list_tests(command)
            for package, names in compiled.items():
                packages.add(package)
                for name in names:
                    if name.startswith("Benchmark"):
                        continue  # no step passes -bench, so no step runs it
                    compiled_count += 1
                    holders = built.setdefault((package, name), [])
                    if step not in holders:
                        holders.append(step)
            for package, names in run.items():
                for name in names:
                    if name.startswith("Benchmark"):
                        continue
                    functions += 1
                    runners = pairs.setdefault((package, name), [])
                    if step not in runners:
                        runners.append(step)
        report.append(f"  {step.label}")
        report.append(f"      in {step.workdir}: {len(commands)} go test command(s), "
                      f"{len(packages)} package(s), {functions} function(s) run of "
                      f"{compiled_count} compiled")
        for command in commands:
            report.append(f"      -run {command.run or '(none)'}"
                          f"{' -skip ' + command.skip if command.skip else ''}"
                          f"{' -tags ' + command.tags if command.tags else ''}"
                          f"{' -race' if command.race else ''}"
                          f": {len(command.resolved)} package(s)")
    return steps, pairs, built, report


def match_exception(package: str, name: str, runners: list[Step]) -> Exception_ | None:
    keys = frozenset(step.key for step in runners)
    for entry in EXCEPTIONS:
        if entry.steps != keys or entry.package != package:
            continue
        if entry.functions is None or name in entry.functions:
            return entry
    return None


def main() -> int:
    if len(sys.argv) > 1:
        print(f"usage: {Path(sys.argv[0]).name} (no arguments)", file=sys.stderr)
        return 2
    for entry in EXCEPTIONS:
        if not entry.requirement.strip():
            print(f"exception over {entry.package} names no requirement, so it is not one",
                  file=sys.stderr)
            return 2

    try:
        steps, pairs, built, report = expansion()
    except Refused as refusal:
        print(f"refused: {refusal}", file=sys.stderr)
        return 2

    print(f"# go test step expansion of {WORKFLOW} and the workflows its jobs call, under {ROOT}")
    print("# Every test function each go test step of packages/envoy, packages/envoy/infra and")
    print("# packages/daemon runs, through go test -list over the step's own packages, -tags,")
    print("# -race, -run and -skip, and every function such a step compiles and no step runs.")
    print("# Run it at two commits and compare the pair sets:")
    print("#   grep '^PAIR' head.txt > head.pairs; grep '^PAIR' base.txt > base.pairs")
    print("#   diff base.pairs head.pairs      (empty: the two commits run the same functions)")
    print("# Check k1 of dispatch://INFRA-1408. No CI job runs this script; the module header")
    print("# says why, and what it needs (CGO_ENABLED=1 for the -race steps, no service).")
    print()
    print(f"== steps expanded ({len(steps)}) ==")
    print("\n".join(report))
    print()

    duplicates = sorted((package, name, runners)
                        for (package, name), runners in pairs.items() if len(runners) > 1)
    numbered = {entry: number for number, entry in enumerate(EXCEPTIONS, start=1)}
    applied: dict[Exception_, list[str]] = {entry: [] for entry in EXCEPTIONS}
    undeclared = []
    print(f"== pairs more than one step runs ({len(duplicates)}) ==")
    if not duplicates:
        print("  none")
    for package, name, runners in duplicates:
        entry = match_exception(package, name, runners)
        print(f"  {package} {name}")
        for step in sorted(runners, key=lambda s: s.label):
            print(f"      {step.label}")
        if entry is None:
            undeclared.append((package, name))
            print("      undeclared: no exception covers this pair")
        else:
            applied[entry].append(f"{package} {name}")
            print(f"      declared by exception {numbered[entry]} below")
    print()

    unrun = sorted(pair for pair in built if pair not in pairs)
    print(f"== pairs some step compiles and no step runs ({len(unrun)}) ==")
    if not unrun:
        print("  none")
    for package, name in unrun:
        print(f"  {package} {name}")
        for step in sorted(built[(package, name)], key=lambda s: s.label):
            print(f"      compiled by {step.label}")
    print()

    print(f"== declared exceptions ({len(EXCEPTIONS)}) ==")
    for entry in EXCEPTIONS:
        names = ", ".join(entry.functions) if entry.functions else "every function both steps run"
        print(f"  exception {numbered[entry]}: {entry.package}: {names}")
        for job, step in sorted(entry.steps):
            print(f"      step: {job} / {step}")
        print(f"      requirement: {entry.requirement}")
        if applied[entry]:
            print(f"      applied to {len(applied[entry])} pair(s):")
            for pair in applied[entry]:
                print(f"        {pair}")
        else:
            print("      not needed: no pair of these steps matched it")
    print()

    print(f"== every pair a step runs ({len(pairs)}) ==")
    for package, name in sorted(pairs):
        print(f"PAIR\t{package}\t{name}")
    print()

    if undeclared or unrun:
        if undeclared:
            print(f"{len(undeclared)} pair(s) run by more than one step and declared by none; "
                  "each is a test two steps of one run run.", file=sys.stderr)
        if unrun:
            print(f"{len(unrun)} pair(s) some step compiles and no step runs; each is a test a "
                  "step of this run builds into its binary and no step of this run calls.",
                  file=sys.stderr)
        return 1
    print(f"No undeclared duplicate and no unrun pair: {len(pairs)} pair(s) run over "
          f"{len(steps)} step(s), {len(duplicates)} of them declared.")
    return 0


if __name__ == "__main__":
    sys.exit(main())

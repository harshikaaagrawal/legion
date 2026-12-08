#!/usr/bin/env bash
# An image workflow that filters its triggers by path publishes nothing for a change to an input
# its filter leaves out, and no pin can then name that commit. So every trigger that builds an
# image must cover every file the build reads: each context source a `COPY`, `ADD` or
# `RUN --mount=type=bind` names, the Dockerfile, the `.dockerignore` that shapes the context, and
# the workflow file that runs the build.
#
# The one build form this check READS is a `docker/build-push-action` step, whose `context` and
# `file` name the tree and the Dockerfile: literal paths, or a called workflow's string inputs,
# which every local caller must pass as literal paths and which are read once per caller.
# Everything else is an allowlist or a net:
#
#   * `uses:` is an ALLOWLIST. A build action cannot be spotted by name — `depot/build-push-
#     action` and `mr-smithers-excellent/docker-build-push` are both real — so an action that
#     is not `docker/build-push-action` and not in NON_BUILDING_ACTIONS is refused. A local
#     `./` action is READ, never trusted for being local: a composite's `runs.steps` get these
#     same rules recursively, and a local action that is not composite is as opaque as a remote
#     one — `docker/build-push-action` is itself a JavaScript action — so `using: docker`,
#     `using: node*` and a missing `using` are all refused unless NON_BUILDING_ACTIONS names
#     it. A local `./<dir>/<rest>` whose `<dir>` is the `path:` of an `actions/checkout` step
#     of the same job (checkout_paths) is this repository's own action at another commit, so
#     the file READ is this tree's `<rest>/action.yml`. A second checkout of this same
#     repository holds this same repository's actions, and it can introduce no image builder
#     this check does not already read at `<rest>`, because `<rest>` is where every other
#     caller uses it; `.github/workflows/ci.yaml#tool-fallback` job runs the merge base's seven installs that
#     way. A step counts only where it checks out this same repository: one that names no
#     `repository:`, or names this one. A checkout of another repository writes that
#     repository's tree at `<dir>`, and the action it holds there is one this check never
#     reads, so `./<dir>/<rest>` under it is refused as any other unknown path is. The rule
#     refuses what it always did besides: a local `uses:` into a directory no checkout
#     of the job creates, and one whose `<rest>` names no action of this tree. That typo is
#     what the refusal exists to catch. A job-level `uses:` must be a `./.github/workflows/`
#     call, which triggers_for traces. One call by this repository's own name is read as the
#     local call it stands for by the two readers that ask called_workflow: the scan of every
#     job, which refuses a call outside this repository, and calling_jobs, through which
#     triggers_for and unready_triggers trace a called file's triggers to its callers. To them
#     .github/workflows/ci-results-push.yaml's job calling exactly
#     cybermonklabs/legion/.github/workflows/ci-results.yaml@main is a call of
#     ./.github/workflows/ci-results.yaml: the scan does not refuse it, and that file's
#     triggers are traced through that caller. local_call, builds_only's reader of a call,
#     reads the `uses:` text itself, so builds_only does not follow this one. Dispatch takes a
#     push run only where its referenced workflows name that file at `refs/heads/main`, so the
#     call names main and not the local path, and rule 27 (p) of check-ci-filters.sh holds it
#     exactly; this tree's copy of the file stands in for main's, which this check reads on
#     main. The same text in another file, and another file or another ref in that one, is
#     refused as any call outside this repository is.
#   * The build action's `with:` keys are an ALLOWLIST (BUILD_ACTION_INPUTS). A key this check
#     has not read may name another tree the build receives — `build-contexts`, `secret-files`
#     — which the trigger would then owe, so an unlisted key is refused. `cache-from` is
#     listed but also read, since `type=local,src=…` is a local tree.
#   * A file COMPUTED INTO a build's inputs is DATA (COMPUTED_BUILD_INPUTS). A `with:` value
#     may be a job's output rather than a literal — `.github/workflows/ci-image-build.yaml#labels:`
#     uses the recipe hash its prepare job computes — and the file that computes it decides the bytes the
#     build pushes while no `COPY` names it and no key of the step holds its path. Such a file
#     is listed by (workflow, job, path, the argument for it) and then read like a file of the
#     context: the trigger owes it coverage, and the reverse check below does not call it a
#     path no image build reads. Nothing is inferred — a file no entry names is not read — and
#     an entry that reaches no build of a tree holding its workflow, or whose path that tree
#     has not got, fails rather than rotting.
#   * GATES are an ALLOWLIST: unknown means refused, never ungated. A gate resolves to
#     `dorny/paths-filter` outputs tested `== 'true'` and joined by `||`, to event terms, or to
#     terms that cannot narrow by path, or it is refused. The `changes` output such a test names
#     is read WHOLE, never searched for a `steps.<id>.outputs.<name>` inside it: a reference a
#     term this check has not read decides reaches the job narrower than its filter, and
#     crediting the job with the filter's whole coverage would assert a build the gate does not
#     start. Two shapes are read (output_filter): the PLAIN one, where the reference is a `||`
#     disjunct of its own — `${{ steps.filter.outputs.x }}`, and the shape of ci.yaml's outputs, `${{
#     steps.scope.outputs.every_job && 'true' || steps.filter.outputs.x }}`, whose earlier disjunct can
#     only hand the job the string 'true' — and the NARROWED one, where the reference is the last
#     `&&` conjunct of its disjunct, `${{ <term> && steps.filter.outputs.x || 'false' }}`, the shape
#     of the held-back outputs of `.github/workflows/ci.yaml#changes`. A narrowed output runs the job on fewer changes than its
#     filter selects, so it is admitted only for a job whose every `docker/build-push-action`
#     step publishes nothing (step_publishes): there a change the filter selects publishes no
#     image either way, so no pin can name the commit it skipped. Every other shape is refused.
#     GitHub compares case-insensitively,
#     so this check does too. A filter is read under its step's `predicate-quantifier`: under
#     `some` (the default) a file matches when any pattern does, and a `!` pattern, which
#     there matches every file outside it, is refused; under `some-with-excludes` a file
#     matches when a pattern without `!` does and no `!` pattern does, so a `!` pattern
#     excludes. Any other quantifier (`every` among them), and a pattern holding a brace, which
#     picomatch expands, are refused. The filters are read where the action reads them: from
#     the file a step's `filters` input names, once however many gates it decides. ci.yaml's
#     changes job names the file it computes when it runs (`${{ runner.temp }}/ci-filters.yaml`,
#     .github/scripts/ci-filters-generate.sh), which this check reads from the path
#     CI_FILTERS_FILE gives - the lint job hands it the file its own run's changes job wrote - and,
#     with none given, computes itself with `.github/scripts/check-ci-filters.sh generate`, the
#     changes job's whole computation (about a minute on a CI runner, several in a busy pod; a
#     local run that has a filters file at hand names it in CI_FILTERS_FILE). A file
#     that is absent, refuses the open, is not valid YAML, holds no mapping or was written because
#     the filters could not be computed (its first line `# FAIL-OPEN:`) is refused, naming the file.
#     One more term is
#     admitted beside the filters, in a job's `if:` only: a
#     CALL MODE, `inputs.<name> == ''`, exactly the empty literal, on a <name> the workflow's
#     own `on.workflow_call.inputs` declares `type: string` with no `default` or `default:
#     ""`, and that its `on.workflow_dispatch.inputs` leaves out or declares the same way. A
#     call that leaves such an input out gets its default, "", a dispatch that sets no value
#     gets "", and a run of a trigger with no inputs (`push`, `pull_request`) has it null,
#     which GitHub compares equal to '' (both coerce to 0), so the build runs on every run
#     whose starter leaves the input out. worker-image.yaml's build job runs only on
#     `inputs.attest_digest == ''`, so release.yaml's attest-only call, which sets
#     attest_digest, skips it. The caller picks that value, not the change, and every caller's
#     triggers and gates are traced below as triggers of this workflow anyway. That shape is
#     the one this check admits, because it knows it to be '' wherever no starter sets it; the
#     check does not model GitHub's number coercion beyond it, so every other test of an input
#     is refused rather than reasoned about, whether or not it would hold while the input is
#     left out: `== ''` on a non-empty default, on a boolean or number input, or on one
#     `workflow_dispatch` declares with a non-empty default or another type; any `!=`; and
#     `== '<non-empty>'`. The one gap: this check does not read a caller's `with:`, so a
#     caller passing a path-derived value (a paths-filter output, say) into such an input
#     would narrow by path unseen. No caller does that today, and review holds it. Everywhere
#     else an `inputs.` term is refused: in a step's `if:`, in a workflow without
#     `workflow_call` or whose `workflow_call` does not declare that input as such a string,
#     and in any shape but `== ''`.
#     One gate of one job is admitted as DATA rather than as a shape, the way
#     NOT_A_BUILD_STEPS admits one run step: PINNED_IMAGE_GATES below lists a gate by
#     (workflow, job, the term's exact text) with the argument that makes it sound, and a
#     term that matches an entry is passed over where every other term of that shape is
#     refused. It is not a shape anyone can spell their way into: another workflow wanting
#     the same thing writes its own entry and gets read by a person, and an entry that
#     excuses no gate fails this check rather than rotting. Its own comment says what such
#     an argument must prove.
#   * A build in a `run:` step is DETECTED, and EVERY detection is refused - there is no
#     pattern that can excuse one. The detector judges ONE COMMAND at a time and is drawn
#     broad: a container-CLI word followed later on the command by `build`, `bake` or `b`, the
#     other builders, and `compose up|run|create|watch` without `--no-build`. A broad detector
#     needs an escape hatch for its false positives, and that hatch is DATA, not a shape:
#     NOT_A_BUILD_STEPS lists steps by (workflow, job, step `id:`) - ids, because a step's name
#     is neither required nor unique - pinning the FULL TEXT of each command that hit and why
#     the step builds nothing. A step can be listed when its own text is the whole story - a
#     loose hit, or an anchored one carrying an inspecting flag like `--print` or `--check`.
#     What cannot is a command whose build is not in the step: compose's build lives in its
#     compose file and earthly's in its Earthfile, and a plain build, `docker commit` or
#     `docker import` always makes one. A hit on a listed step is excused
#     and printed while its commands still match exactly; a hit anywhere else, or one the entry
#     did not describe, is refused. An entry matching no step or several fails the check rather
#     than rotting. So a build is admitted only when the detector misses it (e.g. a builder it
#     does not name, a variable-named engine, a script file, text piped to a shell, a
#     non-shell `shell:` - the paragraph above RUN_STEP_BUILD is the list), or when its step is
#     listed in NOT_A_BUILD_STEPS. Measured over 117 build shapes: all 117 detected, 0 of this
#     repository's 122 run steps matched, and the list is empty - nothing is excused today.
#
# A trigger that builds an image is, in its workflow and in every workflow that calls that one
# through `workflow_call`, a `push`, `pull_request`, `pull_request_target` or `merge_group`
# event. An event with no `paths` covers everything; `paths-ignore` covers whatever it does not
# name. A job whose `if:` tests `needs.<job>.outputs.<name> == 'true'` for several outputs
# joined by `||` runs only when one of them is set, so an input is covered only if the event
# covers it AND one of those filters does. That holds for the build step's own `if:`, for the
# job that builds, for a job that calls a workflow which builds, and for every job either of
# those transitively `needs:` — GitHub skips a job whose needed job was skipped — so separate
# gates AND while the filters inside one `if:` OR. `always()` and `!cancelled()` run past a
# skipped need, but a `needs.<job>.result` the same `if:` demands re-imposes that job's gate
# unless the comparison still admits `skipped`.
#
# Two more kinds of term in those same `if:`s are read. A top-level `&&` conjunct made only of
# `github.event_name == '<event>'` terms joined by `||` admits just those events, and a
# `github.event_name != '<event>'` conjunct excludes that one, so coverage is owed only on the
# triggers whose event is still admitted - for a calling job, the CALLER's triggers, since a
# called workflow sees its caller's event. Any other use of github.event_name is refused.
# `!github.event.pull_request.draft` as a top-level `&&` conjunct of neutral terms skips only a
# draft's run; it is path-neutral while every `pull_request` and `pull_request_target` trigger
# that runs its holder - its own workflow's and each `workflow_call` caller's - lists
# `ready_for_review` in its `types` (no `types` means GitHub's default, which leaves it out),
# because the ready run that follows selects by the same diff. Otherwise it is refused, naming
# the trigger and the type to add. `||`-joined into the filters clause it skips no draft, only
# widens, and so owes nothing.
# `github.event.action != 'closed'` skips only a closed pull request's run, which merges nothing
# more, so it is path-neutral too. The comment above NEUTRAL says why both are.
#
# A directory source is covered when every file under it that the context keeps (the
# `.dockerignore` drops the rest) matches, so a new file outside a partial filter fails here on
# the pull request that adds it. Fails, naming the trigger, the input and an uncovered file, on:
#   1. an input a trigger does not cover,
#   2. a source this check cannot resolve — a variable, a heredoc, a path that matches nothing —
#      since reading zero files from it would pass while checking nothing,
#   3. anything outside an allowlist above — an unlisted action, an unlisted `with:` key, a
#      context that is not a plain repository path, or a gate in any other shape — since
#      reading one wrongly asserts coverage the build does not have; every such refusal names
#      the remedy,
#   4. a run step the net catches, since skipping one leaves an image whose inputs no trigger
#      owes,
#   5. no image build found at all, since that checks nothing,
#   6. the other direction: a pull request or merge group trigger path that starts an image build
#      and nothing else, yet matches a file no build it starts reads, since each push to a pull
#      request, and each merge group, touching only such files then builds an image for nothing.
#      That is (a) a `pull_request` or `pull_request_target` trigger of a workflow whose every job
#      only builds or needs a job that does, with no paths-filter filter selecting the
#      build; and (b) a path that paths-filter filters select, where each of those filters
#      decides only jobs that only build — a building job with nothing beside its build but
#      checkout, buildx and registry steps, or a call of a workflow whose jobs pass that same
#      test — and the job's gates admit a pull request or a merge group event. There the
#      event's paths AND the filters must match only files the builds read, the workflows
#      involved (the building one and the caller), or a file of .github/ci-gates, which a filter
#      is computed from, which decides whether the job runs and reaches no build input. A
#      `merge_group` trigger is held only through (b): GitHub gives that event no `paths`, so
#      one that no filter selects has nothing to narrow, and it is left alone. So are a `push`
#      trigger, a filter that also decides a job doing more, and a workflow with other jobs:
#      what they start reads more than an image.
#      One test for a job wherever its steps are: ci.yaml's jobs each hold theirs in a called
#      workflow of their own, so a job that builds an image and then runs a suite against it is
#      a job doing more whether its steps are in ci.yaml or in the file ci.yaml calls.
#
# Files are discovered by walking the tree, not by asking git, so an unsnapshotted change cannot
# read green locally.
#
# Run from anywhere: .github/scripts/check-image-trigger-paths.sh
# CI runs it in ci.yaml's lint job, and its tests in ci.yaml's test job.
set -euo pipefail

cd "$(dirname "$0")/../.."

# The path model this check reads workflows with: workflow_paths.py, beside this script in the
# repository it checks. PYTHONDONTWRITEBYTECODE keeps the import from leaving a __pycache__ in the
# tree.
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=.github/scripts python3 <<'PY'
import json
import posixpath
import re
import os
import sys
from pathlib import Path

import yaml
from workflow_paths import (
    DockerfileUnreadable,
    Filter,
    PathsFilter,
    UniqueKeyLoader,
    bind_mounts,
    copy_operands,
    dockerfile_instructions,
    dockerignore_filter,
    events,
    glob_regex,
    read_docker_file,
    unread_filter_patterns,
    unread_patterns,
    walk,
)

WORKFLOWS = Path(".github/workflows")
# What ci.yaml's changes job hands its one dorny/paths-filter step: the file it computes its
# filters into when it runs, which this check reads from CI_FILTERS_FILE (generated_filters).
GENERATED_INPUT = "${{ runner.temp }}/ci-filters.yaml"
# The first line of a filters file written because the filters could not be computed.
FAIL_OPEN_HEAD = "# FAIL-OPEN:"
# The directory whose files the changes job's filters are computed from.
GATES_DIR = ".github/ci-gates/"
# A gate file's declaration of the filter it is for: `excluded("<name>", ...)` or `gate("<name>", ...)`.
DECLARES = re.compile(r"""\b(?:excluded|gate)\(\s*["']([\w-]+)["']""")


def declaring_gate_file(name: str):
    """The one file of .github/ci-gates that declares filter `name`, or None where none or more
    than one does."""
    found = [str(path) for path in sorted(Path(GATES_DIR).glob("*.py")) if name in DECLARES.findall(path.read_text())]
    return found[0] if len(found) == 1 else None


PATH_EVENTS = ("push", "pull_request", "pull_request_target", "merge_group")
NEEDS_OUTPUT = re.compile(r"needs\.([\w-]+)\.outputs\.([\w-]+)")
STEP_OUTPUT = re.compile(r"steps\.([\w-]+)\.outputs\.([\w-]+)")
EQUALS_TRUE = re.compile(r"needs\.([\w-]+)\.outputs\.([\w-]+)\s*==\s*'true'")
# The only `if:` terms that do not narrow which CHANGES reach a job anywhere, so, with CALL_MODE
# below, the only ones that can sit beside the filters clause without being refused. GitHub's
# comparisons are case-insensitive (Expressions → Operators), so these are too:
# `needs.X.result == 'Success'` must read exactly like `== 'success'`, or a capital letter walks
# a narrowing gate past the allowlist. `!github.event.pull_request.draft` and
# `github.event.action != 'closed'` narrow by event, not by change. Both are true wherever a
# deployment's pinnable image is built: push, merge_group, workflow_call from a push and
# workflow_dispatch carry no pull_request and no
# closed action. On a pull request, `!= 'closed'` skips only a closed pull request, which merges
# nothing more. The draft term skips a draft's head, which is safe only if the trigger builds
# that head when the draft is marked ready: otherwise a draft marked ready with no new push
# merges with no image built at its head. So gating_filters admits the draft term only while
# every `pull_request` and `pull_request_target` trigger that runs its holder (its own
# workflow's, and each `workflow_call` caller's: unready_triggers) lists `ready_for_review` in
# its `types`. A trigger with no `types` gets GitHub's default, opened, synchronize and
# reopened, so it is refused too. The draft term skips a draft only as a top-level `&&`
# conjunct of its own neutral terms; inside the filters clause it is one more `||` term, which
# only widens, so gate_outputs looks for it only among the neutral conjuncts. Their opposites
# (`github.event.pull_request.draft`, `== true`, `github.event.action == 'closed'`) skip every
# build a deployment pins, so they stay refused.
#
# `github.run_attempt == '1'` is neutral in the same sense: a re-run attempt runs on the commit
# attempt 1 ran on, so a term that admits attempt 1 alone narrows by attempt and never by path,
# and every change still reaches the build on its first attempt. ci.yaml's merge-group runs carry
# it (.github/ci-notes/ci.md#what-the-changes-job-selects-and-the-two-terms-every-job-carries says
# why a re-run of a group must do nothing). Only
# that one comparison is admitted: `github.run_attempt` against any other value, or against
# nothing at all, can skip the first attempt of a change, so it stays refused.
DRAFT = re.compile(r"!\s*github\.event\.pull_request\.draft", re.I)
NEUTRAL = re.compile(
    r"always\(\)|success\(\)|!\s*cancelled\(\)|needs\.[\w-]+\.result(\s*[=!]=\s*'[A-Za-z_]+')?"
    rf"|{DRAFT.pattern}|github\.event\.action\s*!=\s*'closed'|github\.run_attempt\s*==\s*'1'",
    re.I,
)
# The activity types a `pull_request` or `pull_request_target` trigger without `types` runs on.
DEFAULT_PULL_REQUEST_TYPES = ("opened", "synchronize", "reopened")
RESULT_TERM = re.compile(r"needs\.([\w-]+)\.result\s*(==|!=)\s*'([A-Za-z_]+)'", re.I)
# An event term: which trigger events reach a job. GitHub compares the value case-insensitively.
EVENT_TERM = re.compile(r"github\.event_name\s*(==|!=)\s*'([\w-]+)'", re.I)
# A CALL MODE (the GATES paragraph above): `inputs.<name> == ''`, exactly the empty literal, so
# `== ''''` (GitHub's escaped quote, the one-quote string) is not one. Neutral only for the input
# names call_inputs admits for the job's own workflow, the `modes` gate_outputs is handed.
CALL_MODE = re.compile(r"inputs\.([\w-]+)\s*==\s*''", re.I)
INPUTS_TERM = re.compile(r"(?<![\w.])inputs\.", re.I)


def call_inputs(document: dict) -> dict[str, str | None]:
    """The inputs a job-level CALL_MODE term may name, by name lowercased (GitHub reads names
    case-insensitively): None for each the term is admitted on, or, for one only its
    `on.workflow_dispatch.inputs` declaration spoils, what that declaration says. The check
    admits one known-safe shape and does not model GitHub's number coercion beyond it: an
    input the workflow's own `on.workflow_call.inputs` declares `type: string` with no
    `default` or `default: ""`, and that `on.workflow_dispatch.inputs` leaves out or declares
    the same way. Such an input is "" on a call that omits it and on a dispatch that sets no
    value, and null, which GitHub compares equal to '', on a trigger with no inputs. A
    workflow_call input declared any other way is left out, so the refusal names the admitted
    shape; a workflow_dispatch declaration with a non-empty default or another type is refused
    with its own reason, since a dispatch that keeps that value need not have the input ''."""
    found = events(document)
    call, dispatch = found.get("workflow_call"), found.get("workflow_dispatch")
    declared = call.get("inputs") if isinstance(call, dict) else None
    if not isinstance(declared, dict):
        return {}
    dispatched = dispatch.get("inputs") if isinstance(dispatch, dict) else None
    dispatched = dispatched if isinstance(dispatched, dict) else {}
    by_key = {str(name).lower(): (name, spec) for name, spec in dispatched.items()}
    modes: dict[str, str | None] = {}
    for name, spec in declared.items():
        if not (isinstance(spec, dict) and spec.get("type") == "string" and spec.get("default", "") == ""):
            continue
        key = str(name).lower()
        modes[key] = None
        if key not in by_key:
            continue
        dispatch_name, dispatch_spec = by_key[key]
        dispatch_spec = dispatch_spec if isinstance(dispatch_spec, dict) else {}
        if dispatch_spec.get("default", "") != "":
            how = f"with default: {json.dumps(dispatch_spec['default'], default=str)}"
        elif dispatch_spec.get("type") != "string":
            how = f"as type: {dispatch_spec['type']}" if "type" in dispatch_spec else "with no type"
        else:
            continue
        modes[key] = f"on.workflow_dispatch.inputs.{dispatch_name} declares it {how}"
    return modes


def neutral(term: str, modes: dict[str, str | None]) -> bool:
    """True for an `if:` term that cannot narrow which CHANGES reach a job: a NEUTRAL term, or
    a CALL_MODE comparison on an input `modes` admits."""
    term = unwrap(term).strip()
    if NEUTRAL.fullmatch(term):
        return True
    mode = CALL_MODE.fullmatch(term)
    return bool(mode) and mode.group(1).lower() in modes and modes[mode.group(1).lower()] is None


def admits_skipped(term: str) -> bool:
    """True when a `needs.<job>.result` comparison is still satisfied by `skipped`.

    `result == 'success'` is not path-neutral: it re-imposes the named job's own gate on this
    one, which is how a build can be skipped on a change its filters cover. `!= 'failure'` and
    `== 'skipped'` do admit it, and so leave this job free of that gate."""
    match = RESULT_TERM.fullmatch(term.strip())
    if not match:
        return False
    _, operator, raw = match.groups()
    value = raw.lower()
    return value == "skipped" if operator == "==" else value != "skipped"


def required_results(condition: str) -> set[str]:
    """Jobs whose gate this `if:` re-imposes, because it demands a result that `skipped` fails.

    A conjunct is a disjunction: if any of its terms admits `skipped`, or is unconditionally
    true, the conjunct demands nothing of the jobs it names."""
    required: set[str] = set()
    if not condition.strip():
        return required
    for part in [unwrap(p) for p in split_top(unwrap(condition), "&&")]:
        terms = [unwrap(term).strip() for term in split_top(part, "||")]
        if any(admits_skipped(term) or term == "always()" for term in terms):
            continue
        required.update(match.group(1) for term in terms for match in [RESULT_TERM.fullmatch(term)] if match)
    return required


problems: list[str] = []


FILES = walk()


class AnyOf:
    """Covers what any one of its filters covers: a job gated on `a == 'true' || b == 'true'`."""

    def __init__(self, filters: list[PathsFilter]):
        self.filters = filters

    def covers(self, path: str) -> bool:
        return any(f.covers(path) for f in self.filters)


class Unreadable(ValueError):
    """An instruction whose context sources this check cannot name."""


# A run step's build is DETECTED, and every detection is refused unless the step is named in
# NOT_A_BUILD_STEPS below. There is no pattern that can excuse one. Ten rounds of review each
# found a spelling some recogniser missed - a quoted subcommand, `${BUILD_FLAGS}`, a global
# option before `compose`, a pipe inside `$( )`, `--call build`, `podman-remote`, `docker.exe` -
# and a pattern that must be COMPLETE to be safe cannot be made safe by adding more patterns.
# The escape hatch a broad detector needs is therefore DATA: a finite list of steps, each named
# exactly and reviewed, rather than a shape anyone can spell their way into.
#
# The detector runs on ONE COMMAND at a time: a step is stripped of comments, its backslash
# continuations joined, its command substitutions taken as commands of their own, and then
# split on newlines, `;`, `&` and `|`. It is deliberately broad, and reads no flag table: a
# container-CLI word followed later on the command by `build`, `bake` or `b`, the other
# builders, and `compose up|run|create|watch` without `--no-build`, since a service carrying
# `build:` builds implicitly - as both compose files in this repository do. ANCHORED_BUILD
# recognises the shapes that are unmistakably a build; it is part of the detector, not a veto.
# `docker commit`, `docker import` and `buildah commit` are in: they always make an image, from
# a container rather than a Dockerfile.
#
# A build word counts anywhere in its command EXCEPT inside the quoted argument of `echo` or
# `printf`, whose text is not a command.
#
# What the detector cannot see, so what it admits: a build inside a SCRIPT FILE a step calls;
# TEXT PIPED TO A SHELL (`echo "docker build ." | sh`, `printf … | bash`), since an echo's
# quoted argument is blanked as text; a build ASSEMBLED FROM A VARIABLE or reached through
# `eval` where the words never appear literally; a RENAMED BINARY, an alias or a symlink whose name
# says nothing (`ctr build`, `alias d=docker`); a NESTED substitution inside a quoted echo; a
# build behind a
# TASK RUNNER (`make image`, `npm run build:docker`, `just build`, `bazel run //:push`, `nix
# build .#dockerImage`), which is not netted because that would refuse most steps in most
# repositories; a BUILDER THIS DOES NOT NAME (`packer build`, `s2i build`, `nixpacks build`,
# `werf build`, `apko build`); an ENGINE NAMED BY A VARIABLE that is not DOCKER-ish
# (`$CONTAINER_ENGINE build`); and a step whose `shell:` IS NOT ONE THIS READS AS A SHELL
# (`shell: python` runs a program whose text this check does not interpret).
#
# So, exactly: a build is admitted only when the detector misses it (e.g. the list above), or
# when its step is listed in NOT_A_BUILD_STEPS.

# Steps this check flags that build no image. A step is named by its `id:`, which GitHub
# requires to be unique within a job, because a step's NAME is neither required nor unique: two
# steps can share one, and an unnamed step has none at all, so a name-keyed entry could excuse
# a build it was never written for. An inner step of a local composite action is keyed by the
# CALLING step's id and its own, joined with `/`, unique in the calling job even when the
# action is used twice - and an inner step whose CALLER has no id has no key at all, or it
# would answer to an entry a job-level step of the same id once owned.
#
# The list holds the false positives whose OWN TEXT is the whole story: a loose-detector hit
# like `docker run --rm golang go build ./...`, and an anchored shape carrying a flag that says
# it only inspects (`buildx bake --print`, `buildx build --check`, `compose build --dry-run`,
# `--help`, `--call=check`). What cannot be listed is a command whose build is NOT in the step:
# `docker compose ... up` builds what its COMPOSE FILE says, which can grow a `build:` with the
# step untouched, and `earthly +target` builds what the EARTHFILE's SAVE IMAGE says - no flag
# on the step can vouch for either. Those get `--no-build` or docker/build-push-action, and an
# entry for one fails. So does one for a plain build, `docker commit` or `docker import`, which
# always make an image.
#
# Every refusal names a remedy this check then accepts, with TWO exceptions it names instead:
# `earthly`, whose image comes from an Earthfile this check cannot read, and `compose watch`,
# which rebuilds by design and whose `--no-up` does not stop it. A step running either has to
# move to docker/build-push-action or out of this check's reach.
#
# Each entry pins COMMANDS: the full text of each command that hit, as the detector reads it -
# not the matched span, which is the same `docker buildx build` in a `--check` lint and a
# `--load` build. The step is excused only while its commands are exactly those, so a step
# whose own text grows a build is refused rather than riding its entry. An entry matching no
# step, or more than one, fails.
#
# Empty: this repository has no false positive today. Adding an entry is a reviewed edit here.
NOT_A_BUILD_STEPS: list[tuple[str, str, str, tuple[str, ...], str]] = [
    # (workflow file, job id, step id, the step's exact hitting commands, why it builds nothing)
]

# THE ONE DATA HATCH FOR A GATE. Every gate this check reads as a shape answers one question:
# which CHANGES reach the build. A gate that answers another question is refused, because a
# build a trigger does not cover is a commit no pin can name — and that refusal is right for
# every gate but one kind, the kind that reads the published image itself and skips the build
# only where the image a pin names was already built from the inputs the trigger covers. Such
# a gate cannot hide a changed input: the input is what it reads. This check cannot tell that
# kind from any other by its shape, so it is admitted as data, one entry per gate, like
# NOT_A_BUILD_STEPS above.
#
# An entry is (workflow file, job id, the term's exact text, the argument for it). The term is
# matched whole, with runs of whitespace collapsed, against one top-level `&&` conjunct of the
# `if:` of that job or of a step of it — never against a part of a term, and never against
# another job's or another workflow's `if:`, so a second holder of the same term writes its own
# entry and is read by a person. Every other conjunct beside it is read by the rules above, so
# the filter gate of a job that has one stays readable and stays checked.
#
# AN ENTRY'S ARGUMENT MUST PROVE THREE THINGS, in its own words, for a later reader:
# what the term reads, that the thing the trigger exists to guarantee is already true wherever
# the term is false, and which other gate catches the case where it is not. An entry that
# excuses no gate fails this check rather than rotting into an exemption nobody reviews again.
PINNED_IMAGE_GATES: list[tuple[str, str, str, str]] = [
    # (workflow file, job id, the gate term's exact text, the argument for it)
    (
        ".github/workflows/ci-image-build.yaml",
        "build",
        "needs.prepare.outputs.publish == 'true'",
        "the prepare job reads the amd64 config at the digest .github/ci-images.yaml's row "
        "for the called Dockerfile pins and compares the label .github/scripts/ci_images.py's "
        "BUILT_IMAGES registers for it with the sha256 of this build's whole recipe as this "
        "tree holds it — the Dockerfile's path, every file of its build context directory, "
        ".github/workflows/ci-image-build.yaml and the registered platforms, hashed by "
        ".github/scripts/ci_images.py's recipe_sha256 — and the term is false only where the "
        "two are equal, that is, only where the package already serves, under the digest every "
        "consumer pins, an image built from this very recipe. Every path a caller's filter "
        "(`browser_image`, `pgvector_textsearch_image`) selects that can change the image's "
        "bytes is therefore inside what the term reads: each filter names its context directory "
        "(.github/docker/**, .github/pgvector-textsearch/**), and "
        ".github/workflows/ci-image-build.yaml, which holds the build step, its "
        "`labels:`, `outputs:`, `platforms:`, `provenance:` and build-args and the pins of the "
        "action and of the BuildKit image it runs in. Two more of its paths decide whether "
        "this job runs and reach nothing the build receives beyond the paths this check reads "
        "per caller: .github/workflows/ci.yaml, which holds the job's `if:` and hands it the "
        "Dockerfile, the context, the job name and ci-ok-changes, the last two reaching the "
        "ci-ok report, and the filter's own file under .github/ci-gates. What the "
        "trigger exists to guarantee, that a change "
        "to a build input produces the image the row pins, is therefore already true wherever "
        "the build is skipped, and this gate cannot hide a changed input, because the hash of "
        "every input is the thing it reads. The other half of the argument is rule 10 of "
        ".github/scripts/check-ci-images.sh: it refuses a `built:` row if any registered "
        "platform is missing or carries any other sha256 than the tree's recipe. A head "
        "whose recipe moved while its build was skipped is refused rather than merging quietly. "
        "Any failure of the prepare job's registry read leaves the term true and the build runs.",
    ),
]
gate_excusals: list[str] = []
gate_matches: dict[tuple[str, str, str, str], set[str]] = {}

# A file of this tree that decides what a build pushes and that no Dockerfile names: a build
# step's `with:` values are not all literals, and a step that computes one reads files. Such a
# file is an input of that build like a file of its context — a change to it changes the image
# — so this list holds it to both halves of this check: the trigger must cover it, and the
# reverse check below counts it as read rather than calling it a path no build reads. It is
# DATA, by (workflow file, job id, the path, the argument for it), so a file joins the reading
# of a build only where a reviewer wrote down which build computes what from it, and an entry
# naming no build of a tree that holds its workflow fails rather than rotting.
COMPUTED_BUILD_INPUTS: list[tuple[str, str, str, str]] = [
    (
        ".github/workflows/ci-image-build.yaml",
        "build",
        ".github/scripts/ci_images.py",
        "the prepare job runs this file to choose the matrix platforms and compute the "
        "label name and recipe hash every leg writes. The platform list is also part "
        "of the recipe hash, so changing it cannot make the publish gate reuse an old digest.",
    ),
    (
        ".github/workflows/worker-image.yaml",
        "build",
        "scripts/daemon-contract-order.sh",
        "that job's contract_order step runs this file over the built commit's history and "
        "hands what it prints to the build as LEGION_CONTRACT_ORDER, which the Dockerfile's go "
        "stage links into `legion` as api.contractOrder, the order the daemon numbers its "
        "contract entries in. So this file's bytes decide the binary the image ships as surely "
        "as a COPY of it would, while the Docker build itself never reads it: .dockerignore "
        "leaves out the .git it reads.",
    ),
]
computed_matches: dict[tuple[str, str, str, str], bool] = {}


def excused_gate_terms(workflow: Path, job_name: str) -> dict[str, tuple[str, str, str, str]]:
    """The gate terms PINNED_IMAGE_GATES admits for this holder, by their text with runs of
    whitespace collapsed. Empty for a holder no entry names — so a gate is excused only where a
    reviewer wrote down the workflow and the job it is in. The job is always known: a job's
    `if:` is read under its own name and a step's under the job it is a step of."""
    return {
        " ".join(entry[2].split()): entry
        for entry in PINNED_IMAGE_GATES
        if entry[0] == str(workflow) and entry[1] == job_name
    }


# Before the subcommand, an option may take a value. Only a flag whose value can itself read
# as a subcommand has to be named: `docker --context build pull` is a context called build, and
# VALUED is that list - a container CLI's own documented globals, few and stable. Any other
# flag may take a value too, but never one of the subcommand words, so `docker --debug build .`
# and `pack --quiet build` are seen as the builds they are while `buildctl --addr tcp://h build`
# still reads its address. Options are atomic and never cross a line.
# A value is refused only when it IS a subcommand word, not when it merely starts with one:
# `-f build-compose.yml`, `-p run-tests` and `--profile up-stack` are values, and reading them
# as the subcommand made their commands vanish from the detector.
VERB = r"(build|bake|bud|b|commit|import|publish|resolve|apply|up|run|create|watch)(?![\w.:/-])"
VALUED = r"(--config|--context|-c|--host|-H|--log-level|-l|--tlscacert|--tlscert|--tlskey|--builder)"
QUOTED_VALUE = r"""("[^"\n]*"|'[^'\n]*'|\$\{\{[^}\n]*\}\})"""
OPT = (
    r"(?>([ \t]+(%s([ \t]+(%s|\S+)|=(%s|\S+))?"
    r"|-{1,2}[\w-]+(=(%s|\S+))?([ \t]+(%s|(?!%s)[^\s-]\S*))?))*)"
) % (VALUED, QUOTED_VALUE, QUOTED_VALUE, QUOTED_VALUE, QUOTED_VALUE, VERB)
NAME = r"(docker(-buildx)?|podman|nerdctl|depot|finch)"
CLI = (
    r"""["']?(\b""" + NAME + r"\b"
    r"|\$[({]?\w*DOCKER\w*[-:}\w)]*"
    r"|\$\([^)\n]*\b" + NAME + r"\b[^)\n]*\))[\"']?"
)
SUB = r"(?![\w.:/-])"
Q = r"""["']?"""  # a subcommand may be quoted: `docker "build" .`
# A global option may sit between the CLI and `compose` - `docker --context ci compose build`.
# The verb is matched at compose's own subcommand position, so `docker compose exec app go run`
# is not read as `compose run`, which would refuse it with a `--no-build` it cannot use.
COMPOSE_CLI = r"(\b(docker|podman|nerdctl)\b%s[ \t]+compose|\b(docker|podman|nerdctl)-compose)" % OPT
# A service carrying `build:` builds implicitly under `up`, `run`, `create` and `watch`.
# `--no-build` says otherwise, but Compose takes it on `up` and `create` ONLY, so it can excuse
# just those two - and only as a flag of the command, not as a word inside a value such as
# `-e X=--no-build`.
NO_BUILD = r"(?![^\n]*(^|[ \t])--no-build(?![\w-]))"
COMPOSE = (
    COMPOSE_CLI + OPT + r"[ \t]+((up|create)(?![\w-])" + NO_BUILD + r"|(run|watch)(?![\w-]))"
)
ANCHORED_BUILD = re.compile(
    rf"{CLI}{OPT}[ \t]+((image|builder|container)[ \t]+)?{Q}(build|bake|commit|import){Q}{SUB}"
    rf"|({CLI}{OPT}[ \t]+)?buildx{OPT}[ \t]+b[a-z]*{SUB}"
    rf"|{COMPOSE_CLI}{OPT}[ \t]+build{SUB}"
    rf"|{COMPOSE}"
    rf"|\b(buildah|buildctl[\w.-]*|pack|skaffold|img){OPT}[ \t]+(build|bud){SUB}"
    rf"|\bbuildah{OPT}[ \t]+commit{SUB}"
    rf"|\bko{OPT}[ \t]+(build|publish|resolve|apply)\b|\bskaffold{OPT}[ \t]+run\b"
    rf"|\bearthly\b[^\n]*[ \t]\S*\+\w"
    rf"|\bcrane[ \t]+append\b|\bjib:?[a-zA-Z]*[Bb]uild\b|/kaniko/executor"
)
# A command whose own text says it only inspects: `buildx bake --print`, `buildx build
# --check`, `bake --list=targets`, `compose build --dry-run`, `--help`, and `--call` with a
# frontend method that only reports. This makes an otherwise-certain shape LISTABLE - what it
# does is visible in the step - which P1's full-text pin keeps safe, since swapping `--check`
# for `--load` changes the pinned command and re-opens the review. It does not reach a compose
# verb or `earthly`, whose build lives in a file the step only names.
INSPECTING = re.compile(
    r"(^|\s)(--print|--list|--dry-run|--check|--help)(?!=(false|0)(\s|$))(=|\s|$)"
    r"|(^|\s)--call(=|[ \t]+)(check|outline|targets)(\s|$)"
)
EARTHLY = re.compile(r"\bearthly\b[^\n]*[ \t]\S*\+\w")
RUN_STEP_BUILD = re.compile(
    r"\b(docker|podman|nerdctl|depot|finch)\b[^\n]*[\s-](?<!no-)[\"']?(build|bake|b)(?![\w-])"
    r"|\b(docker|podman|nerdctl|depot|finch)\b[^\n]*\s(commit|import)\b"
    r"|\$[({]?\w*DOCKER\w*[-:}\w)]*[\"']?[^\n]*[\s-](?<!no-)(build|bake|b)(?![\w-])"
    rf"|{COMPOSE}"
    r"|\bbuildx\s+b[a-z]*(?![\w-])"
    r"|\bbuildah\b"
    r"|\bbuildctl[\w.-]*\b[^\n]*\bbuild\b"
    r"|\bko\b[^\n]*\s(build|publish|resolve|apply)\b"
    r"|\bpack\b[^\n]*\sbuild\b|\bskaffold\b[^\n]*\s(build|run)\b"
    r"|\bimg\b[^\n]*\sbuild\b"
    r"|\bearthly\b[^\n]*\s\S*\+\w"
    r"|\bcrane\s+append\b|\b[\w./]*jib:?[a-zA-Z]*[Bb]uild\b|/kaniko/executor"
)
COMPOSE_VERB = re.compile(COMPOSE)
# Which compose verb a refusal is about: only `up` and `create` accept `--no-build`, `run`
# has a rewrite that does the same work, and `watch` rebuilds by design and has neither.
COMPOSE_TAKES_NO_BUILD = re.compile(COMPOSE_CLI + OPT + r"[ \t]+(up|create)(?![\w-])")
COMPOSE_RUN = re.compile(COMPOSE_CLI + OPT + r"[ \t]+run(?![\w-])")
excused: list[str] = []
matches: dict[tuple, list[str]] = {}

SUBSTITUTION = re.compile(r"\$\(([^()\n]*)\)|`([^`\n]*)`")
QUOTED = re.compile(r"\"[^\"\n]*\"|'[^'\n]*'")
SAYS = re.compile(r"^\s*(\w+=\S*\s+)*(echo|printf)\b")


def strip_comments(script: str) -> str:
    """Drop `#` comments outside quotes. A comment saying `--no-build` must not excuse the

    build on the line above it, and a commented-out build must not be refused."""
    out, quote = [], ""
    for line in script.splitlines():
        kept = []
        for index, char in enumerate(line):
            if quote:
                if char == quote:
                    quote = ""
            elif char in "\"'":
                quote = char
            elif char == "#" and (index == 0 or line[index - 1].isspace()):
                break
            kept.append(char)
        quote = ""
        out.append("".join(kept))
    return "\n".join(out)


def commands(script: str) -> list[str]:
    """One command per entry, with nothing inside a substitution or a quoted string left to

    change how the command around it reads. A `$(…)` body and a quoted string are scanned as
    commands of their own, then replaced in the text they sat in - otherwise a `|` inside
    `--build-arg V=$(cmd | filter)` splits the build in half and the detector misses it. A
    quoted WORD is that word, so `docker "build" .` still reads as a build, and an `echo` or
    `printf` loses its quoted argument, which is text rather than a command."""
    text = re.sub(r"\\\s*\n", " ", strip_comments(script))
    inner: list[str] = []

    def blank_substitution(match: "re.Match[str]") -> str:
        body = match.group(1) if match.group(1) is not None else match.group(2)
        inner.append(body)
        named = re.search(NAME, body)
        return "$(%s)" % (named.group(0) if named else "arg")

    text = SUBSTITUTION.sub(blank_substitution, text)
    source = text

    def blank_quote(match: "re.Match[str]") -> str:
        body = match.group(0)[1:-1]
        if body and not re.search(r"\s", body):
            return body
        start = max((source.rfind(c, 0, match.start()) for c in "\n;&|("), default=-1) + 1
        if not SAYS.search(source[start : match.start()]):
            inner.append(body)
        return " arg "

    text = QUOTED.sub(blank_quote, text)
    found = re.split(r"[\n;&|]+", text)
    for body in inner:
        found.extend(re.split(r"[\n;&|]+", body))
    return found


def classify_run_step(step: dict) -> list[tuple[str, bool]]:
    """Every command in this step that reads as building an image: the command's FULL text,

    normalised as the detector reads it, and whether the anchored recogniser saw a certain
    build in it. The full text, not the matched span, is what an entry pins: the span from the
    CLI word to the build word is identical in `docker buildx build --check .` and `docker
    buildx build --load -t x .`, so pinning it would let a lint's entry excuse a real build.
    Nothing is de-duplicated either, or a second identical build line would vanish."""
    script = step.get("run")
    if not isinstance(script, str):
        return []
    found = []
    for command in commands(script):
        hit = RUN_STEP_BUILD.search(command) or ANCHORED_BUILD.search(command)
        if not hit:
            continue
        certain = bool(ANCHORED_BUILD.search(command))
        if certain and INSPECTING.search(command) and not (COMPOSE_VERB.search(command) or EARTHLY.search(command)):
            certain = False
        found.append((" ".join(command.split()), certain))
    return found

NON_BUILDING_ACTIONS = {
    "actions/attest-build-provenance",
    "actions/cache",
    "actions/cache/restore",
    "actions/cache/save",
    "actions/checkout",
    "actions/configure-pages",
    "actions/deploy-pages",
    "actions/download-artifact",
    "actions/setup-go",
    "actions/setup-node",
    "actions/upload-artifact",
    "actions/upload-pages-artifact",
    "aws-actions/configure-aws-credentials",
    "docker/login-action",
    "docker/metadata-action",
    "docker/setup-buildx-action",
    "docker/setup-qemu-action",
    "dorny/paths-filter",
    "github/codeql-action/analyze",
    "github/codeql-action/autobuild",
    "github/codeql-action/init",
    "github/codeql-action/upload-sarif",
    "oven-sh/setup-bun",
}
# `docker/build-push-action` inputs this check has read and found to add no build input, so a
# build using only these is fully described by its `context` and `file`. `build-contexts` is
# deliberately absent: a named context is another tree the build reads, and the trigger would
# owe it, and so is `secret-files`, which names a path. `secrets` IS on the list below: it
# takes `id=value` pairs, which are values, not paths.
BUILD_ACTION_INPUTS = {
    "annotations",  # metadata on the result
    "build-args",  # values, not paths
    "builder",  # which builder runs it
    "cache-from",  # where layers are reused from
    "cache-to",  # where layers are written
    "call",  # which frontend method runs (build, check, outline, targets); names no path
    "context",  # READ: the tree the build receives
    "file",  # READ: the Dockerfile
    "github-token",  # auth
    "labels",  # metadata on the result
    "load",  # where the result goes
    "no-cache",  # cache behaviour
    "no-cache-filters",  # cache behaviour
    "outputs",  # where the result goes; an exporter writes the result and names no input
    "secrets",  # `id=value` pairs; values, not paths (`secret-files` IS a path, so it is not here)
    "platforms",  # target architectures
    "provenance",  # attestation toggle
    "pull",  # base-image freshness
    "push",  # where the result goes
    "sbom",  # attestation toggle
    "tags",  # names on the result
    "target",  # which stage to stop at; narrows what is read, never widens
}
# The `outputs` exporters that write the result somewhere other than a registry: BuildKit's
# exporters are image, registry, local, tar, oci, docker and cacheonly, and the first two are
# the ones that publish.
LOCAL_EXPORTERS = {"cacheonly", "docker", "local", "oci", "tar"}


def step_publishes(options: dict) -> bool:
    """True unless a `docker/build-push-action` step provably publishes nothing, read from the
    two of its inputs that say where the result goes: `push`, false or unset, and `outputs`,
    whose every exporter must write somewhere other than a registry. Anything this check cannot
    read — an expression in `push`, an exporter it does not name — counts as publishing, the
    safe side: a narrowed gate (output_filter) is admitted only on a job whose builds publish
    nothing, so reading one wrongly would hide a published image behind a gate narrower than
    its filter."""
    if str(options.get("push", "false")).strip().lower() != "false":
        return True
    for exporter in str(options.get("outputs", "")).splitlines():
        fields = {}
        for field in exporter.split(","):
            name, _, value = field.strip().partition("=")
            if name:
                fields[name] = value.strip()
        if not fields:
            continue
        if fields.get("type", "") not in LOCAL_EXPORTERS:
            return True
        if fields.get("push", "false").lower() != "false":
            return True
    return False

# A context this check can resolve to a repository path: no expression, no URL, no named
# context.
PLAIN_CONTEXT = re.compile(r"[\w.][\w./-]*\Z")

def context_files(context: str, source: str, ignored) -> list[str]:
    """Repository paths of the files a context source brings in, after the .dockerignore."""
    if "$" in source:
        raise Unreadable(f"{source} names a variable, which this check cannot resolve; write the path literally")
    relative = posixpath.normpath(source.lstrip("/"))
    root = "" if context == "." else context.rstrip("/") + "/"

    def keep(path: str) -> bool:
        return path.startswith(root) and not ignored(path[len(root) :])

    if relative == ".":
        found = [path for path in FILES if keep(path)]
    else:
        regex = glob_regex(root + relative)
        found = [
            path
            for path in FILES
            if keep(path)
            and (regex.fullmatch(path) or any(regex.fullmatch(p) for p in parents(path)))
        ]
    if not found:
        raise Unreadable(f"{source} matches no file in the context; correct the path, or remove the instruction")
    return found


def parents(path: str) -> list[str]:
    parts = path.split("/")[:-1]
    return ["/".join(parts[: n + 1]) for n in range(len(parts))]


def load(path: Path):
    try:
        return yaml.load(path.read_text(), Loader=UniqueKeyLoader)
    except yaml.YAMLError as error:
        problems.append(f"::error file={path}::{path} is not valid YAML: {' '.join(str(error).split())}; fix the "
        f"syntax so this check can read the workflow")
        return None


def event_filters(workflow: Path, document: dict) -> list[tuple[str, str, Filter]]:
    """(event, label, filter) for each path-triggering event of the workflow."""
    found = []
    for name, spec in events(document).items():
        if name not in PATH_EVENTS:
            continue
        spec = spec if isinstance(spec, dict) else {}
        key = next((k for k in ("paths", "paths-ignore") if k in spec), None)
        if key is None:
            found.append((name, f"on.{name}", Filter(None)))
            continue
        # glob_regex reads patterns as picomatch does, so it refuses GitHub's `?`, `+`, `\` and
        # braces rather than guess (workflow_paths.unread_patterns).
        unread = unread_patterns(spec[key])
        if unread:
            problems.append(
                f"::error file={workflow}::{workflow} on.{name}.{key} has {', '.join(unread)}: "
                f"this check does not read GitHub's ?, + or \\ or braces in a path filter; write "
                f"the filter with `*`, `**` and literal characters"
            )
            continue
        found.append((name, f"on.{name}.{key}", Filter(spec[key], ignore=key == "paths-ignore")))
    return found


def split_top(expression: str, operator: str) -> list[str]:
    """`expression` split at each `operator` outside parentheses and quoted strings."""
    parts, depth, quoted, start, index = [], 0, False, 0, 0
    while index < len(expression):
        char = expression[index]
        if char == "'":
            quoted = not quoted
        elif not quoted and char == "(":
            depth += 1
        elif not quoted and char == ")":
            depth -= 1
        elif not quoted and depth == 0 and expression.startswith(operator, index):
            parts.append(expression[start:index].strip())
            index += len(operator)
            start = index
            continue
        index += 1
    parts.append(expression[start:].strip())
    return parts


def unwrap(expression: str) -> str:
    """`expression` without the `${{ }}` and the parentheses that enclose all of it."""
    expression = expression.strip()
    if expression.startswith("${{") and expression.endswith("}}"):
        expression = expression[3:-2].strip()
    while expression.startswith("(") and expression.endswith(")"):
        inner = expression[1:-1]
        # The first parenthesis encloses everything only if the inner text never closes more
        # than it opens.
        depth, quoted = 0, False
        for char in inner:
            if char == "'":
                quoted = not quoted
            elif not quoted:
                depth += {"(": 1, ")": -1}.get(char, 0)
                if depth < 0:
                    return expression
        expression = inner.strip()
    return expression


def gate_outputs(
    condition: str,
    modes: dict[str, str | None],
    excused_terms: dict[str, tuple[str, str, str, str]],
) -> tuple[list[tuple[str, str]], set[str], bool, list[tuple[str, str, str, str]]]:
    """(job, output) for each paths-filter output an `if:` is gated on, the trigger events it
    admits, and whether it skips a draft.

    An allowlist, because unknown must mean refused and never ungated: a condition this check
    does not model can narrow the gate on anything at all — `if: false`, `vars.X == 'true'`,
    `github.ref == 'refs/heads/main'` — and reading it as ungated asserts coverage the job does
    not have. Each top-level `&&` conjunct is therefore THE filters clause
    (`needs.<job>.outputs.<name> == 'true'` tests joined by `||`, at most one such conjunct;
    other `||` terms there only widen, so they are allowed); or made entirely of terms that do
    not narrow by path — `always()`, `success()`, `!cancelled()`, `needs.<job>.result`, the
    two event terms `!github.event.pull_request.draft` and `github.event.action != 'closed'`,
    `github.run_attempt == '1'`, and a CALL_MODE comparison on an input `modes` admits; or an
    event term — `github.event_name == '<event>'` tests joined by `||`, which admits only those
    events, or one `github.event_name != '<event>'`, which excludes that event, and which,
    ||-joined with such neutral terms, excludes none of them; or it is refused, quoting
    the term. The `if:` skips a draft when one of those neutral conjuncts holds the draft term;
    in the filters clause the draft term only widens. gating_filters admits that skip only
    under triggers that list `ready_for_review`; the comment above NEUTRAL says why. `modes`
    is empty unless the `if:` is a job's, in a workflow whose `workflow_call` declares inputs
    call_inputs returns. `excused_terms` are the PINNED_IMAGE_GATES terms this holder may
    carry: a conjunct whose whole text is one of them is passed over rather than read, and the
    entries passed over are returned, so the caller can say where each was used and refuse one
    that was used nowhere."""
    admitted = set(PATH_EVENTS)
    skips_draft = False
    taken: list[tuple[str, str, str, str]] = []
    if not condition.strip():
        return [], admitted, skips_draft, taken
    conjuncts = [unwrap(part) for part in split_top(unwrap(condition), "&&")]
    # An excused conjunct is out of the reading altogether, the filters clause included: it is
    # neither a filter this job is gated on nor a term to refuse.
    kept = []
    for part in conjuncts:
        entry = excused_terms.get(" ".join(part.split()))
        if entry is None:
            kept.append(part)
        else:
            taken.append(entry)
    clauses = [part for part in kept if NEEDS_OUTPUT.search(part)]
    for part in kept:
        if part in clauses:
            continue
        terms = [unwrap(term).strip() for term in split_top(part, "||")]
        if all(neutral(term, modes) for term in terms):
            skips_draft = skips_draft or any(DRAFT.fullmatch(term) for term in terms)
            continue
        named = [EVENT_TERM.fullmatch(term) for term in terms]
        if all(match and match.group(1) == "==" for match in named):
            admitted &= {match.group(2).lower() for match in named}
            continue
        # One `github.event_name != '<event>'`, alone or ||-joined with neutral terms. Alone it
        # excludes that event. Beside a neutral term, as in
        # `.github/workflows/ci.yaml#github.event_name != 'merge_group' || github.run_attempt == '1'`,
        # the named event still reaches the job
        # whenever the neutral term holds, so no event is excluded and, since no term of the
        # disjunct narrows by path, nothing is. A term that is neither leaves the disjunct
        # refused, as `github.event_name == 'pull_request' || vars.RUN_IT == 'true'` is.
        rest = [term for term in terms if not neutral(term, modes)]
        excluded = EVENT_TERM.fullmatch(rest[0]) if len(rest) == 1 else None
        if excluded and excluded.group(1) == "!=":
            if len(rest) == len(terms):
                admitted.discard(excluded.group(2).lower())
            continue
        spoiled = [modes[name.lower()] for name in CALL_MODE.findall(part) if modes.get(name.lower())]
        if spoiled:
            hint = (
                f"; {spoiled[0]}, which this check does not read as '' on a dispatch that sets "
                f"no value, so the build may skip there; declare the workflow_dispatch input "
                f'`type: string` with no default or `default: ""`, or leave it out of '
                f"workflow_dispatch"
            )
        elif INPUTS_TERM.search(part):
            hint = (
                "; an `inputs.<name> == ''` comparison is admitted only in a job's if:, on a "
                "`type: string` input the workflow's `on.workflow_call.inputs` declares with no "
                'default or `default: ""` and its `on.workflow_dispatch.inputs` leaves out or '
                "declares the same way"
            )
        else:
            hint = ""
        raise Unreadable(
            f"is narrowed by `{' '.join(part.split())}`, which this check cannot evaluate "
            f"against a path filter; express which CHANGES reach the job as a "
            f"dorny/paths-filter output tested `== 'true'`, and leave anything else "
            f"(`always()`, `success()`, `!cancelled()`, a `needs.<job>.result` comparison that "
            f"still admits `skipped`, `github.event_name == '<event>'` tests joined by ||, one "
            f"`github.event_name != '<event>'`, `!github.event.pull_request.draft`, "
            f"`github.event.action != 'closed'`, `github.run_attempt == '1'`) beside it{hint}"
        )
    if not clauses:
        return [], admitted, skips_draft, taken
    if len(clauses) > 1:
        raise Unreadable(
            "tests needs.*.outputs in more than one &&-joined clause, so no single filter's "
            "match is enough for the job to run; join the filters this job needs with || in "
            "one clause"
        )
    outputs = []
    for term in split_top(clauses[0], "||"):
        term = unwrap(term)
        tested = EQUALS_TRUE.fullmatch(term)
        if tested:
            outputs.append(tested.groups())
        elif NEEDS_OUTPUT.search(term):
            raise Unreadable(
                f"tests an output as `{' '.join(term.split())}`, not as "
                f"`needs.<job>.outputs.<name> == 'true'` joined by ||; write it that way"
            )
    return outputs, admitted, skips_draft, taken


def gating_filters(
    workflow: Path,
    describe: str,
    holder: dict,
    modes: dict[str, str | None] | None,
    job_name: str,
) -> tuple[list[tuple[str, PathsFilter, str]], set[str]]:
    """The dorny/paths-filter filters an `if:` is gated on, each with the refusal its narrowing
    term earns ("" when the output hands the filter's value unnarrowed), and the trigger events
    the `if:` admits. The holder is a job that builds an image, a job that calls a workflow which
    does, a job either of those needs, or the build step itself, in `workflow`; `modes` are the
    CALL_MODE inputs its `if:` may test, none for a step. Whether a narrowed output is a fault
    depends on whether the build the gate decides is published, which only the build loop knows,
    so the refusal is written here and reported there (narrowed_refusals). A gate this check
    cannot evaluate is reported, never ignored, since ignoring it would treat a gated build as
    one that runs on every change. So is a draft term under a trigger that does not build the
    head once the draft is marked ready (the comment above NEUTRAL). `job_name` is the job the
    `if:` decides — the holder itself for a job, the job it is a step of for a step — and is
    what a PINNED_IMAGE_GATES entry is keyed to beside the workflow and the term. It and `modes`
    carry no default, because every caller has both to hand and a gate read without the job it
    is in could excuse no term at all."""
    document = documents[workflow]
    condition = str(holder.get("if", ""))
    try:
        outputs, admitted, skips_draft, taken = gate_outputs(
            condition, modes or {}, excused_gate_terms(workflow, job_name)
        )
    except Unreadable as error:
        problems.append(f"::error::{describe} builds or calls an image, and its if: {error}")
        return [], set(PATH_EVENTS)
    for entry in taken:
        gate_matches.setdefault(entry, set()).add(describe)
        gate_excusals.append(f"{workflow}: {describe} if: `{entry[2]}`")
    if skips_draft:
        for trigger, event in unready_triggers(workflow):
            problems.append(
                f"::error file={trigger}::{workflow}: {describe} builds or calls an image and "
                f"its if: skips a draft with `!github.event.pull_request.draft`, but {trigger} "
                f"on.{event}, which runs it, does not list ready_for_review in its types (no "
                f"types means GitHub's default: {', '.join(DEFAULT_PULL_REQUEST_TYPES)}), so a "
                f"draft marked ready with no new push builds no image at its head; add "
                f"ready_for_review to the {event} types of {trigger}, or drop the draft term"
            )
    jobs = document.get("jobs") or {}
    found = []
    for needed, output in outputs:
        upstream = jobs.get(needed) or {}
        reference = output_filter(document, needed, output)
        step = None
        if reference:
            step = next(
                (s for s in paths_filter_steps(upstream) if s.get("id") == reference[0]),
                None,
            )
        if step is None:
            problems.append(
                f"::error::{describe} builds or calls an image and is gated on "
                f"needs.{needed}.outputs.{output}, which is not a dorny/paths-filter filter "
                f"this check can read; make that output a paths-filter filter, or drop the gate"
            )
            continue
        narrowing = reference[2]
        refusal = "" if not narrowing else (
            f"::error::{describe} builds or calls an image its job publishes, and is gated "
            f"on needs.{needed}.outputs.{output}, which hands it "
            f"steps.{reference[0]}.outputs.{reference[1]} only while "
            f"`{' '.join(narrowing.split())}` holds, so a change that filter selects "
            f"publishes no image and no pin can name that commit; drop the narrowing term "
            f"from that output, which leaves the filter deciding the job, or keep the "
            f"narrowed output for a job whose every docker/build-push-action step publishes "
            f"nothing (no push:, and outputs: exporters that write no registry)"
        )
        name = reference[1]
        options = step.get("with") or {}
        # dorny/paths-filter v4.0.3 (its `PredicateQuantifier` and the `SOME_WITH_EXCLUDES` case of
        # its predicate, https://github.com/dorny/paths-filter/blob/ceb8a2b8f2d89434be7ff52d3de7ec3738c5cc9d/src/filter.ts): under the default, `some`, a
        # file matches a filter when any of its patterns matches it, and picomatch reads a `!`
        # pattern as the files outside it; under `some-with-excludes`, when a pattern without `!`
        # matches it and no `!` pattern does. `every` (each pattern matches) is not read.
        quantifier = str(options.get("predicate-quantifier", "some"))
        if quantifier not in PathsFilter.QUANTIFIERS:
            problems.append(
                f"::error::jobs.{needed} runs dorny/paths-filter with predicate-quantifier: "
                f"{quantifier}, which this check cannot evaluate; use the default, some, or "
                f"some-with-excludes to exclude with `!` patterns"
            )
            continue
        filters = step_filters(step)
        if filters is None:
            continue  # step_filters has refused the file the step names
        patterns = filters.get(name)
        if not isinstance(patterns, list) or not all(isinstance(p, str) for p in patterns):
            problems.append(
                f"::error::jobs.{needed} filter {name} is not a list of globs, which this "
                f"check cannot read; write it as a list of path globs"
            )
            continue
        negated = [p for p in patterns if p.startswith("!")]
        if quantifier == "some" and negated:
            problems.append(
                f"::error::jobs.{needed} filter {name} has {negated[0]}, a `!` pattern under "
                f"predicate-quantifier: some, where it matches every file outside "
                f"{negated[0][1:]}; give the step predicate-quantifier: some-with-excludes, where "
                f"it excludes those files and a filter with no `!` pattern reads as under some"
            )
            continue
        # picomatch expands {a,b} and {a..c}; glob_regex would read the brace literally.
        unread = unread_filter_patterns(patterns)
        if unread:
            problems.append(
                f"::error::jobs.{needed} filter {name} has {unread[0]}, a brace picomatch expands "
                f"and this check does not read; write one pattern per alternative with `*`, `**`, "
                f"`[...]` and literal characters"
            )
            continue
        found.append((filter_label(needed, name), PathsFilter(patterns, quantifier), refusal))
    return found, admitted


def filter_label(needed: str, name: str) -> str:
    return f"jobs.{needed} filter {name}"


def output_filter(document: dict, needed: str, output: str) -> tuple[str, str, str] | None:
    """(step id, filter name, narrowing term) for the paths-filter output
    `needs.<needed>.outputs.<output>` hands the job, or None when the whole expression is in
    neither shape this check reads.

    The expression is read WHOLE, never searched: a `steps.<id>.outputs.<name>` of one of the
    job's paths-filter steps inside a term this check has not read can reach the job narrower than
    its filter. GitHub's `&&` binds tighter than `||`, so an expression is a `||` of disjuncts,
    each a `&&` of conjuncts, and exactly one disjunct may hold a paths-filter reference. Two
    shapes are read:

      * PLAIN, the reference being the whole disjunct: `${{ steps.filter.outputs.x }}`, and
        `${{ <term> && 'true' || steps.filter.outputs.x }}`, the shape ci.yaml's
        every-job term writes. An earlier disjunct may only widen, which `widening`
        holds it to: `||` yields the first truthy operand, so one whose own last conjunct is
        the literal `'true'` either falls through to the reference or hands the job 'true',
        and the filter's match reaches the job's `if:` unnarrowed either way, whatever the
        <term> reads (ci.yaml's reads another step's output, `steps.scope.outputs.every_job`).
        The term is "".
      * NARROWED, the reference being the LAST conjunct of its disjunct:
        `${{ <term> && steps.filter.outputs.x || 'false' }}`, the shape of a held-back
        output of `.github/workflows/ci.yaml#changes`, whose
        <term> is every conjunct beside it. The job then runs on fewer changes than its filter
        selects, which the build loop admits only for a build that publishes nothing
        (narrowed_refusals). A
        disjunct after the reference may only be the literal `'false'`, the fallback that
        shape writes.

    Anything else is refused by returning None, which gating_filters reports as an output it
    cannot read: the reference in two disjuncts, a conjunct beside it that is not last, a
    widening disjunct this check cannot prove yields 'true', any other fallback."""
    upstream = (document.get("jobs") or {}).get(needed) or {}
    expression = str((upstream.get("outputs") or {}).get(output, "")).strip()
    if not (expression.startswith("${{") and expression.endswith("}}")):
        return None
    filter_ids = {str(s.get("id")) for s in paths_filter_steps(upstream)}

    def filter_reference(part: str) -> bool:
        return any(m.group(1) in filter_ids for m in STEP_OUTPUT.finditer(part))

    disjuncts = [unwrap(part) for part in split_top(unwrap(expression), "||")]
    holders = [index for index, part in enumerate(disjuncts) if filter_reference(part)]
    if len(holders) != 1:
        return None
    index = holders[0]
    if not all(widening(part) for part in disjuncts[:index]):
        return None
    if any(part != "'false'" for part in disjuncts[index + 1 :]):
        return None
    conjuncts = split_top(disjuncts[index], "&&")
    reference = STEP_OUTPUT.fullmatch(unwrap(conjuncts[-1]))
    if not reference or reference.group(1) not in filter_ids or any(filter_reference(part) for part in conjuncts[:-1]):
        return None
    return reference.group(1), reference.group(2), " && ".join(conjuncts[:-1])


def widening(disjunct: str) -> bool:
    """True when a `||` disjunct before the reference can only widen the output: its value,
    when truthy, is the string 'true', which the job's `if:` tests for. `<term> && 'true'`
    (ci.yaml's every-job term) and a bare `'true'` are the two."""
    return unwrap(split_top(disjunct, "&&")[-1]) == "'true'"


def paths_filter_steps(job: dict) -> list[dict]:
    return [
        s for s in job.get("steps") or []
        if isinstance(s, dict) and "dorny/paths-filter" in str(s.get("uses", ""))
    ]


# Each filters file a paths-filter step names, by that path: read once however many gates it
# decides, as its filters by name, or as None once it could not be read, its refusal recorded.
FILTER_FILES: dict[str, dict | None] = {}


def step_filters(step: dict) -> dict | None:
    """A paths-filter step's filters, by name, read as dorny/paths-filter v4.0.3 reads its
    `filters` input (src/main.ts, isPathInput): the path of a file when the text holds no newline
    and no colon, and inline YAML otherwise. ci.yaml's changes job hands it the file it computes
    that way. Empty when inline filters are not a mapping. None when inline filters are not valid
    YAML, a repeated key included, or when the file a step names is absent, refuses the open, is
    not valid YAML or holds no mapping, each refused here naming the file and which, so the gate it
    decides is refused rather than read as one with no filter."""
    given = str((step.get("with") or {}).get("filters", "")).strip()
    if not given or "\n" in given or ":" in given:
        try:
            filters = yaml.load(given, Loader=UniqueKeyLoader) or {}
        except yaml.YAMLError as error:
            problems.append(f"::error::a dorny/paths-filter step's inline filters are not "
                            f"valid YAML: {' '.join(str(error).split())}, so no gate that step decides can be read")
            return None
        return filters if isinstance(filters, dict) else {}
    if given not in FILTER_FILES:
        path = generated_filters() if given == GENERATED_INPUT else given
        FILTER_FILES[given] = filters_file(path) if path else None
    return FILTER_FILES[given]


GENERATED_SCRATCH = []  # the scratch directory a computed file is in, removed when the run ends


def generated_filters() -> str | None:
    """The file of the filters ci.yaml's changes job computed: the one CI_FILTERS_FILE names (the
    lint job hands this check the file its own run's changes job wrote), else one computed here
    with `.github/scripts/check-ci-filters.sh generate`. None, with the refusal recorded, when
    neither is there."""
    if os.environ.get("CI_FILTERS_FILE"):
        return os.environ["CI_FILTERS_FILE"]
    import subprocess
    import tempfile
    GENERATED_SCRATCH.append(tempfile.TemporaryDirectory(prefix="check-image-trigger-paths."))
    out = Path(GENERATED_SCRATCH[-1].name) / "ci-filters.yaml"
    result = subprocess.run([".github/scripts/check-ci-filters.sh", "generate", str(out)], capture_output=True,
                            text=True)
    if result.returncode != 0:
        problems.append(f"::error file=.github/scripts/check-image-trigger-paths.sh::no CI_FILTERS_FILE is given, "
                        f"and `.github/scripts/check-ci-filters.sh generate` could not compute the changes job's "
                        f"filters (exit {result.returncode}), so no gate that reads them can be read")
        return None
    return str(out)


def filters_file(path: str) -> dict | None:
    """The filters of the file a paths-filter step names, or None with the refusal recorded."""
    reads = "a dorny/paths-filter step reads its filters from it"
    try:
        text = Path(path).read_text()
    except FileNotFoundError:
        problems.append(f"::error file={path}::{path} is absent, and {reads}, so no gate that step decides "
                        f"can be read; restore the file or point the step's filters input at the one that holds them")
        return None
    except (OSError, UnicodeError) as error:
        why = error.strerror if isinstance(error, OSError) and error.strerror else str(error)
        problems.append(f"::error file={path}::{path} is there and refuses the open ({type(error).__name__}: "
                        f"{why}), and {reads}, so no gate that step decides can be read")
        return None
    if text.startswith(FAIL_OPEN_HEAD):
        problems.append(f"::error file={path}::{path} is the file .github/scripts/ci-filters-generate.sh writes when "
                        f"the filters could not be computed, every filter `'**'`, and {reads}, so no gate that step "
                        f"decides can be held to an image build: {text.splitlines()[0]}")
        return None
    try:
        filters = yaml.load(text, Loader=UniqueKeyLoader)
    except yaml.YAMLError as error:
        problems.append(f"::error file={path}::{path} is not valid YAML: {' '.join(str(error).split())}, and "
                        f"{reads}, so no gate that step decides can be read")
        return None
    if not isinstance(filters, dict):
        problems.append(f"::error file={path}::{path} holds no mapping of filter name to patterns, and {reads}, "
                        f"so no gate that step decides can be read")
        return None
    return filters


documents = {
    path: load(path)
    for path in sorted(WORKFLOWS.glob("*.y*ml"))
    if path.suffix in {".yml", ".yaml"}
}
documents = {path: doc for path, doc in documents.items() if isinstance(doc, dict)}

# The one job-level call that names this repository's own workflow by the repository rather
# than by its local path, as the header says, and the local call it is read as.
MAIN_CALL_FILE = WORKFLOWS / "ci-results-push.yaml"
MAIN_CALL = "cybermonklabs/legion/.github/workflows/ci-results.yaml@main"
MAIN_CALLED = f"./{WORKFLOWS / 'ci-results.yaml'}"


def called_workflow(caller: Path, job: dict) -> str:
    """The workflow a job of `caller` calls, as its `uses:` names it: MAIN_CALLED for the one
    call of MAIN_CALL from MAIN_CALL_FILE, compared exactly, and the `uses:` text otherwise."""
    called = str(job.get("uses", ""))
    return MAIN_CALLED if caller == MAIN_CALL_FILE and called == MAIN_CALL else called


def calling_jobs(workflow: Path):
    """(caller, its document, job id) for each job that calls `workflow` through
    `workflow_call`; none when `workflow` has no such trigger."""
    if "workflow_call" not in events(documents[workflow]):
        return
    for caller, caller_document in documents.items():
        for job_name, job in (caller_document.get("jobs") or {}).items():
            if isinstance(job, dict) and called_workflow(caller, job) == f"./{workflow}":
                yield caller, caller_document, job_name


def unready_triggers(workflow: Path) -> list[tuple[Path, str]]:
    """(workflow, event) for each `pull_request` or `pull_request_target` trigger that runs a
    holder in `workflow`, its own or a `workflow_call` caller's, whose `types` leave out
    `ready_for_review`. No `types` means GitHub's default, which leaves it out too."""
    found = []
    for path in dict.fromkeys([workflow] + [caller for caller, _, _ in calling_jobs(workflow)]):
        for event, spec in events(documents[path]).items():
            if event not in ("pull_request", "pull_request_target"):
                continue
            types = spec.get("types") if isinstance(spec, dict) else None
            types = [types] if isinstance(types, str) else types or DEFAULT_PULL_REQUEST_TYPES
            if "ready_for_review" not in [str(kind) for kind in types]:
                found.append((path, event))
    return found


def deciding_jobs(document: dict, job_name: str) -> list[str]:
    """`job_name` and every job whose `if:` decides whether it runs: each job it transitively
    `needs:`, since GitHub skips a job whose needed job was skipped.

    A job whose own `if:` says `always()` or `!cancelled()` runs past a skipped need, so the
    walk does not descend into its `needs:` — except into a job whose result that same `if:`
    demands. `always() && needs.X.result == 'success'` is exempt from the skip rule and then
    re-imposes X's gate by hand, so X still decides whether this job runs."""
    order, seen, queue = [], set(), [job_name]
    while queue:
        name = queue.pop()
        if name in seen:
            continue
        seen.add(name)
        order.append(name)
        job = (document.get("jobs") or {}).get(name) or {}
        condition = str(job.get("if", ""))
        queue += sorted(required_results(condition))
        if "always()" in condition or "cancelled()" in condition:
            continue
        needs = job.get("needs") or []
        queue += [needs] if isinstance(needs, str) else list(needs)
    return order


def inherited_gates(
    workflow: Path, job_name: str
) -> list[tuple[str, list[tuple[str, PathsFilter, str]], set[str]]]:
    """(label, filters, admitted events) for every gate that decides whether `job_name` runs:
    the `if:` of each of its deciding_jobs, in `workflow`. Each filter carries the refusal a
    narrowed output earns, which narrowed_refusals reads for a published build."""
    document = documents[workflow]
    modes = call_inputs(document)
    gates = []
    for name in deciding_jobs(document, job_name):
        job = (document.get("jobs") or {}).get(name) or {}
        found, admitted = gating_filters(workflow, f"jobs.{name}", job, modes, name)
        gates.append((f"jobs.{name}.if", found, admitted))
    return gates


def narrowed_refusals(gates: list) -> list[str]:
    """The refusal of every narrowed output among `gates`. A narrowed output hands its job the
    filter's value only while another term holds, so the job runs on fewer changes than the
    filter selects: that is a fault only where the build those gates decide is published, and
    the caller is what knows it."""
    return [refusal for _, found, _ in gates for _, _, refusal in found if refusal]


def apply_gates(triggers: list, gates: list, workflow: Path) -> list:
    """Drop each trigger whose event a gate does not admit, and AND each gate's filters into the
    rest. Filters inside one `if:` are ||-joined and widen, but separate gates must all hold.
    Each trigger's selectors gain the gates' filters, as (workflow, filter label)."""
    for gate_label, found, admitted in gates:
        for label, event, *_ in triggers:
            if event not in admitted:
                print(f"{label}: not checked, since {gate_label} admits no {event} run")
        triggers = [trigger for trigger in triggers if trigger[1] in admitted]
        if not found:
            continue
        names = " or ".join(label for label, _, _ in found)
        either = AnyOf([f for _, f, _ in found])
        triggers = [
            (
                f"{label} + {gate_label} ({names})",
                event,
                filters + [either],
                origin,
                selectors + tuple((workflow, name) for name, _, _ in found),
            )
            for label, event, filters, origin, selectors in triggers
        ]
    return triggers


def triggers_for(workflow: Path, selected_call=None) -> tuple[list[tuple[str, str, list, Path, tuple]], list[str]]:
    """(label, event, filters that must all cover an input, the workflow whose trigger it is,
    the paths-filter filters that select it) for every trigger that runs `workflow`, and the
    refusals the callers' gates earn for a published build. A called workflow's
    `github.event_name` is its caller's event, so a caller's trigger carries the caller's
    event."""
    document = documents[workflow]
    found = [
        (f"{workflow} {label}", event, [f], workflow, ())
        for event, label, f in event_filters(workflow, document)
    ] if selected_call is None else []
    refusals = []
    for caller, caller_document, job_name in calling_jobs(workflow):
        if selected_call is not None and selected_call != (caller, job_name):
            continue
        # The calling job is gated by its own `if:` and by every job it transitively needs,
        # exactly as a building job is.
        gates = inherited_gates(caller, job_name)
        refusals += narrowed_refusals(gates)
        base = [
            (f"{caller} {label}", event, [caller_filter], caller, ())
            for event, label, caller_filter in event_filters(caller, caller_document)
        ]
        filtered = any(gate_filters for _, gate_filters, _ in gates)
        found += [
            (label if filtered else f"{label} (jobs.{job_name})", *rest)
            for label, *rest in apply_gates(base, gates, caller)
        ]
    return found, refusals


builds = []

BUILD_PATH_INPUT = re.compile(r"\$\{\{\s*inputs\.([\w-]+)\s*\}\}")


def build_actions_paths(workflow: Path, depth: int, options: dict):
    """Resolve literal paths, or bind direct string inputs separately for each caller."""
    values = {"context": str(options.get("context", "."))}
    if "file" in options:
        values["file"] = str(options["file"])
    inputs = {key: match[1] for key, value in values.items() if (match := BUILD_PATH_INPUT.fullmatch(value))}
    if inputs:
        call = events(documents[workflow]).get("workflow_call") or {}
        declared = call.get("inputs") or {}
        callers = list(calling_jobs(workflow))
        if depth or not callers or list(event_filters(workflow, documents[workflow])):
            raise Unreadable("build path inputs require a workflow_call with local callers and no path-triggered event of its own")
        for name in inputs.values():
            if (declared.get(name) or {}).get("type") != "string":
                raise Unreadable(f"build path input {name} must be declared as a string")
        for caller, document, job_name in callers:
            passed = document["jobs"][job_name].get("with") or {}
            resolved = values.copy()
            for key, name in inputs.items():
                value = passed.get(name)
                if not isinstance(value, str) or not PLAIN_CONTEXT.fullmatch(value):
                    raise Unreadable(f"{caller} jobs.{job_name} must pass {name} as a plain repository path")
                resolved[key] = value
            yield (*build_paths(resolved), (caller, job_name))
    else:
        yield (*build_paths(values), None)


def build_paths(values: dict[str, str]) -> tuple[str, str]:
    raw = values["context"]
    if not PLAIN_CONTEXT.fullmatch(raw):
        raise Unreadable(f"builds from context {raw}, which is not a plain repository path; give it a path so this check can read what the build receives")
    context = posixpath.normpath(raw)
    file = values.get("file", posixpath.join(context, "Dockerfile"))
    if not PLAIN_CONTEXT.fullmatch(file):
        raise Unreadable(f"builds from file {file}, which is not a plain repository path")
    return context, posixpath.normpath(file)


# The two spellings of this repository a checkout may name: the context that resolves to the
# repository the run is of, and the slug itself (.github/scripts/repo-paths.sh's own default).
THIS_REPOSITORY = re.compile(r"\$\{\{\s*github\.repository\s*\}\}|cybermonklabs/legion", re.I)


def checks_out_this_repository(step: dict) -> bool:
    """Whether this checkout step writes this repository's own tree.

    A step that names no `repository:` checks out the repository the run is of, and so does one
    that names it. Anything else — another repository, or a value this check cannot resolve —
    writes a tree whose files this check never reads."""
    repository = step["with"].get("repository")
    if repository is None:
        return True
    return isinstance(repository, str) and bool(THIS_REPOSITORY.fullmatch(repository.strip()))


def checkout_paths(job: dict) -> set[str]:
    """The directories this job checks this repository out into, normalised.

    A checkout writes `path:` as `base`, `./base` or `base/`, and all three name one directory,
    so both sides of the comparison in scan_local_action go through posixpath.normpath. The
    root checkout, which has no `path:` or writes `.`, is left out: `./x` already names this
    tree. A checkout of another repository is left out too: `./x` under it is that repository's
    file and not this tree's, whatever `ref:` either of them names."""
    return {
        posixpath.normpath(step["with"]["path"])
        for step in job.get("steps") or []
        if isinstance(step, dict)
        and str(step.get("uses", "")).split("@", 1)[0] == "actions/checkout"
        and isinstance(step.get("with"), dict)
        and isinstance(step["with"].get("path"), str)
        and checks_out_this_repository(step)
    } - {"."}


def scan_step(workflow, job_name, step: dict, gate_step: dict, origin: str, depth: int, checkouts: set[str], prefix: str | None = None) -> None:
    """Classify one step: a build this check reads, an action it trusts, or a refusal.

    `gate_step` is the step whose `if:` gates the build — the step itself at job level, and the
    CALLING step when this one came out of a local composite action, since that is what decides
    whether the composite runs at all. `origin` names the file the step lives in. `checkouts` is
    the job's checkout_paths, which scan_local_action resolves a `./` action against."""
    uses = str(step.get("uses", ""))
    action = uses.split("@", 1)[0]
    where = step.get("name") or "an unnamed step"
    # A step is addressed by its `id:`, joined under the calling step's id when it came out of
    # a local composite action. A step without one cannot be listed, and its refusal says so.
    own = str(step.get("id", "")).strip()
    # `prefix` is None at job level (depth 0) and the CALLING step's key inside a composite -
    # "" when that caller has no id of its own, which leaves the inner step unlistable rather
    # than letting it answer to a bare id a job-level step could later claim.
    step_id = own if prefix is None else (f"{prefix}/{own}" if prefix and own else "")
    place = f"{workflow}: {where}" if origin == str(workflow) else f"{workflow}: {where} (in {origin})"
    if action == "docker/build-push-action":
        options = step.get("with") or {}
        unknown = sorted(set(map(str, options)) - BUILD_ACTION_INPUTS)
        if unknown:
            problems.append(
                f"::error file={workflow}::{place} passes {unknown[0]} to "
                f"docker/build-push-action, an input this check has not read; it may name "
                f"another tree the build reads (build-contexts, secret-files), so the trigger "
                f"would owe those files too. Add it to BUILD_ACTION_INPUTS in this script once "
                f"you have checked what it reads"
            )
            return
        cache = str(options.get("cache-from", ""))
        if re.search(r"type=local\b", cache):
            problems.append(
                f"::error file={workflow}::{place} reads cache-from {cache.strip()}, a local "
                f"cache directory this build takes as an input; use a registry or gha cache so "
                f"this check can read what the build receives"
            )
            return
        try:
            for context, dockerfile, selected_call in build_actions_paths(workflow, depth, options):
                builds.append((
                    workflow, job_name, gate_step, context, dockerfile,
                    step_publishes(options), selected_call,
                ))
        except Unreadable as error:
            problems.append(f"::error file={workflow}::{place} {error}")
        return
    if uses:
        if action in NON_BUILDING_ACTIONS:
            return
        if action.startswith("./"):
            scan_local_action(workflow, job_name, action, gate_step, place, depth, checkouts, step_id)
            return
        problems.append(
            f"::error file={workflow}::{place} uses {uses}, which this check cannot tell apart "
            f"from an image builder; build images with docker/build-push-action, and add this "
            f"action to NON_BUILDING_ACTIONS in this script if it builds none"
        )
        return
    hits = classify_run_step(step)
    if not hits:
        return
    texts = tuple(text for text, _ in hits)
    certain = any(anchored for _, anchored in hits)
    shown = ", ".join(repr(text) for text in texts)
    entry = (
        next(
            (e for e in NOT_A_BUILD_STEPS if (e[0], e[1], e[2]) == (str(workflow), job_name, step_id)),
            None,
        )
        if step_id
        else None
    )
    if entry is not None:
        matches.setdefault(entry, []).append(place)
    if certain:
        # No pinned text can vouch for these. The remedy is whatever this check would then
        # accept, and nothing else: a reword cannot turn a real build into a non-build, and
        # `--no-build` is a flag of `compose up` and `compose create` only.
        if any(COMPOSE_TAKES_NO_BUILD.search(text) for text in texts):
            remedy = (
                "add --no-build, and build the image with docker/build-push-action if a "
                "service needs one"
            )
        elif any(COMPOSE_RUN.search(text) for text in texts):
            remedy = (
                "`--no-build` is not a flag of `compose run`, so do the same work another way: "
                "`docker compose up -d --no-build <service> && docker compose exec -T <service> "
                "<command>`, or run the image docker/build-push-action built, `docker run --rm "
                "<image> <command>`"
            )
        elif any(COMPOSE_VERB.search(text) for text in texts):
            remedy = (
                "there is none this check accepts: `compose watch` rebuilds by design and "
                "`--no-up` does not stop it, so a step that runs it has to move out of this "
                "check's reach"
            )
        elif any(EARTHLY.search(text) for text in texts):
            remedy = (
                "there is none this check accepts: it cannot read an Earthfile, so a step that "
                "runs earthly has to move to docker/build-push-action or out of this repository"
            )
        else:
            remedy = "build it with docker/build-push-action so this check can read it"
        if entry is not None:
            problems.append(
                f"::error file={workflow}::{place} is listed in NOT_A_BUILD_STEPS, but it "
                f"cannot be: {shown} is certainly a build, or a compose verb that builds from "
                f"a file this step only names. Remove the entry; {remedy}"
            )
            return
        problems.append(
            f"::error file={workflow}::{place} builds an image in a run step ({shown}); "
            f"{remedy}. This shape cannot be listed in NOT_A_BUILD_STEPS"
        )
        return
    if entry is not None:
        if tuple(entry[3]) == texts:
            excused.append(f"{workflow}: job {job_name}: step {step_id}: {shown} - {entry[4]}")
            return
        was = ", ".join(repr(text) for text in entry[3])
        problems.append(
            f"::error file={workflow}::{place} is listed in NOT_A_BUILD_STEPS, but the entry no "
            f"longer describes it: it was reviewed as running {was or 'nothing'} and now runs "
            f"{shown}. Re-review the step and update its entry"
        )
        return
    if prefix is not None and not prefix:
        naming = (
            "give the CALLING step an `id:` (and this step one), since an inner step is keyed "
            "by caller/inner"
        )
    else:
        naming = "give the step an `id:`"
    problems.append(
        f"::error file={workflow}::{place} builds an image in a run step ({shown}); build it "
        f"with docker/build-push-action so this check can read it, reword the command so it "
        f"does not read as a build (`--flag=value`), or {naming} and add "
        f"({str(workflow)!r}, {job_name!r}, its id, its commands, why it builds nothing) to "
        f"NOT_A_BUILD_STEPS in this script in a reviewed PR"
    )

def scan_local_action(workflow, job_name, action: str, gate_step: dict, place: str, depth: int, checkouts: set[str], prefix: str) -> None:
    """A `./` action is read, not trusted: a composite's steps get the same rules recursively.

    Anything else is refused. A container action's image comes from a Dockerfile this check
    never sees, and a JavaScript action is as opaque as a remote one — `docker/build-push-
    action` is itself JavaScript — so a local `using: node*`, an unknown `using`, and a missing
    `runs.using` are all refused unless NON_BUILDING_ACTIONS names the action.

    `./<dir>/<rest>` under a `<dir>` of `checkouts` is read as this tree's `<rest>`: that
    directory holds this same repository at another commit, and the action it holds there is
    the one this tree keeps at `<rest>`. A `./` path under no checkout of the job, and a
    `<rest>` naming no action of this tree, are refused the same way a typo always was."""
    if depth > 5:
        problems.append(f"::error file={workflow}::{place} nests local actions too deeply to read; flatten the "
        f"chain to five levels or fewer")
        return
    # The path as written, then the same path with a checkout directory of this job taken off
    # its front: `./base/.github/actions/x` under a checkout at `base` is this tree's
    # `.github/actions/x`.
    relative = posixpath.normpath(action[2:])
    candidates = [relative] + [
        relative[len(checkout) + 1 :] for checkout in sorted(checkouts) if relative.startswith(checkout + "/")
    ]
    definition = next(
        (
            p
            for candidate in candidates
            for p in (Path(candidate) / "action.yml", Path(candidate) / "action.yaml")
            if p.is_file()
        ),
        None,
    )
    if definition is None:
        problems.append(
            f"::error file={workflow}::{place} uses {action}, which has no action.yml this "
            f"check can read; give the action an action.yml, or correct the path"
        )
        return
    document = load(definition) or {}
    runs = document.get("runs") if isinstance(document, dict) else None
    using = str((runs or {}).get("using", ""))
    if using == "composite":
        for inner in (runs or {}).get("steps") or []:
            if isinstance(inner, dict):
                scan_step(workflow, job_name, inner, gate_step, str(definition), depth + 1, checkouts, prefix)
        return
    problems.append(
        f"::error file={workflow}::{place} uses {action}, a local `using: {using or 'unset'}` "
        f"action whose program this check cannot read; build images with "
        f"docker/build-push-action, and add this action to NON_BUILDING_ACTIONS in this script "
        f"if it builds none"
    )


for workflow, document in documents.items():
    for job_name, job in (document.get("jobs") or {}).items():
        if not isinstance(job, dict):
            continue
        called = called_workflow(workflow, job)
        if called and not called.startswith("./.github/workflows/"):
            problems.append(
                f"::error file={workflow}::{workflow}: jobs.{job_name} calls {called}, a "
                f"workflow outside this repository, whose builds this check cannot read; call "
                f"a ./.github/workflows/ workflow instead"
            )
            continue
        checkouts = checkout_paths(job)
        for step in job.get("steps") or []:
            if isinstance(step, dict):
                scan_step(workflow, job_name, step, step, str(workflow), 0, checkouts)

if not builds:
    problems.append(
        "::error::no workflow builds an image with docker/build-push-action: this check "
        "covered 0 image builds, so it proves nothing; build the image with that action, or "
        "delete this check"
    )

# Per pull request trigger path that starts a build, and per merge group trigger that paths-filter
# filters select, its filters, the workflow whose trigger it is, the paths-filter filters that
# select it, and every file the builds it starts read: the reverse check below reads them.
PULL_REQUEST_EVENTS = ("pull_request", "pull_request_target")
# One gate decides every build of its job, so the allowance for a narrowed output is the job's:
# it holds only while EVERY docker/build-push-action step of the job publishes nothing.
publishing_jobs = {
    (workflow, job_name)
    for workflow, job_name, _, _, _, published, _ in builds
    if published
}
started: dict[str, tuple[list, Path, tuple, set[str]]] = {}
for workflow, job_name, step, context, dockerfile, _, selected_call in builds:
    publishes = (workflow, job_name) in publishing_jobs
    if not Path(dockerfile).is_file():
        problems.append(f"::error file={workflow}::{workflow} builds {dockerfile}, which is missing; add the "
        f"Dockerfile, or correct the step's file:")
        continue
    specific = f"{dockerfile}.dockerignore"
    general = posixpath.normpath(posixpath.join(context, ".dockerignore"))
    ignore_file = next((p for p in (specific, general) if Path(p).is_file()), None)
    ignored = dockerignore_filter(ignore_file)

    # (what the build reads, the files it stands for)
    inputs: list[tuple[str, list[str]]] = [
        (dockerfile, [dockerfile]),
        (str(workflow), [str(workflow)]),
    ]
    if ignore_file:
        inputs.append((ignore_file, [ignore_file]))
    # The files a reviewer wrote down as computed into this build's own inputs, read like the
    # context's: the trigger owes them coverage, and they are not paths "no image build reads".
    for entry in COMPUTED_BUILD_INPUTS:
        if entry[0] != str(workflow) or entry[1] != job_name:
            continue
        computed_matches[entry] = True
        inputs.append((f"{entry[2]} (computed into this build's inputs)", [entry[2]]))
    # Each COPY, ADD and RUN bind mount, read by the one Dockerfile grammar that
    # check-image-build-inputs.sh reads too (workflow_paths.py).
    for line, command, arguments in dockerfile_instructions(read_docker_file(dockerfile)):
        try:
            if command in {"COPY", "ADD"}:
                operands = copy_operands(arguments)
                sources = operands[0] if operands else []
            elif command == "RUN":
                sources = [source for source, _ in bind_mounts(arguments)]
            else:
                continue
            for source in sources:
                inputs.append(
                    (f"{source} ({dockerfile}:{line})", context_files(context, source, ignored))
                )
        except (Unreadable, DockerfileUnreadable) as error:
            problems.append(f"::error file={dockerfile},line={line}::{dockerfile}:{line}: {error}")

    # A trigger that starts the workflow is not enough: a gate can skip the build on a change
    # the trigger let through, and the image is then not built for that change either. The
    # gates are the build step's own `if:`, its job's, and every job that job transitively
    # needs. A gate's event terms drop the triggers whose event it does not admit.
    gates = inherited_gates(workflow, job_name)
    if str(step.get("if", "")):
        where = step.get("name") or "an unnamed step"
        describe = f"jobs.{job_name} step '{where}'"
        found, admitted = gating_filters(workflow, describe, step, None, job_name)
        gates.append((f"{describe} if", found, admitted))
    reached, caller_refusals = triggers_for(workflow, selected_call)
    # Whether a narrowed gate is a fault is this loop's to say: the narrowing costs a published
    # image for a change its filter selects, and nothing at all where the job publishes none.
    if publishes:
        problems += caller_refusals + narrowed_refusals(gates)
    triggers = apply_gates(reached, gates, workflow)
    read = {path for _, files in inputs for path in files}
    for label, event, filters, origin, selectors in triggers:
        if event in PULL_REQUEST_EVENTS or (event == "merge_group" and selectors):
            started.setdefault(label, (filters, origin, selectors, set()))[3].update(read)
    for label, _, filters, _, _ in triggers:
        for name, files in inputs:
            uncovered = [path for path in files if not all(f.covers(path) for f in filters)]
            if uncovered:
                more = f" and {len(uncovered) - 1} more are" if len(uncovered) > 1 else " is"
                problems.append(
                    f"::error file={label.split()[0]}::{label} does not cover {name}: "
                    f"{uncovered[0]}{more} built into the image, so a commit touching only "
                    f"that builds no image; add a path covering it to that trigger"
                )
        print(
            f"{dockerfile}: checked {len(inputs)} inputs "
            f"({sum(len(files) for _, files in inputs)} files) against {label}"
        )
    if not triggers:
        print(f"{dockerfile}: no path-triggered event of {workflow} reaches this build; nothing to check")

building_jobs: dict[Path, set[str]] = {}
for workflow, job_name, *_ in builds:
    building_jobs.setdefault(workflow, set()).add(job_name)

# The steps a job may run and still have an image build as its only purpose: the build itself,
# and steps that prepare or publish it and read no file of the tree. The exception is the
# router's own report step, which every job ci.yaml runs ends with
# (.github/actions/ci-ok-report): it reports the job's result rather than doing work of the
# job's, and the files it reads are its own action and ci.yaml, which is the origin of every
# trigger that could owe a pattern for it.
BUILD_PLUMBING = {
    "actions/checkout",
    "docker/build-push-action",
    "docker/login-action",
    "docker/metadata-action",
    "docker/setup-buildx-action",
    "docker/setup-qemu-action",
    "./.github/actions/ci-ok-report",
}

# The `run:` steps such a job may hold too: plumbing of that same image build, which a step's
# own text cannot say and this list does. Keyed like NOT_A_BUILD_STEPS, by (workflow, job,
# step `id:`) — a step's name is neither required nor unique — and pinning the full text of
# every command the step runs, line by line as the step writes it (run_lines). An entry
# matching no step or more than one fails, and so does one whose step's commands are no
# longer the pinned ones, so a
# step that grows work of its own is refused here rather than riding its entry.
#
# What may be listed: a step that prepares or publishes the image and reads no file of the
# tree, or none that the job's trigger would owe a pattern for. What may not: work of the
# job's own, which is what makes the job do more than build — the filter gating it then owes
# that work's files, and rule 6's other direction must leave that trigger alone.
BUILD_PLUMBING_STEPS: list[tuple[str, str, str, tuple[str, ...], str]] = [
    # (workflow file, job id, step id, the step's exact commands, why it is the build's plumbing)
    (
        ".github/workflows/worker-image.yaml", "build", "image",
        (
            'image=$(.github/scripts/repo-paths.sh worker_image)',
            'echo "IMAGE=$image" >> "$GITHUB_ENV"',
        ),
        "derives the repository this build pushes to and hands it to the build and push steps "
        "through $GITHUB_ENV; .github/scripts/repo-paths.sh is the one file of the tree it "
        "reads, and no pattern of the worker_image filter matches that script, so the step "
        "justifies no breadth of the trigger",
    ),
    (
        ".github/workflows/worker-image.yaml", "build", "meta",
        (
            'short="${BUILT_SHA::12}"',
            'version_label="sha-$short"',
            'if [ "$GITHUB_REF" = "refs/heads/main" ] && [ -n "$LEGION_VERSION" ]; then',
            'version_label="$LEGION_VERSION"',
            'fi',
            '{',
            'echo "built_sha=$BUILT_SHA"',
            'echo "version_label=$version_label"',
            'echo "tags=${IMAGE}:sha-${short}"',
            '} >> "$GITHUB_OUTPUT"',
        ),
        "computes the image's tags and labels from the built commit and the caller's "
        "legion_version input, and writes them to $GITHUB_OUTPUT for the push: it reads the "
        "event context and no file at all",
    ),
    (
        ".github/workflows/worker-image.yaml", "build", "record",
        (
            'test -n "$DIGEST"',
            'REF="${IMAGE}@${DIGEST}"',
            '{',
            'echo "image=$IMAGE"',
            'echo "digest=$DIGEST"',
            'echo "ref=$REF"',
            '} >> "$GITHUB_OUTPUT"',
            '{',
            'echo "### Worker image"',
            'echo',
            'echo "\\`$REF\\`"',
            'echo',
            'echo "Tag: \\`$TAG\\`"',
            'echo',
            'echo "Pin \\`runtime.kubernetes.image\\` to the digest reference above; the daemon refuses a tag."',
            '} >> "$GITHUB_STEP_SUMMARY"',
        ),
        "publishes what the push produced — the digest the build step output, as this job's "
        "outputs and as the run's summary: it reads earlier steps' outputs and no file at all",
    ),
    (
        ".github/workflows/worker-image.yaml", "build", "contract_order",
        (
            "if grep -Eq '^const DaemonAPIVersion = [0-9]+$' packages/daemon/internal/api/version.go; then",
            'echo "stamp=" >> "$GITHUB_OUTPUT"',
            'exit 0',
            'fi',
            'git fetch --filter=blob:none --unshallow origin "$BUILT_SHA" refs/heads/main:refs/remotes/origin/main',
            'stamp=$(bash scripts/daemon-contract-order.sh --stamp "$BUILT_SHA")',
            'if [ -z "$stamp" ]; then',
            'echo "::error::scripts/daemon-contract-order.sh printed no stamp for $BUILT_SHA, whose Dockerfile requires one"',
            'exit 1',
            'fi',
            'echo "stamp=$stamp" >> "$GITHUB_OUTPUT"',
        ),
        "writes an empty stamp for a head from before the cutover to entry files, whose version.go "
        "still declares `const DaemonAPIVersion = <n>` and whose Dockerfile takes no stamp; for any "
        "other head it fetches the built commit's history and main's, with no blob, reads from "
        "them the stamp of the built commit's contract entries, refuses an empty one, and writes "
        "it to $GITHUB_OUTPUT for the build's LEGION_CONTRACT_ORDER argument. Beside "
        "packages/daemon/internal/api/version.go, which the build's context holds, "
        "scripts/daemon-contract-order.sh is the one file of the tree it reads, which "
        "COMPUTED_BUILD_INPUTS holds the trigger to",
    ),
]

PINNED_PLUMBING = {(w, j, i): texts for w, j, i, texts, _ in BUILD_PLUMBING_STEPS}


def run_lines(script: str) -> tuple[str, ...]:
    """A `run:` step's commands as the step writes them: its lines, comments and blank ones
    aside, each stripped. The text a BUILD_PLUMBING_STEPS entry pins is this, not the
    detector's reading of it, whose quoted strings and substitutions are blanked."""
    return tuple(line.strip() for line in strip_comments(script).splitlines() if line.strip())


def plumbing_step(workflow: Path, job_name: str, step) -> bool:
    """True for a step of a building job that is the build's own plumbing: an action of
    BUILD_PLUMBING, or a `run:` step BUILD_PLUMBING_STEPS pins, while it runs exactly the
    commands the entry holds."""
    if not isinstance(step, dict):
        return False
    if str(step.get("uses", "")).split("@", 1)[0] in BUILD_PLUMBING:
        return True
    pinned = PINNED_PLUMBING.get((str(workflow), job_name, str(step.get("id", "")))) if step.get("id") else None
    return pinned is not None and "run" in step and run_lines(str(step["run"])) == tuple(pinned)


def local_call(job: dict) -> Path | None:
    called = str(job.get("uses", "")) if isinstance(job, dict) else ""
    target = Path(called[2:]) if called.startswith("./.github/workflows/") else None
    return target if target in documents else None


def only_builds(workflow: Path, seen: frozenset = frozenset()) -> bool:
    """True when every job of the workflow is a job whose only purpose is an image build
    (builds_only), or transitively needs one, so whatever starts the workflow starts an image
    build and nothing else. It is builds_only's test and not a looser one of its own, because a
    job is the same job wherever its steps are written: ci.yaml's jobs hold their steps in a
    called workflow each (.github/workflows/ci-job-<id>.yaml), so a workflow whose one job
    builds an image and then runs a suite against it would read as building only, and its
    caller's filter - which owes that suite's files - would be refused for matching them."""
    jobs = documents[workflow].get("jobs") or {}
    building = {name for name in jobs if builds_only(workflow, name, seen | {workflow})}

    def reaches(name: str, path: frozenset) -> bool:
        if name in building:
            return True
        needs = (jobs.get(name) or {}).get("needs") or []
        needs = [needs] if isinstance(needs, str) else list(needs)
        return any(need not in path and reaches(need, path | {name}) for need in needs)

    return bool(jobs) and all(reaches(name, frozenset()) for name in jobs)


def builds_only(workflow: Path, job_name: str, seen: frozenset = frozenset()) -> bool:
    """True for a job whose only purpose is an image build: a call of a workflow that only
    builds, or a building job whose every step is in BUILD_PLUMBING or pinned in
    BUILD_PLUMBING_STEPS. Any other action, and any `run:` step that list does not hold, may
    read files no build reads, so a job with one does more."""
    job = (documents[workflow].get("jobs") or {}).get(job_name) or {}
    target = local_call(job)
    if target:
        return target not in seen and only_builds(target, seen)
    if job_name not in building_jobs.get(workflow, set()):
        return False
    return all(plumbing_step(workflow, job_name, step) for step in job.get("steps") or [])


def jobs_selected_by(workflow: Path, label: str) -> list[str]:
    """The jobs of the workflow the paths-filter filter `label` decides: one whose `if:`, or
    that of a job it inherits a gate from (deciding_jobs), or that of one of its steps, tests
    that filter's output. Every test counts, not only `== 'true'`, so the list errs long."""
    document = documents[workflow]
    jobs = document.get("jobs") or {}

    def names(condition) -> set[str]:
        return {
            filter_label(needed, reference[1])
            for needed, output in NEEDS_OUTPUT.findall(str(condition or ""))
            for reference in [output_filter(document, needed, output)]
            if reference
        }

    selected = []
    for job_name, job in jobs.items():
        if not isinstance(job, dict):
            continue
        conditions = [(jobs.get(name) or {}).get("if") for name in deciding_jobs(document, job_name)]
        conditions += [step.get("if") for step in job.get("steps") or [] if isinstance(step, dict)]
        if any(label in names(condition) for condition in conditions):
            selected.append(job_name)
    return selected


# The other direction, for a pull request and a merge group: a trigger path that starts an image
# build at every push to a pull request, or at every merge group, whose diff it matches must match
# nothing the builds it starts do not read (a file the .dockerignore drops, or one no COPY names),
# or a pull request or a merge group touching only such files builds an image for nothing, in the
# queue the required checks wait in. A path is held to this when it starts builds and nothing
# else: when paths-filter filters select it, each of them decides only jobs that only build
# (builds_only); when none do, the workflow whose trigger it is only builds (only_builds). A merge
# group is held only where filters select it, since GitHub gives its event no `paths` to narrow.
# A push, a filter that also decides a job doing more, and a workflow with other jobs are left
# alone, since what they start reads more than the image. The workflows involved, the building
# one and the caller, count as read.
for label, (filters, origin, selectors, read) in started.items():
    wider = next(
        (
            (name, job_name)
            for where, name in selectors
            for job_name in jobs_selected_by(where, name)
            if not builds_only(where, job_name)
        ),
        None,
    )
    if wider:
        print(
            f"{label}: not checked for files no image build reads, since {wider[0]} gates "
            f"jobs.{wider[1]}, which does more than build an image"
        )
        continue
    if not selectors and not only_builds(origin):
        continue
    # Two kinds of file a gating filter names that no build reads are passed over: the workflow
    # whose trigger it is, and the one file of .github/ci-gates that declares that filter (its
    # `excluded("<name>", ...)` or `gate("<name>", ...)`), which the filter is computed from and
    # which decides whether the job runs, as a workflow's own `if:` does, reaching no build input.
    # Any other file no build reads, another gate file among them, is still refused.
    # A selector names its filter as a label, `jobs.<job> filter <name>`: the name is its last word.
    own = {declaring_gate_file(name.rsplit(" ", 1)[-1]) for _where, name in selectors} - {None}
    extra = [
        path
        for path in FILES
        if all(f.covers(path) for f in filters)
        and path not in read
        and path != str(origin)
        and path not in own
    ]
    if not extra:
        print(f"{label}: matches only files its image builds read")
        continue
    more = f" and {len(extra) - 1} more" if len(extra) > 1 else ""
    how = (
        "under predicate-quantifier: some-with-excludes, a `!` pattern excludes"
        if selectors
        else "a `!` pattern after the pattern that matches it excludes"
    )
    problems.append(
        f"::error file={origin}::{label} matches {extra[0]}{more}, which no image build reads, "
        f"so a pull request or a merge group touching only that builds an image for nothing; "
        f"narrow the filter so it matches only files the build reads ({how})"
    )

# Every excusal is printed, so a reader can audit the list against what it excused.
for excusal in dict.fromkeys(excused):
    print(f"listed in NOT_A_BUILD_STEPS: {excusal}")

# An entry must name exactly one step that reads as a build. Zero means the step was deleted,
# renamed or no longer builds; more than one means the key does not identify a step. Either
# fails, rather than rotting into a standing exemption nobody reviews again.
for entry in NOT_A_BUILD_STEPS:
    found = matches.get(entry, [])
    if len(found) == 1:
        continue
    problems.append(
        f"::error file={entry[0]}::NOT_A_BUILD_STEPS names {entry[0]} job {entry[1]} step id "
        f"{entry[2]!r}, which matches {len(found)} steps that build; an entry must name exactly "
        f"one, so remove it or correct the id"
    )

# The same discipline for BUILD_PLUMBING_STEPS: an entry names exactly one step of that job,
# and that step runs exactly the commands it pins. Zero means the step was deleted, renamed or
# re-keyed; more than one means the key does not identify a step; different commands mean the
# step does something the entry's reason was not written for, and that refusal prints the
# reason, which is where a reader meets it. Each fails, so the list cannot go
# on excusing a step that has moved on. An entry naming a workflow the tree has not got excuses
# nothing there and is passed over, which is what lets this check run over a tree of its own.
for workflow_path, job_name, step_id, pinned, reason in BUILD_PLUMBING_STEPS:
    document = documents.get(Path(workflow_path))
    if document is None:
        continue
    found = [
        step
        for step in ((document.get("jobs") or {}).get(job_name) or {}).get("steps") or []
        if isinstance(step, dict) and str(step.get("id", "")) == step_id and "run" in step
    ]
    if len(found) != 1:
        problems.append(
            f"::error file={workflow_path}::BUILD_PLUMBING_STEPS names {workflow_path} job "
            f"{job_name} step id {step_id!r}, which matches {len(found)} run steps; an entry "
            f"must name exactly one, so remove it or correct the id"
        )
        continue
    ran = run_lines(str(found[0]["run"]))
    if ran != tuple(pinned):
        problems.append(
            f"::error file={workflow_path}::BUILD_PLUMBING_STEPS pins {workflow_path} job "
            f"{job_name} step id {step_id!r} to {list(pinned)}, and it runs {list(ran)}: the "
            f"entry says the step is the image build's own plumbing ({reason}), so update the "
            f"entry's commands and its reason, or drop the entry and let the job read as doing more"
        )

# Every gate this run excused is printed with the `if:` it was read in, and an entry that
# excused none fails: a gate that was reworded, moved to another job or taken out again leaves
# an entry that stands for nothing, which is how a reviewed exemption becomes a standing one.
# An entry whose workflow this tree has not got is passed over rather than refused: this script
# is run from the root of whatever tree holds it, the miniature ones its own tests build among
# them, and an entry for a workflow that tree does not hold says nothing about that tree.
for excusal in dict.fromkeys(gate_excusals):
    print(f"listed in PINNED_IMAGE_GATES: {excusal}")

for entry in PINNED_IMAGE_GATES:
    if gate_matches.get(entry) or Path(entry[0]) not in documents:
        continue
    problems.append(
        f"::error file={entry[0]}::PINNED_IMAGE_GATES names {entry[0]} job {entry[1]} term "
        f"{entry[2]!r}, which gates no image build there: no `if:` of that job, and none of a "
        f"step of it, has that term as a whole &&-joined conjunct. Correct the term, or remove "
        f"the entry"
    )

# Every file this run read into a build because a reviewer wrote it down is printed with the
# argument for it, so the list is audited against what it admitted; and an entry that reached
# no build of a tree that holds its workflow fails, for the reason the gate list's does. A file
# the tree has not got fails too: an entry standing for nothing would quietly stop asking the
# trigger for a path, which is the whole of what it is here to ask.
for entry in COMPUTED_BUILD_INPUTS:
    if computed_matches.get(entry):
        print(
            f"listed in COMPUTED_BUILD_INPUTS: {entry[0]}: jobs.{entry[1]} reads {entry[2]} - "
            f"{entry[3]}"
        )
        if not Path(entry[2]).is_file():
            problems.append(
                f"::error file={entry[0]}::COMPUTED_BUILD_INPUTS names {entry[2]}, which this "
                f"tree has not got, as an input {entry[0]} jobs.{entry[1]} computes; correct "
                f"the path, or remove the entry"
            )
        continue
    if Path(entry[0]) not in documents:
        continue
    problems.append(
        f"::error file={entry[0]}::COMPUTED_BUILD_INPUTS names {entry[0]} job {entry[1]}, "
        f"which builds no image there, as the reader of {entry[2]}; name the job that builds, "
        f"or remove the entry"
    )

problems = list(dict.fromkeys(problems))
for problem in problems:
    print(problem, file=sys.stderr)
if problems:
    print(f"::error::{len(problems)} image trigger problem(s)", file=sys.stderr)
    raise SystemExit(1)
print(f"every image trigger covers every input its build reads ({len(builds)} image build(s))")
PY

"""The scripts the steps of ci.yaml's router run, each read by a person, and the one function that
says whether a step's run: is such a script and what it then runs.

A script's control flow is what decides what it runs, which a line-by-line reading cannot see, so
no tool that needs to know what a step runs reads such a script itself. Each entry here is a
person's reading of one script - the go test it runs for each argument list a step passes it, on
its own line or after `xargs` - pinned by the script's SHA-256. Whether a step's run: is one of
those forms, and which reading it then gets, is answered once, by reading_of, and both tools that
read what a step runs call it: go-test-step-expansion.py's audited_step, which holds every pair a
step runs to the rule that it runs once and refuses a script whose text has moved past its digest,
and ci_filter_coverage.py's step_go_lines, which check-ci-filters.sh's TAG_RUNS rule reads a step's
go test lines through. A run: whose text holds an audited script's file name is read as one of its
entry's forms or raises Unreadable, which each of them turns into a refusal naming the step, so
neither reads such a run: as if it named no script. A run: that spells the name some other way -
quotes inside it, or the path in a variable - holds no file name and is read as naming no script:
that is the limit go-test-step-expansion.py's header records for every script it does not audit,
and no step is written so. Whether a run: names an audited script at all is names_audited's one
test, which steps_of and reading_of both call. go-test-step-expansion.test.sh holds the two
readers to the same reading of every step of this head, and checks each digest; the test job runs
it.

Each JSON file in audited-scripts/ describes one script. When the script changes, reread it and
update that file's commands and digest together.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path


@dataclass(frozen=True)
class AuditedScript:
    """A script a step runs, read by a person: the module it moves into before its tests, the one
    `go test` it runs there for each argument list a step passes it (the run:'s text after the
    script's path, "" for none), the one it runs for each argument list a legs step passes it
    after `xargs <path>` (`xargs`, each the go test the packages xargs appends are appended to),
    and the SHA-256 of the text that reading was of."""

    module: str
    commands: dict[str, str]
    sha256: str
    xargs: dict[str, str] = field(default_factory=dict)


def _load_audited_scripts() -> dict[str, AuditedScript]:
    directory = Path(__file__).resolve().with_name("audited-scripts")
    entries: dict[str, AuditedScript] = {}
    for file in sorted(directory.glob("*.json")):
        try:
            record = json.loads(file.read_text(encoding="utf-8"))
            path = record.pop("path")
            # A person's audit notes belong beside the reading, but are not part of it.
            record.pop("audit_notes", None)
            entry = AuditedScript(**record)
            if not isinstance(path, str) or not path:
                raise ValueError("path must name a script")
            if not isinstance(entry.module, str) or not entry.module:
                raise ValueError("module must name a working directory")
            for name, commands in (("commands", entry.commands), ("xargs", entry.xargs)):
                if not isinstance(commands, dict) or not all(
                    isinstance(key, str) and isinstance(command, str)
                    for key, command in commands.items()
                ):
                    raise ValueError(f"{name} must map argument strings to command strings")
            if path in entries:
                raise ValueError(f"script already has an audit record: {path}")
            if not isinstance(entry.sha256, str) or not re.fullmatch(r"[0-9a-f]{64}", entry.sha256):
                raise ValueError("sha256 must be a lowercase SHA-256 digest")
        except (AttributeError, KeyError, OSError, TypeError, ValueError) as exc:
            raise ValueError(f"{file}: invalid script audit: {exc}") from exc
        entries[path] = entry
    if not entries:
        raise ValueError(f"{directory}: no script audit records")
    return entries


AUDITED_SCRIPTS = _load_audited_scripts()


def spellings(path: str, workdir: str) -> set[str]:
    """The ways a run: in workdir names path, a repository-relative file: its path from workdir
    behind `./`, and bare where that path holds a `/` (a bare name without one is looked up on
    PATH by the shell, not in the directory)."""
    if workdir in ("", "."):
        relative = path
    elif path.startswith(f"{workdir}/"):
        relative = path[len(workdir) + 1:]
    else:
        return set()
    return {f"./{relative}"} | ({relative} if "/" in relative else set())


# A legs step's run: that hands its leg's packages to an audited script: `set -o pipefail`, then
# the lister piped to `xargs [-r] <the script's path> <an argument list>`. `-r` runs nothing on
# empty input (a refused leg), and changes nothing the command runs when it runs.
XARGS_AUDITED = re.compile(
    r"^set -o pipefail\n(?P<lister>[^\n|]+?) \| xargs (?P<empty>-r )?(?P<spelled>\S+) (?P<arguments>[^\n]+)$")


class Unreadable(Exception):
    """A run: that names an AUDITED_SCRIPTS script in a form no entry reads. Its text says which
    script and which forms an entry reads; a caller puts the step's name in front of it."""


@dataclass(frozen=True)
class Reading:
    """What a run: that is an audited script runs: the script, its entry, and the entry's reading
    of the run: (`script`), the shell text a reader reads in the entry's module."""

    path: str
    entry: AuditedScript
    script: str


def names_audited(script: str) -> list[str]:
    """The AUDITED_SCRIPTS scripts whose file name a run:'s text holds, as plain text. This is the
    one test of whether a run: names an audited script: reading_of starts from it, and
    go-test-step-expansion.py's steps_of calls it to decide which steps reach reading_of at all, so
    a change to what counts as naming a script reaches both. A name spelled some other way - quotes
    inside it, or the path in a variable - is not held, and such a run: names no script here."""
    return [path for path in AUDITED_SCRIPTS if path.rsplit("/", 1)[-1] in script]


def reading_of(workdir: str, script: str) -> Reading | None:
    """Whether a run: in workdir is an AUDITED_SCRIPTS script, and what it runs if so. None where
    the run's text holds no such script's file name (names_audited). A Reading where it is one of
    the two forms an entry reads: a run: that is the script's path as spelled from workdir
    (spellings), alone or followed by an argument list the entry's `commands` lists, from the
    repository root or from any directory on the script's own path, spelled from there, since the
    script moves into its module itself; or a legs step's `set -o pipefail` and lister piped to
    `xargs [-r] <path> <an argument list the entry's xargs lists>`, run from the entry's module,
    since the lister runs in the step's own directory and the packages it prints must name the same
    directories there. Unreadable for any other text that holds the file name - an operator, another
    command, a `$(…)`, a comment, another line, an argument list the entry does not list, or a run
    from a directory off the script's path, such as a `../` spelling from beside the module, which
    bash would run. Each of those fails closed, by name, on both readers, and that is the design:
    a reading is of a form a person read, and a form nobody read is refused rather than guessed at.
    The test is on the raw text, before any shell reading, so a quote or a substitution elsewhere in
    the run: does not hide a file name the text holds; a run: that spells the name itself some other
    way holds none, and is None here."""
    named = names_audited(script)
    if not named:
        return None
    # Only the shell's own blanks and the line's end: Python's strip() also takes Unicode spaces,
    # which bash reads as part of the name.
    alone = script.strip(" \t\n")
    piped = XARGS_AUDITED.match(alone)
    if piped:
        spelled, arguments = piped.group("spelled"), piped.group("arguments")
        matches = [path for path in named if spelled in spellings(path, workdir)]
        readable = (len(named) == 1 and len(matches) == 1 and workdir == AUDITED_SCRIPTS[matches[0]].module
                    and arguments in AUDITED_SCRIPTS[matches[0]].xargs)
    else:
        # The path is the text up to the first space, and the arguments the text after it, compared
        # with each listed argument list as written: one space between words, nothing else.
        spelled, _, arguments = alone.partition(" ")
        # The literal spelling, compared with no path normalization: `path/` and `path/.` resolve to
        # the file in Python and name nothing the shell can run.
        matches = [path for path in named if spelled in spellings(path, workdir)]
        readable = (len(named) == 1 and len(matches) == 1 and not any(c.isspace() for c in spelled)
                    and arguments in AUDITED_SCRIPTS[matches[0]].commands)
    if not readable:
        raise Unreadable(f"names {', '.join(named)} in a form no AUDITED_SCRIPTS entry reads: an "
                         "entry reads a run: that is that one path, alone or followed by an argument "
                         "list the entry lists, or a legs step's `set -o pipefail` and lister piped to "
                         "`xargs <path> <an argument list its xargs lists>`, run from the entry's module")
    path = matches[0]
    entry = AUDITED_SCRIPTS[path]
    if piped:
        return Reading(path=path, entry=entry,
                       script=f"set -o pipefail\n{piped.group('lister')} | xargs {piped.group('empty') or ''}"
                              f"{entry.xargs[arguments]}")
    return Reading(path=path, entry=entry, script=entry.commands[arguments])



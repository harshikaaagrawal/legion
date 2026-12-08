"""Where the hand-kept half of what each CI job reads lives, read back into the engine's records.

Two kinds of fact are written by hand, each beside its owner rather than in one shared table:

  .github/ci-gates/*.py   one file per gate of a changes filter: `GATE = gate(...)`, the job (or the
                          step) the filter gates, the go commands it runs and the files its other
                          steps read, run in the namespace of .github/scripts/ci_job_reads.py, which
                          keeps the helpers every gate shares. A filter the engine computes no read
                          set for is a file of its own too: `EXCLUDED = excluded(name, why,
                          patterns)`, its patterns kept by hand (worker_image, browser_image,
                          pgvector_textsearch_image and merge_window_image, whose coverage
                          .github/scripts/check-image-trigger-paths.sh proves). Beside
                          either, a file may bind `TAG_RUNS = [TagRun(...)]`, the entries of the
                          tag steps its filter gates that run a tag with -run, each naming that
                          filter first, and every name only its gate uses (a step's name, a
                          script): ci_job_reads.py keeps what two or more gates share.

  //ci: lines in Go files   what a test does outside its package when a run compiles it, in one
                          block at the top of the test file, right after its package clause, each
                          line with its why:
                            //ci:reads <glob> [!<glob>...] <why>
                              it reads the files the glob matches, but those an `!` glob matches;
                            //ci:reads-set <name> <why>
                              it reads a set ci_job_reads.py's READ_SETS computes (an import
                              closure, or a set other gates share);
                            //ci:builds <directory> <package>... [NAME=value...] <why>
                              it starts a go build of the packages in the directory, under the env.
                          A glob is relative to the repository root. The line is keyed on the file it
                          is in, which is what RULES was keyed on: it applies when a run compiles
                          that file (ci_filter_coverage.closure). A why names the function or the
                          test that does the read, never a line number of its own file, which every
                          edit above it would move.

Two pull requests that each add a read of a different test, or a gate, a TAG_RUNS entry or a name of
a different job, then edit different files, where both used to edit one dict or one list of
ci_job_reads.py at the same place.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, replace
from pathlib import Path

from ci_filter_coverage import REPO, Read, RepositoryInputError, read_repository_text, run

GATES_DIR = ".github/ci-gates"
# A //ci: line of a Go file: its kind and the rest of the line.
DIRECTIVE = re.compile(r"^\s*//ci:(\S*)(?:[ \t]+(.*?))?\s*$")
KINDS = ("reads", "reads-set", "builds")
ENV_WORD = re.compile(r"^[A-Z_][A-Z0-9_]*=\S*$")


@dataclass(frozen=True)
class Excluded:
    """A filter the engine computes no read set for, its patterns written by hand in its file."""

    filter: str
    why: str
    patterns: tuple
    source: str = ""


def excluded(filter, why, patterns):
    return Excluded(filter, why, tuple(patterns))


@dataclass(frozen=True)
class Directive:
    """One //ci: line: the file and line it is on, its kind, its globs (a reads line's glob and
    its `!` globs) and what it declares."""

    path: str
    line: int
    kind: str
    globs: tuple
    entries: tuple


def gate_files(root: Path = REPO) -> list:
    """Every file of .github/ci-gates, sorted, as a path relative to the repository root."""
    directory = root / GATES_DIR
    return sorted(f"{GATES_DIR}/{p.name}" for p in directory.glob("*.py")) if directory.is_dir() else []


# The names ci_job_reads.py held as one table each before each entry moved beside its owner, and the
# script that moves what a branch made before added to one: GATES, RULES and EXCLUDED went to the
# gate files and the //ci: lines (ci-reads-convert), TAG_RUNS to the gate file of each entry's
# filter and SHARED_FILE to each job's own `.github/workflows/ci.yaml#uses:` (ci-router-carry).
OLD_TABLES = {
    "GATES": "ci-reads-convert", "RULES": "ci-reads-convert", "EXCLUDED": "ci-reads-convert",
    "SCRIPT_TEST_GATES": "ci-reads-convert", "SCRIPT_TEST_READS": "ci-reads-convert",
    "TAG_RUNS": "ci-router-carry", "SHARED_FILE": "ci-router-carry",
}
OLD_TABLE_HOMES = {
    "ci-reads-convert": f"each gate is a file of {GATES_DIR} and each RULES row the //ci: lines of its test file",
    "ci-router-carry": (f"each TAG_RUNS entry is bound in the file of {GATES_DIR} of its tag step's filter, and the "
                        f"file that holds a job's steps is the one the job's `uses:` names in the router's workflow"),
}


def load_gate_files(namespace: dict) -> tuple:
    """(the gates, {filter: Excluded}, the TagRuns) of .github/ci-gates, each file run in a copy of
    `namespace` (ci_job_reads.py's globals), so a file names a helper or a constant the way a GATES
    entry did. A file must bind exactly one of GATE and EXCLUDED, and may bind TAG_RUNS, a list of
    TagRun whose filter is the file's own: an entry is bound in the gate file of its tag step's
    filter, which is the file rule 15's refusals of it name (TagRun.source, filled in here) and the
    one ci-router-carry writes it into. A file that cannot be read, run or binds neither, or binds
    an entry of another filter, is a RepositoryInputError naming it, since what it declares is then
    unknown. Each gate reads its own file, as a job read the filters file that held its filter: a
    change to what a job is declared to read selects that job."""
    from ci_filter_coverage import TagRun

    # A branch made before a table moved out of ci_job_reads.py keeps its copy when it merges main,
    # and the loaded one would replace it, dropping its rows without a word.
    for old, carry in OLD_TABLES.items():
        if old in namespace:
            raise RepositoryInputError(".github/scripts/ci_job_reads.py", RuntimeError(
                f"binds {old}, which this module no longer holds: {OLD_TABLE_HOMES[carry]}. Run "
                f".github/scripts/{carry}, which moves what a branch added to the old table into those files"))
    gates, excluded_filters, tag_runs = [], {}, []
    for path in gate_files():
        scope = dict(namespace)
        try:
            exec(compile(read_repository_text(REPO / path), path, "exec"), scope)
        except RepositoryInputError:
            raise
        except Exception as exc:  # the file is repository input: name it, never trace it
            raise RepositoryInputError(path, exc) from exc
        gate, kept = scope.get("GATE"), scope.get("EXCLUDED")
        if (gate is None) == (kept is None):
            raise RepositoryInputError(path, RuntimeError("binds neither GATE nor EXCLUDED, or both; a file of "
                                                          f"{GATES_DIR} declares one gate or one excluded filter"))
        own_runs = scope.get("TAG_RUNS", [])
        if not (isinstance(own_runs, list) and all(isinstance(entry, TagRun) for entry in own_runs)):
            raise RepositoryInputError(path, RuntimeError("binds TAG_RUNS, which must be a list of TagRun, the "
                                                          "entries of the tag steps this file's filter gates that "
                                                          "run a tag with -run"))
        own_filter = (gate if gate is not None else kept).filter
        for entry in own_runs:
            if entry.filter != own_filter:
                raise RepositoryInputError(path, RuntimeError(
                    f"binds a TAG_RUNS entry of filter {entry.filter}, and this file declares filter {own_filter}: "
                    f"bind the entry in the gate file of its tag step's filter"))
        tag_runs.extend(replace(entry, source=path) for entry in own_runs)
        if gate is not None:
            gates.append(replace(gate, reads=tuple(gate.reads) + (
                Read(path, "the file that declares what the job reads, which its filter is computed from"),)))
        else:
            if kept.filter in excluded_filters:
                raise RepositoryInputError(path, RuntimeError(f"excludes filter {kept.filter}, which "
                                                              f"{excluded_filters[kept.filter].source} excludes too"))
            excluded_filters[kept.filter] = replace(kept, source=path)
    return gates, excluded_filters, tag_runs


def directive_files(files: list) -> list:
    """The Go files that hold a //ci: line, read as text."""
    found = []
    for path in files:
        if not path.endswith(".go"):
            continue
        try:
            text = (REPO / path).read_text(encoding="utf-8")
        except (OSError, UnicodeError):
            continue  # not a Go file go would compile either
        if "//ci:" in text:
            found.append((path, text))
    return found


def parse_directive(path: str, line: int, kind: str, rest: str, read_sets: dict) -> Directive:
    """One //ci: line as a Directive, or a ValueError saying what is wrong with it. `line` is the
    line the directive is on, which every read it declares names beside its why."""
    words = rest.split()
    where = f"{path}:{line}"
    if kind == "reads":
        globs = [words[0]] if words else []
        while len(words) > len(globs) and words[len(globs)].startswith("!"):
            globs.append(words[len(globs)])
        why = " ".join(words[len(globs):])
        if not globs or globs[0].startswith("!") or not why:
            raise ValueError("a reads line is `//ci:reads <glob> [!<glob>...] <why>`")
        entries = (Read(globs[0], f"{where} {why}", tuple(g.removeprefix("!") for g in globs[1:])),)
        return Directive(path, line, kind, tuple(globs), entries)
    if kind == "reads-set":
        if len(words) < 2:
            raise ValueError("a reads-set line is `//ci:reads-set <name> <why>`")
        name, why = words[0], " ".join(words[1:])
        if name not in read_sets:
            raise ValueError(f"names read set {name}, which ci_job_reads.py's READ_SETS does not have "
                             f"({', '.join(sorted(read_sets)) or 'none'})")
        return Directive(path, line, kind, (), tuple(read_sets[name](f"{where} {why}")))
    if kind == "builds":
        if not words:
            raise ValueError("a builds line is `//ci:builds <directory> <package>... [NAME=value...] <why>`")
        directory, i = words[0], 1
        packages, env = [], {}
        while i < len(words) and (words[i] == "." or words[i].startswith("./")):
            packages.append(words[i])
            i += 1
        while i < len(words) and ENV_WORD.match(words[i]):
            name, value = words[i].split("=", 1)
            env[name] = value
            i += 1
        why = " ".join(words[i:])
        if not packages or not why or os.path.isabs(directory) or not (REPO / directory).is_dir():
            raise ValueError("a builds line is `//ci:builds <directory> <package>... [NAME=value...] <why>`, the "
                             "directory relative to the repository root and each package `.` or `./...`")
        return Directive(path, line, kind, (), (run(directory, packages, f"{where} {why}", mode="build", env=env),))
    raise ValueError(f"//ci:{kind} is no kind of line this table reads ({', '.join(KINDS)})")


def load_directives(files: list, read_sets: dict) -> tuple:
    """(RULES, the Directives) of every //ci: line of a Go file of `files`: RULES maps each file
    that holds one to what its lines declare, in the order they are written, the shape
    ci_filter_coverage.closure reads. A line that cannot be read is a RepositoryInputError naming
    it, since what its test reads is then unknown."""
    rules, directives = {}, []
    for path, text in directive_files(files):
        for number, line in enumerate(text.split("\n"), 1):
            match = DIRECTIVE.match(line)
            if not match:
                continue
            try:
                directive = parse_directive(path, number, match.group(1), match.group(2) or "", read_sets)
            except ValueError as exc:
                raise RepositoryInputError(path, ValueError(f"line {number}: {exc}")) from exc
            directives.append(directive)
            rules.setdefault(path, []).extend(directive.entries)
    return rules, directives

"""ci-ok's four classes of a router's jobs, as ci-ok-classes.jq reads them off each job's `if:`
(its header says how), for the Python readers: lane-verdicts.py, which names each gated output's
job, ci_router_outputs.py, whose held-back outputs leave out a job selected on a pull request only,
and check-ci-filters.sh, which refuses each job the program leaves unclassified.

One program, run by jq for every reader, so the ci-ok job, ci-ok-report.sh and these never read a
job's class two ways. It needs jq on PATH, as the shell readers do.
"""

import json
import subprocess
from pathlib import Path

PROGRAM = Path(__file__).resolve().parent / "ci-ok-classes.jq"


class Unreadable(Exception):
    """jq could not run the program over the document; the message is jq's own."""


def classes(document: dict, program: Path = PROGRAM) -> dict:
    """{selected_by, pull_request_only, merge_group_only, always_run, unclassified} of a workflow
    loaded with yaml.safe_load. A key YAML 1.1 reads as a boolean (`on:`) is written as JSON's
    "true", which the program never reads."""
    try:
        done = subprocess.run(["jq", "-c", "-f", str(program)], input=json.dumps(document, default=str),
                              capture_output=True, text=True, check=False)
    except OSError as error:
        raise Unreadable(f"jq could not be started: {error}") from error
    if done.returncode != 0:
        raise Unreadable(done.stderr.strip() or f"jq exited {done.returncode}")
    return json.loads(done.stdout)

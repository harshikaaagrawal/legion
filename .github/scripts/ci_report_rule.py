"""Rule 26 of check-ci-filters.sh: a job of any workflow that runs the results action runs go test
only as one of the lines of REPORT_FORMS. ci_filter_coverage.main() runs it over the workflows of
the directory, as ci_workflow_rules.directory_workflows read them once for every rule that walks it.
Its reading of one job's lines, report_lines, is rule 27 (j)'s too, which holds each job of
ci-results.yaml that uploads its report to the same lines.
"""

import re

from ci_filter_coverage import error, step_label


# The path of the step this rule looks for: a job with a step whose uses: names it is held to
# REPORT_FORMS.
RESULTS_ACTION = "./.github/actions/dispatch-results"


def runs_results_action(steps) -> bool:
    """Whether one of a job's steps, each a mapping, runs RESULTS_ACTION."""
    return any(str(s.get("uses", "")).split("@")[0].rstrip("/") == RESULTS_ACTION for s in steps)


# The lines a job that runs RESULTS_ACTION, or a job of ci-results.yaml that uploads its report
# (rule 27 (j)), may run go test with, each a whole line of a run: script, word for word. go test
# -json runs the test binary with -test.v=test2json, whose frame lines carry a mark. A -v or
# -test.v of any other value replaces it, so a test could print a line that reads as its own pass.
# No line here passes one, and each value bash fills in stands in double quotes after the flag
# that takes it (-C "$dir", -run "^($names)\$"), so it is never a flag. The second line runs the
# models command (tools/models/cmd/models), which writes the report's go test -json events itself:
# a package models:<id> with a test per property, whose frame lines it marks, and the events of the
# go test it runs for a model's Go comparison, which it starts with -json and no -v. Its `--` ends
# its flags, so a model id a spec file names, each word of "${models[@]}", is never a flag. A job
# that needs another command adds its line here, with a row of its own in check-ci-filters.test.sh.
REPORT_FORMS = (
    'go -C "$dir" test -json -count=1 -run "^($names)\\$" . | tee -a "$RUNNER_TEMP/spec-report/report.jsonl" '
    '| jq -rj \'select(.Action=="output") | .Output\' || status=1',
    '"$RUNNER_TEMP/models" run --depth "$MODELS_DEPTH" --enforce-limit --report "$RUNNER_TEMP/spec-report/report.jsonl" '
    '--summary "$GITHUB_STEP_SUMMARY" -- "${models[@]}" || status=$?',
)
# REPORT_FORMS as the refusals of rules 26 and 27 show it: each line in backticks, joined by "; ".
REPORT_FORMS_SHOWN = "; ".join(f"`{form}`" for form in REPORT_FORMS)
# A line that holds the word go and, after it, the word test is a go test this rule holds to
# REPORT_FORMS. The rule reads each line as text, not as bash: it keeps the reporting command on the
# list, and does not look for a go test that a script hides.
GO_TEST = re.compile(r"\bgo\b.*\btest\b")


def report_lines(steps) -> tuple:
    """Of one job's steps, each a mapping: how many lines of its run: steps are lines of
    REPORT_FORMS, and each other line that GO_TEST matches, but a comment, as (its step, the line
    stripped), in the order the job runs them."""
    listed, others = 0, []
    for step in steps:
        for line in str(step.get("run", "")).splitlines():
            text = line.strip()
            if text in REPORT_FORMS:
                listed += 1
            elif not text.startswith("#") and GO_TEST.search(text):
                others.append((step, text))
    return listed, others


def check_report_steps(workflows: dict, problems: list) -> list:
    """A job of any of workflows ({a repository-relative path: its parsed document}) that runs
    RESULTS_ACTION runs go test only as a line of REPORT_FORMS: each other line of its run: steps
    that GO_TEST matches, but a comment, is refused, and so is the job when no line of it is one of
    REPORT_FORMS (report_lines reads both). A job that does not run the action is not read. Returns
    its one report line, which says how many jobs and lines it read, so a run that read none says
    so."""
    jobs = listed = 0
    for path, document in workflows.items():
        for job_id, job in ((document or {}).get("jobs") or {}).items():
            steps = [s for s in (job or {}).get("steps") or [] if isinstance(s, dict)]
            if not runs_results_action(steps):
                continue
            jobs += 1
            listed_in_job, others = report_lines(steps)
            listed += listed_in_job
            for step, text in others:
                problems.append(error(path, f"{path} job {job_id} step \"{step_label(step)}\" runs `{text}`, "
                                            f"which is not on the list of lines a job that runs "
                                            f"{RESULTS_ACTION} may run go test with: {REPORT_FORMS_SHOWN}"))
            if not listed_in_job:
                problems.append(error(path, f"{path} job {job_id} runs {RESULTS_ACTION}, and no run: step of it "
                                            f"runs a line of the list a job that runs it may run go test with: "
                                            f"{REPORT_FORMS_SHOWN}"))
    return [f"{RESULTS_ACTION}: run by {jobs} job(s), which run {listed} listed go test line(s)"]

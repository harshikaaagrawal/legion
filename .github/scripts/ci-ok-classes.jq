# ci-ok's four classes of the router's jobs, read off each job's own `if:`, so that the only lists
# of jobs written beside the jobs are ci-ok's needs: and CI_OK_EXEMPT, and two pull requests that
# each add a job beside a different one edit no line in common.
#
# Its input is ci.yaml as JSON (`yq -o=json`, or a loaded document dumped as JSON); its output one
# object:
#   selected_by        each job, but those CI_OK_EXEMPT names, whose `if:` tests exactly one output
#                      of `changes`, for 'true', mapped to that output: ci-ok.sh holds the job to
#                      success when the output is 'true' (ci-ok.jq);
#   pull_request_only  those of them whose `if:` also holds `github.event_name == 'pull_request'`:
#                      selected only on a pull_request run;
#   merge_group_only   those of them whose `if:` also holds `github.event_name == 'merge_group'`,
#                      the test rule 12 of check-ci-filters.sh reads a merge-group-only job by
#                      (`.github/scripts/ci_workflow_rules.py#MERGE_GROUP_ONLY`), which an `if:`
#                      holding only `github.event_name != 'merge_group'` does not pass: selected
#                      only on a merge_group run;
#   always_run         each job, but those CI_OK_EXEMPT names, whose `if:` tests no output of
#                      `changes` (`changes` itself among them): it runs on every change, and ci-ok
#                      holds it to success on every run;
#   unclassified       each job, but the exempt ones, whose `if:` tests more than one output, or
#                      tests one for NOT 'true', with the outputs it tests: ci-ok cannot say which
#                      class judges it, so ci-ok.sh fails its result and check-ci-filters.sh
#                      refuses the file (rule 7).
# Every test of an output counts, a test that it is NOT 'true' among them: such a term skips the job
# on a run that selects that output, where ci-ok, reading the job as selected by it or by another,
# or as running on every change, would fail the skip (a job with such a term is CI_OK_EXEMPT's, as
# dispatch-references is). The list of matched filters, which gates steps, selects no job and does
# not count.
# No reader works the classes out a second way: check-ci-filters.sh refuses each job this program
# leaves unclassified, and ci-ok-report.test.sh holds the program to each shape of `if:`.
#
# Read by .github/scripts/ci-ok-classes.sh (the ci-ok job, ci-ok-report.sh) and
# .github/scripts/ci_ok_classes.py (lane-verdicts.py, ci_router_outputs.py's held-back outputs,
# check-ci-filters.sh): one reading, so no reader of the classes disagrees with another.

def exempt: (.env.CI_OK_EXEMPT // "[]") | fromjson;

def tested_outputs:
  ((.if // "") | tostring)
  | [match("needs\\.changes\\.outputs\\.([A-Za-z0-9_-]+)"; "g") | .captures[0].string]
  | map(select(. != "matched_filters"))
  | unique;

# The outputs the `if:` tests for NOT 'true', in any case of 'true'.
def not_true_outputs:
  ((.if // "") | tostring)
  | [match("needs\\.changes\\.outputs\\.([A-Za-z0-9_-]+)\\s*!=\\s*'[Tt][Rr][Uu][Ee]'"; "g") | .captures[0].string]
  | map(select(. != "matched_filters"));

# Whether the `if:` holds `github.event_name == '<event>'`.
def tests_event($event):
  (.if // "") | tostring | test("github\\.event_name\\s*==\\s*'" + $event + "'");

exempt as $exempt
| [(.jobs // {}) | to_entries[] | select(.key as $job | $exempt | index($job) | not)
   | {job: .key, outputs: (.value | tested_outputs),
      classed: ((.value | tested_outputs | length) <= 1 and (.value | not_true_outputs | length) == 0),
      pull_request: (.value | tests_event("pull_request")),
      merge_group: (.value | tests_event("merge_group"))}]
| {selected_by: (map(select(.classed and (.outputs | length) == 1) | {key: .job, value: .outputs[0]}) | from_entries),
   pull_request_only: [.[] | select(.classed and (.outputs | length) == 1 and .pull_request) | .job],
   merge_group_only: [.[] | select(.classed and (.outputs | length) == 1 and .merge_group) | .job],
   always_run: [.[] | select(.classed and (.outputs | length) == 0) | .job],
   unclassified: (map(select(.classed | not) | {key: .job, value: .outputs}) | from_entries)}

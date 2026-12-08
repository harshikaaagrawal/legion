#!/usr/bin/env bash
# Sourced by cancel-started-act.test.sh for its `workflow:` rows: starts_on, act_steps and run_step,
# which find the one step of a workflow file whose `run:` calls cancel-started-act.sh and run it as
# GitHub's runner runs it. They read the harness's work and repo_root and call test-lib.sh's check
# and is, and run_step sets the harness's status and out.
#
# Not executable: the harness sources it after its own `set -euo pipefail` and test-lib.sh.
# shellcheck disable=SC2034,SC2154 # work and repo_root are the harness's; status and out are the harness's to read

# starts_on <workflow file> <event>: true when the file's `on:` names the event, as a word, in a
# list or as a key.
starts_on() {
  yq -o=json '.on' "$1" | jq -r --arg event "$2" '
    if type == "string" then . == $event
    elif type == "array" then index($event) != null
    elif type == "object" then has($event)
    else false end'
}

# act_steps <workflow file>: the steps of the file whose `run:` calls cancel-started-act.sh, a
# JSON array, found by the `run:` and not by a job's name, so a step that moves to another job is
# still found. Each step's `shell` is the one GitHub runs it under: its own, else its job's
# `defaults.run.shell`, else the workflow's, else null.
act_steps() {
  yq -o=json '.' "$1" | jq -c '
    (.defaults.run.shell // null) as $workflow_shell
    | [.jobs[]
       | (.defaults.run.shell // $workflow_shell) as $job_shell
       | (.steps // [])[]
       | select((.run // "") | test("cancel-started-act[.]sh"))
       | .shell = (.shell // $job_shell)]'
}

# run_step <workflow file> <event> <NAME=value>...: the one step act_steps finds, run as GitHub's
# runner runs it, from the root of the checkout, with its log in `out` and its exit status in
# `status` (`not run` when the row could not run it). A GITHUB_* NAME is a variable the runner
# sets, and gives its `${{ github.<name> }}` expression the same value (GITHUB_REF_NAME gives
# `github.ref_name`); a `github.<name>` NAME gives that expression alone; `github.token` is
# `stand-in-token`. The step's `env:` is set with each expression replaced by its value, and the
# runner's variables after it, since a step cannot override a GITHUB_* variable (docs.github.com,
# "Store information in variables"). The environment holds nothing else but PATH, with the
# stand-ins first, TMPDIR, and HOME, which is the work directory, so no git configuration of the
# host is read. Its `run:` is written to a file and run as GitHub runs a step that names no shell,
# `bash -e <file>`, or one that names bash, `bash --noprofile --norc -eo pipefail <file>`
# (docs.github.com, "Workflow syntax for GitHub Actions", the default shell table). A workflow
# that does not start on the event, or holds no such step or more than one, fails a check that
# names the file; a step whose env: holds an expression with no value, or that names another
# shell, fails a check that names it.
run_step() {
  local file=$1 event=$2 setting name steps found env_text unresolved shell
  local values='{"github.token": "stand-in-token"}'
  local -a runner=() step_env=() shell_command=() base=()
  shift 2
  status='not run' out=''
  for setting in "$@"; do
    name=${setting%%=*}
    case $name in
      GITHUB_*)
        runner+=("$setting")
        name=${name#GITHUB_}
        name=github.${name,,}
        ;;
    esac
    values=$(jq -c --arg name "$name" --arg value "${setting#*=}" '.[$name] = $value' <<<"$values")
  done
  check "$file starts a run on $event" "$(starts_on "$file" "$event")"
  steps=$(act_steps "$file") || steps='[]'
  found=$(jq length <<<"$steps")
  check "$file holds one step whose run: calls cancel-started-act.sh (it holds $found)" "$(is "$found" 1)"
  [ "$found" = 1 ] || return 0
  env_text=$(jq -r --argjson values "$values" '.[0].env // {} | to_entries[]
    | "\(.key)=\(.value | tostring
        | gsub("[$][{][{] *(?<e>[A-Za-z0-9_.-]+) *[}][}]"; $values[.e] // "${{ \(.e) }}"))"' <<<"$steps")
  [ -z "$env_text" ] || mapfile -t step_env <<<"$env_text"
  unresolved=$(grep -F '${{' <<<"$env_text" | paste -sd ' ' - || true)
  if [ -n "$unresolved" ]; then
    check "each \${{ }} expression of the step's env: has a value, but these have none: $unresolved" false
    return 0
  fi
  shell=$(jq -r '.[0].shell // ""' <<<"$steps")
  case $shell in
    '') shell_command=(bash -e) ;;
    bash) shell_command=(bash --noprofile --norc -eo pipefail) ;;
    *)
      check "the step runs under bash, but it names shell: $shell" false
      return 0
      ;;
  esac
  jq -r '.[0].run' <<<"$steps" > "$work/step.sh"
  base=(PATH="$work/bin:$PATH" HOME="$work")
  [ -z "${TMPDIR:-}" ] || base+=(TMPDIR="$TMPDIR")
  set +e
  (cd "$repo_root" && env -i "${base[@]}" "${step_env[@]}" "${runner[@]}" \
    timeout 60 "${shell_command[@]}" "$work/step.sh") > "$work/out" 2>&1
  status=$?
  set -e
  out=$(cat "$work/out")
}

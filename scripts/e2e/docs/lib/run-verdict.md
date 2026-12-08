# lib/run-verdict.sh

A proof's last line, and the mark it rests on: the one rule for every script here whose `EXIT` trap prints PASS.
Sourced by each of them, never run.
Every other `EXIT` trap here that prints a verdict prints FAIL only, from a mark of its own, and its script does not source the lib.
[`lib/live-daemon-proof.sh`](./live-daemon-proof.md#liblive-daemon-proofsh) and [`lib/two-builds.sh`](./two-builds.md#libtwo-buildssh) source it for the proofs that make their runs, and `burstable-kind.sh`, `controller-sweep-kind.sh`, `share-volumes-kind.sh`, `shared-clone-kind.sh`, `cache-remake-kind.sh`, `issue-pod-start-kind.sh`, `dispatch-claimant-delivery.sh`, `dispatch-served-addresses.sh`, `verification-results.sh`, `plan-pointer-drive.sh`, `dispatch-session-settings.sh`, `clean-session-stop-tmux.sh`, `envoy-session-states.sh`, `hook-prompt-two-builds.sh` and `tar-pin.sh` source it themselves.

```sh
. "$root/scripts/e2e/lib/run-verdict.sh"     # sourced, never run
cleanup() {
  local status=$?
  …                                          # the teardown
  run_verdict "$status" "<label>: PASS in …" "<label>: FAIL at $check after …"
}
trap cleanup EXIT
…                                            # the checks
run_end                                      # the statement after the last check
```

bash runs the `EXIT` trap of a shell that a signal ends (a closed pane's `HUP`, a Ctrl-C's `INT` or `timeout`'s `TERM`, none of them trapped) with `$?` at the status of the last command it finished, which is often 0.
A trap that reads the status alone then prints PASS for a run that never reached its last check.
So a run passes only when it also reached its end:
the script calls `run_end` as the statement after its last check, nothing else sets the mark, and nothing but the shell's end runs after it.
Past each `fi` of an `if` around it and each `else` branch, which does not run after it, the next line of code is none, the `)` that ends the subshell it runs in, or an `exit 0`.
Or it is the closing brace of a function, and then every call of that function, in the script and in each script that sources it, stands alone on its line and is held to the same rule in its own shell, as `live_daemon_proof` and `busy-relaunch-delivery.sh`'s `negative_control` are.
A run a signal ends never reaches that statement, so the mark alone keeps it from passing.

The lib sets no signal trap, and a script needs none for this rule.
bash runs a trapped signal's handler only once the foreground command returns, and a proof runs its driver in the foreground for up to an hour, so a trap would make a killed proof wait for its driver:
measured in a Legion pod, a `TERM` trap held a shell's exit for 6069 ms behind a 6 s `sleep`, against 1217 ms with no trap.
`dispatch-claimant-delivery.sh`, `dispatch-served-addresses.sh`, `verification-results.sh`, `plan-pointer-drive.sh`, `clean-session-stop-tmux.sh`, `envoy-session-states.sh`, `dispatch-session-settings.sh` and [`lib/two-builds.sh`](./two-builds.md#libtwo-buildssh) trap `INT` and `TERM` for their own teardown, and pass the signal's status (130, 143) to `run_verdict`:
`dispatch-session-settings.sh` traps each to an `exit` with that status, which its `EXIT` trap reads, and the other seven trap each to their teardown with it.
A `HUP`, which none of them traps, reaches their `EXIT` trap as status 0 and reads FAIL by the mark.
`dispatch-session-settings.sh` starts each process it stops in a process group of its own, so in an issue pod those stops hang up none of its callers ([its section](../dispatch-session-settings.md#dispatch-session-settingssh)).
Its `EXIT` trap ignores `HUP` once it starts, so a second signal does not cut its cleanup or its verdict short.

Each item below names a function, then what it does.

- `run_end`

  marks the run as having reached its end

- `run_passed STATUS`

  answers 0 when STATUS is 0 and the run reached its end: the one rule the two below read

- `run_status STATUS`

  prints STATUS, or 1 for a status of 0 the run did not reach its end with, for a teardown that keeps evidence for a failure ([`lib/kind-sandbox.sh`](./kind-sandbox.md#libkind-sandboxsh)'s `kind_sandbox_teardown`, `share-volumes-kind.sh`'s `release_shares`), so a killed run keeps its evidence too

- `run_verdict STATUS PASSED FAILED`

  the `EXIT` trap's last command: prints PASSED on stdout and exits 0 for a run that passed;
  prints `the run stopped before its end, by a signal or an exit of its own: its status 0 is no pass`, then FAILED, on stderr and exits 1 for a status of 0 with no mark;
  prints FAILED on stderr and exits with STATUS otherwise.
  A shell a signal ended keeps that signal's status (129, 130, 143) whatever the trap exits with:
  bash ends it with the signal once the trap returns

The mark is the shell's own variable.
A subshell starts with the value the shell had when it forked, so a run made in a subshell (`lib/live-daemon-proof.sh`'s, inside `approved-version-news.sh` and `busy-relaunch-delivery.sh`'s negative control) sets its own mark, and the script around it calls its own `run_end`.

`lib/run-verdict.test.ts` drives the real lib with a fixture proof killed by `TERM`, `INT` and `HUP` between its checks, killed in its setup, ended by an `exit 0` of its own, and run to its end, and only the last prints PASS.
It also holds every script here to the rule: no `EXIT` trap prints PASS but through `run_verdict`, a script whose trap does reaches a `run_end`, and each `run_end` stands where nothing but the shell's end follows it, read as above.
A `run_end` put last in `controller-sweep-kind.sh`'s `left()`, which the script calls after the sweep's driver and again after the negative control's, fails that row at both calls, since more of the script runs after each.
A call of `busy-relaunch-delivery.sh`'s `negative_control` with `&& note x` after it on its line fails it too, since `note x` runs after the call.
A one-line `if …; then …; fi` in an `else` branch, with more after its `fi` or not, closes its own `if`, and so does a `fi` before a comment, so the line after the outer `fi` is still read.
`lib/live-daemon-proof.test.ts` and `lib/approved-version-news-runs.test.ts` drive the real `live_daemon_proof` and the real `approved-version-news.sh --part one` over stand-ins of `go`, the `nats-server`, `python3` and the driver (`lib/live-daemon-proof-fixture.ts`), killed in their setup and in their driver by a signal to the whole process group, and run to their end.
`lib/approved-version-news-runs.test.ts` drives the script's run of both parts over the same stand-ins too, from a scratch checkout whose first commit is its base and whose next commit adds a news mark.
It also drives the script, both parts and `--control`, from a branch merged forward past main's commit that adds the marks, where the base is that commit's parent and the merge base of `HEAD` and `origin/main` carries the marks, and from histories with no base, which the script refuses.

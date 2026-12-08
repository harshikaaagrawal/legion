# lib/process-tree.sh

How a live proof knows a process it started: by the pid it had when it started, read from what started it, and by the program the kernel records it runs (`/proc/<pid>/exe`), never by a walk of the machine's `/proc` for its name, its command line or its working directory.
On a devbox at load 469 one such walk of 29,613 entries took 504 s; every other Oh My Pi there runs under the same name, its own daemon broker child among them; an `omp_invocation`, a wrapper or `exec -a` gives `argv[0]` any name;
and an entry read through `tr | grep -q` under `pipefail` reads as absent whenever grep stops before tr has written the rest, which missed 2 to 4 reads in 100 of a devbox's own environment and every read of one with a mebibyte after the variable.
[`lib/rig.sh`](./rig.md#librigsh) and [`lib/live-rig.sh`](./live-rig.md#liblive-rigsh) source it, [`lib/leftovers.sh`](./leftovers.md#libleftoverssh) sources it when no script has, and `packages/dispatch/e2e/acceptance/replace-blocks.sh` sources it on its own.
It needs nothing of its caller's.
Its walks of every process (`procs_naming`) read `${proc_root:-/proc}` ([`lib/proc-root.ts`](./proc-root.md#libproc-rootts)) and hand the entries to `grep` through `xargs` in calls that fit ARG_MAX, and [`lib/rig.sh`](./rig.md#librigsh)'s `listening_holders` and [`lib/leftovers.sh`](./leftovers.md#libleftoverssh)'s `refuse_leftovers` hand them to `find` on stdin (`-files0-from -`), which needs GNU findutils 4.9 or later: on an older `find` (4.8, Ubuntu 22.04's) both always exit 2.
Both read their `find`'s stderr with `proc_walk_complaint ERRFILE PROC`, which prints its first line that is neither an entry of PROC this user may not read nor one whose process ended during the walk, and fails when there is none.
A walk or a read that cannot see the processes it reads says why and fails with 2, never reads as none: a proc root that lists no process, an `xargs` or a `find` a signal ended, an unreadable `/proc/net/tcp`, and a Linux `/proc` with no `self` (an empty tmpfs mounted there, `proc_unreadable`), where `proc_children`, `proc_descendants`, `stop_tree`, `kill_frozen`, `kill_held` and the sweep fail with 2.
Each walk's substitution exits with its reader's own status by name (`|| exit "$?"`): inside an `EXIT` trap a bare `exit` exits with the status from before the trap, so there a bare one gave the run's status for the reader's, and after `exit 1` the sweep stopped no process, while after `exit 0` a reader a signal ended read as a whole walk.

```sh
. "$root/scripts/e2e/lib/process-tree.sh"     # sourced, never run
```

- `proc_parent PID`, `proc_group PID`, `proc_children PID`

  print PID's parent, its process group, and each of its children, one a line, from that process's own `/proc/PID/stat` (read whole and past its last `) `, since a command name may hold both and a newline) and every thread's `/proc/PID/task/*/children`.
  None reads every process of the machine, as procps-ng's `ps -p` and `pgrep -P` do: one `ps -o args= -p PID` opened `/proc/<pid>/stat` 12,564 times at about 13,000 processes.
  Each prints nothing, and succeeds, for a process that is gone, so a caller under `set -e` may assign its answer bare; a host with no `/proc` asks `ps` and `pgrep`, and `lib/process-tree.test.ts` holds the `ps` path to the same answers.
  [`signalable`](#libprocess-treesh), `stop_tree` (below), `stop_pid` (below), the skill-scenario rig's `stop_env_processes` and `replace-blocks.sh` (`proc_group`, for its own shell's group and its Dispatch instance's) use them.
  `proc_children` asks `pgrep` as well where a process's `task/<tid>/children` file is missing (a kernel built without `CONFIG_PROC_CHILDREN`), so `stop_tree` never leaves the children of such a process running, and fails with 2 on a `pgrep` that exits above 1 and on a `/proc` that cannot be read

- `proc_start PID`

  prints PID's start time, field 22 of `/proc/PID/stat`, which the kernel sets at the fork and exec keeps, and nothing for a process that is gone, a zombie included:
  a pid and its start name one process even once the kernel has given the pid to another

- `record_start PID`, `record_pid_file FILE VAR`, `stop_pid PID`, `signal_group PID SIGNAL`

  `record_start` records PID's start time in `started_at`, read where the run learns the pid (right after its `&`, or from its own pid file), and fails for a pid with no live process.
  `record_pid_file` reads the pid and start a process wrote of itself before it ran (`record_pid_sh`) into VAR and `started_at`, so a read made late, in a cleanup after the process ended, still holds the pid to that process's start; the broker walkthrough rig reads its helper's pid with it.
  `stop_pid` sends TERM, then KILL after 10 s, and `signal_group` sends SIGNAL to the group PID leads, each through `freeze_if` held to that recorded start, so a pid whose process ended and passed to another since gets no signal; a pid with no recorded start is named and left alone, and one recorded `gone`, whose process ended before its start was read, is left alone with no word.
  A leader that has gone takes its group's signal with it: a `signal_group` after `stop_pid` of the same leader sends nothing.
  The Envoy session-states `stop_agent` reads its agent's descendants while the agent is held stopped and ends each that outlives the TERM by its start (`kill_held`), since Claude Code's mid-run stop is followed by a `--resume` of the same session id; otherwise a member that outlived its leader is the run's sweep's (`stop_marked_processes`), which the Envoy session-states and clean-session-stop cleanups run.
  `lib/unread-proc.test.ts` holds `stop_pid` and `signal_group` with a start that is not the process's own where the host has perl, since `ownGroup`'s perl starts that process; a host without perl skips that row by name outside CI and fails it by name under `GITHUB_ACTIONS`.
  It also holds them with a pid recorded `gone`, `stop_agent` with a member that ignores TERM, and, where `sudo -n` can make a pid namespace whose `pid_max` is 2400, `stop_pid` with a daemon that ended and a stranger that took its pid.
  That row runs only on Linux 6.14 or later, where a pid namespace's `pid_max` is its own: on an older kernel the write would set the host's, so there it is skipped by that name outside CI and failed by name under `GITHUB_ACTIONS`; and the row fails if the host's `pid_max` ever moves across it, naming the value it read, the restore's exit status and stderr, and the value it reads after the restore

- `signalable PID`

  is whether PID can name one process the run started, refusing with a printed line 0 however spelled, 1, a negative or non-numeric value, the calling shell and its process group's leader

- `stop_tree PID [PARENT]`, `proc_descendants PID [START]`, `kill_frozen PID`, `kill_held DIR NAME…`

  `stop_tree` stops a background loop with every process under it:
  it freezes the loop, stops each child the same way, then kills the loop, so the `kubectl`, `jq` or `sleep` the loop was waiting on goes with it.
  It signals a pid only while its parent is PARENT (default the calling shell), so a pid the watcher left and another process reused is never hit, and refuses the same pids `stop_pid` does:
  `kill -STOP 0` would freeze the whole driver and a later `kill -KILL 0` end it.
  It and the refusal read only the `/proc` entries of the processes they ask about (`proc_parent`, `proc_group` and `proc_children`), never every process of the machine as `ps -p` and `pgrep -P` do.
  `proc_descendants` prints `PID START` for every process below PID, each parent held to its process and not to its pid: with START, the parent's start must read START before its children are read and again after each child's parent check, and each child, taken only while its parent is that pid and its start reads the same before and after the check, has its own children walked held to its start; so a stranger that took a reaped pid under a running parent, and the stranger's children, are left out.
  `kill_frozen` ends a process a caller has stopped and held to its start and its mark (`freeze_if … STOP`) with every process under it, each child through `stop_tree` held to it as the parent, without reading its own parent again: a parent that exits after the freeze cannot leave it stopped and alive.
  `kill_held` reads `PID START` lines on stdin and ends each through `freeze_if … STOP` and `kill_frozen` while it is still that process and still carries one of the NAMEs under DIR.
  The run's sweep and the skill-scenario rig's `stop_env_processes` end their walks' processes with it, the one copy of that loop

- `incarnation_pid INCARNATION`

  prints the pid of a tmux claim's locator incarnation `<pid>:<start ticks>` while that pid is still the process that started at those ticks, and refuses a malformed incarnation, an ended process and a reused pid.
  Every rig that reads a pane from a claim's locator reads it through this, never through the pid before the colon alone

- `freeze_if PID START SIGNAL [CHECK…]`

  reads PID's start and runs `CHECK… PID` before it sends anything, and sends nothing to a pid that fails either; then it stops PID, reads both again, sends SIGNAL, and thaws it after any signal but KILL and STOP.
  On a mismatch at the second read it thaws PID only when its own SIGSTOP stopped it: a process that was stopped already stays stopped.
  A stopped process cannot end and hand its pid to another between the check and the signal

- `env_of PID NAME`, `env_has PID NAME`, `process_args PID ARRAY`

  read PID's environment or command line whole, in the calling shell, with no pipe between the read and the check: `env_of` prints every value of NAME, `env_has` is 0 when NAME is there, 1 when it is not and 2 when the environment cannot be read, so an absence holds only on 1.
  Each reader of an environment turns xtrace off for itself, so a run under `bash -x` writes no value of it into its transcript

- `environ_laid_out PID`

  succeeds once PID's environment holds a variable.
  Linux names the program an exec starts in `/proc/<pid>/exe` before it lays out that program's arguments and environment: the command line reads empty until the environment's bounds are first set, and the environment until its end is, so `env_of` and `env_has` answer 2 there for a process that will run with a full environment.
  It fails, too, for a process that has gone and for one started with an empty environment

- `names_dir DIR NAME… PID`, `procs_naming DIR NAME…`

  are whether PID's environment gives one of the NAMEs the value DIR or a path under it, and `PID START` for every process whose environment does, read from every process of the machine (one `grep` per `xargs` batch, then each match read whole), failing with 2 when the walk could not read the machine.
  Both refuse an empty DIR with 2: `NAME=` followed by any absolute path would match it

- `marked_processes DIR`, `stop_marked_processes DIR`

  are a stage proof's run's own processes and its sweep: each process that carries `LEGION_E2E_RUN=DIR`, which the run exports after its transcript starts, or the `XDG_CONFIG_HOME` under DIR that a daemon pane carries, its environment built from the daemon's allow-list (`paneEnvAllowList`, `packages/daemon/internal/runtime/tmux/environment.go`).
  `marked_processes` refuses an empty DIR and a run that has not marked itself.
  `stop_marked_processes` stops each through `freeze_if`, so a pid that passed to another process since gets no signal, and then ends it with everything under it (`kill_frozen`), so a child that cleared its environment goes with it.
  Every stage proof's sweep is this one, and a start that clears its environment (`env -i`) names `LEGION_E2E_RUN` itself.
  A fork of the driver that execs nothing, a background subshell or function such as a `pane_watcher`, carries the driver's environment from the driver's own exec, without the mark, so no sweep sees it: each is stopped by the pid it had when it started (the list is in `run_marks`'s comment)

- `proc_describe PID…`

  prints one line for each PID that runs, with its parent, process group, session, start time (from `/proc/stat`'s `btime`) and command line, the fields of `ps -o pid,ppid,pgid,sid,lstart,args -p`, and nothing for one that has ended.
  The live rig's teardown names each process a run left with it (`live_rig_leftovers`, [`lib/live-rig.sh`](./live-rig.md#liblive-rigsh))

- `record_pid_sh`

  the POSIX sh a tmux pane's command runs as `sh -c "$record_pid_sh" record-pid FILE COMMAND…`:
  it writes its own pid and start time to FILE through a rename and execs COMMAND, so FILE names COMMAND's own process.

- `recorded_pid FILE EXE`

  prints the pid FILE names while that very process runs EXE (its `/proc/<pid>/exe`): it fails before FILE is written, once the process has ended, and for a pid the kernel has since given to another process, of EXE or not, whose start time is not the one FILE holds

- `launched PID EXE…`

  prints the one process below PID that runs one of the EXEs, going below no process that does: below a pane, the agent past its `sh -c`, its `legion worker-shim` and the `mise x` that execs, whatever helper the shim runs beside it (agent-secrets' keygen and renew).
  It refuses none and more than one, naming them, and on none it names each process it passed and the program it runs.
  The Claude Code backend and the clean-session-stop proofs find their agents with it

- `child_of PID`

  prints PID's one child, refusing none and more than one

- `child_running PID EXE`

  prints the one child of PID itself that runs EXE, refusing none and more than one:
  a pane's `legion worker-shim` is its process's child that runs the run's legion, and a Claude Code pane's `legion claude-bridge` is that shim's.
  The Claude Code backend proof reads a pane's backend this way before it looks for the agent, so an Oh My Pi that Claude Code runs as a tool is never taken for the agent.
  It takes Claude Code as the bridge's one child once that child runs the program the run's `claude` ends in (its own path when it is the program itself, else the first `claude` on PATH that is, which a devbox's dotfiles wrapper hands the call to), never while it is the bridge's own fork or the interpreter of any wrapper on the way

- `native_program FILE`

  prints FILE's real path, and refuses a script (`#!`) and a mise shim: a script's process runs its interpreter and a mise shim execs the version mise picks, so no process runs either by the kernel's record.
  `launched`, `child_running` and `omp_program` take their programs through it.
  The clean-session-stop proof refuses an Oh My Pi named in `LEGION_E2E_OMP_PATH` that is either, and with it unset takes the first `omp` on PATH that is neither, as a devbox's own omp wrapper takes the first `omp` on PATH that is no wrapper

- `first_native NAME`

  prints the first `NAME` on PATH that `native_program` takes, each `type -ap` line a whole path, spaces and all, and fails naming each candidate it passed.
  The clean-session-stop proof's default Oh My Pi and the Claude Code backend proof's Claude Code for a wrapper `claude` are found with it

- `omp_program PIN`

  prints the program a Legion process this shell starts runs for `omp_invocation: mise x PIN -- omp`: `LEGION_OMP_PATH`'s real path when it is set, since it outranks the invocation, and PIN's own `bin/omp` otherwise

`lib/process-tree.test.ts` (`bun test scripts/e2e/lib`) runs each against processes it starts, under an `ERR` trap that prints:
the pid file names the process the command execs into and nothing once it ends; a pid running another program, and one of the same program with another start time, are refused;
`launched` finds a program below `bash` and `sh -c`, and beside a helper child of its parent, which `child_of` refuses as two children, and refuses two matches, none, and a tree where only another program runs;
and the processes of the rows that start a line or a helper are gone when they end;
and `first_native` takes the first program itself on PATH, in a directory whose name holds a space, past a script and a mise shim.
Its process-scan rows put a `ps`, `pgrep` and `pkill` on `PATH` that log each call and run nothing: `signalable` refuses the calling shell and, asked from a child shell that does not lead its group, that group's leader, `stop_tree` leaves a process whose parent is not the one it is given and then ends a parent and its two children, `proc_describe` prints nothing for a pid that runs nothing, and none of them starts any of the three.
Where `strace` is on the host, a traced row holds that they open no other process's `/proc` entry, list no directory but the asked processes' `task` directories, and read no other `/proc` file than `/proc/stat` and bash's own `/proc/self/maps`; against the helpers before them each row fails.
`lib/claude-backend-guards.test.ts` finds a pane's Claude Code under its bridge when its path holds a space and when it runs under another name, which the lookup by `argv[0]` before it did not;
answers nothing while the bridge's child is still the bridge's own fork, the first wrapper of a chain of two (bash) or the second (sh), and then names the program the chain ends in;
and takes a pane's Claude Code for its agent where that Claude Code, under another name, runs an Oh My Pi below itself, an Oh My Pi the lookup before it took for the agent

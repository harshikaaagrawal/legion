# lib/leftovers.sh

A driver that dies with no chance to clean up (SIGKILL, a crashed host) leaves its daemon, listener, agents and containers running.
`refuse_leftovers PREFIX` is how the next run of the same stage notices:
`claude-backend-tmux.sh` (`legion-e2ecc`) runs it before it starts anything.

```sh
. "$root/scripts/e2e/lib/leftovers.sh"     # sourced, never run
refuse_leftovers legion-e2ecc
```

Everything a run starts carries its driver's pid:
each container is named `<prefix>-<role>-<pid>`, and every process of the run holds its work directory, `/tmp/<prefix>.<pid>.<random>`, in its argv, its working directory (an agent) or its environment (a bridge handed the run's state directories).
The check fails, through the caller's `fail`, naming each container and process whose driver is no longer alive and the command that removes it (`docker rm -f -v <name>`, `kill <pid>`).
It lists containers only where `docker` is on `PATH`: a host with none, such as a Legion issue pod, has no container to leave, and its missing `docker` would otherwise fail inside the listing's process substitution, where a caller's `ERR` trap (`set -E`) prints a `FAIL` line.
A driver counts as alive only while its pid is a live, non-zombie process that started no later than the container or process it would own, since pids are reused.
Only processes in the caller's own pid namespace are read, since a pid means nothing across namespaces (an agent box's run is its own).
What a live run started is left alone, so two lanes may run at once.
It reads `${proc_root:-/proc}` (a test points `proc_root` at a proc root of its own, [`lib/proc-root.ts`](./proc-root.md#libproc-rootts)), each process's command line and environment in the shell itself and the working directories of the processes neither names a run in through one `find`, so it starts no program for each process.
A proc root that lists no process, and a `find` that failed, that a signal ended or that is too old for `-files0-from`, are reported through `fail`, naming them, with 2, also from an `EXIT` trap after `exit 0`; a working directory of another user's process, or of one that ended during the walk, is no complaint ([`proc_walk_complaint`](./process-tree.md#libprocess-treesh)).
`lib/leftovers.test.ts` holds each, and the reading of each of the three places a process names its run

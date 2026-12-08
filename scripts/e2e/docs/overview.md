# Overview

Each script here runs real binaries built from the checkout against real dependencies on this box and fails loudly on the first step that does not hold.
Some are a stage's gate for the Go coordinator
— unit tests do not gate a stage, these do; others prove one capability end to end against the world it will run in.
A later stage's script lands beside these;
`lib/` holds what the stage scripts share:
standalone helpers they run, and the files they source, which `shellcheck` follows from this directory through `scripts/e2e/.shellcheckrc`:

- [`lib/rig.sh`](./lib/rig.md#librigsh)

- [`lib/process-tree.sh`](./lib/process-tree.md#libprocess-treesh)

- [`lib/workflow.sh`](./lib/workflow.md#libworkflowsh)

- [`lib/github-apps.sh`](./lib/github-apps.md#libgithub-appssh)

- [`lib/claude-transcript.sh`](./lib/claude-transcript.md#libclaude-transcriptsh)

- [`lib/kind-sandbox.sh`](./lib/kind-sandbox.md#libkind-sandboxsh)

- [`lib/omp-home.sh`](./lib/omp-home.md#libomp-homesh)

This file uses semantic line breaks: one sentence per line, and a long sentence may break after a clause.
A blank line separates list items.
Add a new item next to the item it belongs with, never at the end of a list unless it belongs there, so two pull requests that add items or change different sentences do not conflict.
A new script's section, and its item in the index list of [`README.md`](../README.md), go next to the script it is most like, never after the last script or before the first `lib/` section unless that is where it belongs.
[`bun scripts/semantic-line-breaks.ts scripts/e2e/README.md`](../README.md#the-layout-command) checks the layout, and `--write` fixes it.

Every `docker run` in these scripts sets a CPU and a memory limit inline, and its container is removed when the run ends (an `EXIT` trap's `docker rm -f -v`, or `--rm`):
the proofs run on a shared devbox, where an unbounded container takes cores and memory from every other run there.
What an earlier run left stays for [`lib/leftovers.sh`](./lib/leftovers.md#libleftoverssh) to name to the operator.
Every scratch Postgres keeps its data directory on `tmpfs`, so no run leaves a volume behind, and tmpfs is charged to the container's memory.
Every scratch Postgres gets `--cpus 2 --memory 2g`.
NATS gets `--cpus 1` `--memory 512m`, enough for one run's JetStream streams.
A kind proof's containers on the kind network get `--cpus 2 --memory 2g`:
each runs one static binary from the work directory, a Go test driver that runs the daemon against the cluster or, in `share-volumes-kind.sh`'s probe, `legion probe-boot`.
The one exception is kind's node container, which `kind create cluster` starts ([`lib/kind-sandbox.sh`](./lib/kind-sandbox.md#libkind-sandboxsh)):
it has no limit, because the kubelet inside it reads the host's capacity, not a cgroup cap.
`burstable-kind.sh`'s pods declare memory limits of 8 Gi and 32 Gi, which the kubelet admits against the host's memory;
a smaller cap on the node lets the kernel kill pod processes below their own limits, and the kubelet does not see why.

Every `legion.yaml` a proof writes for a Go daemon sets `worker_wakes_per_minute: 0`, which turns the daemon's wake pacing off (INFRA-976).
A proof starts roles and waits on bounded times, and at the default of 8 wakes a minute every wake after the first would spend those waits queueing for its turn.
The three kind proofs write no such file: the Go live tests they drive write theirs, and each launches through the Sandbox runtime itself, where no wake is paced.

Every stage proof marks each process it starts with `LEGION_E2E_RUN=$work` once its transcript runs, and its teardown and its checks that no process remains take only the processes that carry the mark ([`lib/process-tree.sh`](./lib/process-tree.md#libprocess-treesh)'s `marked_processes`):
a person's shell or `tail -f` working under the run's directory is never signalled or waited on.
A host that runs them needs GNU findutils 4.9 or later (`find -files0-from`, which Ubuntu 24.04 ships and 22.04's 4.8 does not): with an older `find` the port-holder read (`listening_holders`) and the leftovers check (`refuse_leftovers`) exit 2 at every call.

Each item in [the script documents](./) names a script, then what it proves.

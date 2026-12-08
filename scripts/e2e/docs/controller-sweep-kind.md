# controller-sweep-kind.sh

- `controller-sweep-kind.sh`

  on a throwaway kind cluster with Agent Sandbox v1.0.3 and gVisor, the project controller Legion's own loader, `sandboxOptions` and boot's Sandbox runtime factory launch from a `controller: daemon` `legion.yaml` over a real Postgres store keeps its Sandbox and volume through five orphan sweeps at grace 0 told claims read before its launch, because the store holds its claim unretired, and loses both to the first sweep once the claim is retired;
  the same launch and sweep on a driver whose sweep reads no claim (the sweep before the fix) deletes the launched controller's Sandbox

```sh
LEGION_E2E_IMAGE=<worker image@sha256> bash scripts/e2e/controller-sweep-kind.sh     # → "controller sweep kind e2e: PASS in <n>s", exit 0
```

Runs on an amd64 (x86_64) Linux host only, with the tools `burstable-kind.sh` needs;
its cluster is [`lib/kind-sandbox.sh`](./lib/kind-sandbox.md#libkind-sandboxsh)'s, `legion-controller-sweep-<pid>`, deleted on any exit with the Postgres container the run starts beside it on the kind network.

| check | what it holds |
| :--- | :--- |
| `drivers` | two static test binaries of `TestTheControllerOrphanSweepLive` (`internal/daemon/controller_sweep_live_test.go`, `-tags e2e`): the checkout's, and the negative control's, built from a scratch copy of the checkout whose `controllerOwned` answers false before it reads the store, so its sweep judges the controller's Sandbox by the known set alone |
| `cluster`, `agent-sandbox`, `gvisor` | as `burstable-kind.sh`'s, through the lib |
| `image` | the worker image, pulled into the node's containerd by digest |
| `store` | the CI's pinned pgvector Postgres on the kind network, migrated by the driver |
| `sweep` | the checkout's driver, in a container on the kind network, reads the claims, stores the controller's claim `launching`, and launches the controller through the runtime's `Spawn` (`controller-launch`: its Sandbox, its `gvisor` pod and its volume claim on the API server); five `ReconcileOrphans` at grace 0 told the claims read before the launch each leave the Sandbox, its uid unchanged and not terminating, and its volume claim (`sweep-keeps-launched-controller`); with the claim stored `retired`, a sweep deletes the Sandbox, and the API server holds neither it nor its volume claim (`retired-controller-swept`); the driver must exit 0 and print `TestTheControllerOrphanSweepLive`'s own `--- PASS` line ([`lib/go-tests-passed.sh`](./lib/go-tests-passed.md#libgo-tests-passedsh)), read from `driver-kept.log` in the run's work directory, which the run removes, while the transcript keeps the driver's output; the `legion` namespace then holds no Sandbox or volume claim |
| `negative-control` | the negative control's driver, on the same store and cluster, makes the same launch and sweep, and a sweep at grace 0 deletes the Sandbox of the controller whose claim the store holds `launching` (`reverted-sweep-deletes-launched-controller`); the driver must exit 0 and print `TestTheControllerOrphanSweepLive`'s own `--- PASS` line ([`lib/go-tests-passed.sh`](./lib/go-tests-passed.md#libgo-tests-passedsh)), read from `driver-deleted.log` in the run's work directory, which the run removes, while the transcript keeps the driver's output |

What the proof stands in for lies outside the sweep:
the controller's agent is a sleep stub, so nothing dials a model, Dispatch or NATS (their addresses in the file are documentation placeholders);
its App tokens are placeholders;
the driver creates the project's providers Secret before the launch, as `burstable-kind.sh`'s does, since the controller's pod mounts it too;
boot's factory reads the shared public leak check, which the controller's launcher is pushed before its role starts, from the stand-in GitHub `burstable-kind.sh`'s driver serves, with the placeholder App's read token, so no request reaches GitHub (an empty GitHub root there would send that token to api.github.com);
and no record names a repository, so its gh files name no owner.
The claim the supervisor would store is written to the store by the driver, as the supervisor writes it before a launch begins.
The store, the runtime's sweep and launch, Agent Sandbox's controller, its foreground deletion of the volume claim, and gVisor are the real ones.
`controller_sweep_kind_test.go`, untagged, builds the proof's `legion.yaml` through the loader and its runtime through boot's factory and `sandbox.New` on every `go test`, holds the providers Secret to the file's key, and installs the check boot's reader serves from the stand-in GitHub as a pod's launcher installs it, so a contract change that refuses either fails CI, not the next live run; what the cluster holds only the live run sees, as `burstable-kind.sh`'s section says.
`CONTROLLER_SWEEP_EVIDENCE_DIR` (default a fresh `/tmp` directory, kept and printed) keeps the transcript and, on a failure, what the cluster held.

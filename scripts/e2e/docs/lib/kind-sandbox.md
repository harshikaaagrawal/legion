# lib/kind-sandbox.sh

A throwaway kind cluster running Agent Sandbox's controller under gVisor, for a live proof of the Sandbox runtime on an amd64 Linux host.
`burstable-kind.sh`, `controller-sweep-kind.sh`, `share-volumes-kind.sh`, `shared-clone-kind.sh`, `cache-remake-kind.sh` and `issue-pod-start-kind.sh` source it.

```sh
. "$root/scripts/e2e/lib/kind-sandbox.sh"     # sourced, never run
```

The caller defines `note` and `fail`, which exits, and calls `kind_sandbox_teardown` from its `EXIT` trap, with the status [`lib/run-verdict.sh`](./run-verdict.md#librun-verdictsh)'s `run_status` gives the run, so a run a signal ended keeps the cluster's evidence as a failed run does.
`LEGION_E2E_KIND` names the kind binary when it is not on `PATH`.

Each item below names a function, then what it does.

- `kind_sandbox_install_kind WORK`

  downloads kind v0.33.0 into `WORK`, checks it against its sha256 and makes it the kind the lib runs (`kind_bin`), with that release's default node image, `kindest/node:v1.37.0`, as `.github/ci-images.yaml` copies it by digest (`kind_node_image`), which `kind_sandbox_create` then names;
  `shared-clone-kind.sh`, `cache-remake-kind.sh` and `issue-pod-start-kind.sh`, which e2e.yaml runs on a GitHub-hosted runner, call it, and the other kind proofs use the kind on `PATH` and its default node image

- `kind_sandbox_create NAME WORK [VOLUMES]`

  creates the cluster `NAME`, its kubeconfig a file of `WORK` (`kind_kubeconfig`) and its context `kind-NAME` (`kind_context`);
  creates the `legion` namespace and checks kind's `standard` storage class.
  `VOLUMES`, where given, is a host directory that holds the node's local-path volumes, the ones that class makes: a kind `extraMounts` entry puts it at `/var/local-path-provisioner`, where kind's provisioner writes each volume, so a proof whose volumes outgrow the disk of docker's own storage puts them on a disk with room (`issue-pod-start-kind.sh`).
  `kind delete cluster` leaves the volumes' files there, for the caller to remove; without `VOLUMES` the cluster is made with no configuration file, and its volumes are on the node's own disk

- `kind_k ARGS…`

  `kubectl` against that kubeconfig and context alone, so the caller's kubeconfig and its current context are never read

- `kind_sandbox_install_agent_sandbox WORK`

  applies Agent Sandbox v1.0.3's release manifest, pinned by sha256, and waits for its controller's rollout

- `kind_sandbox_install_gvisor WORK`

  installs gVisor's dated release, pinned by sha512, into the node's containerd as the `runsc` handler with a `gvisor` RuntimeClass, and fails unless a `runtimeClassName: gvisor` pod's `dmesg` says `Starting gVisor`.
  The pod's whole log is read before it is matched: kubectl writes a log in several writes, so under the caller's `pipefail` a `grep -q` that exits at its first match lets kubectl die of `SIGPIPE` and fails the check on a log that holds the line

- `kind_sandbox_load_image IMAGE`

  pulls `IMAGE`, which must be named by digest, into the node's containerd, so a pod's start never waits on a registry

- `kind_sandbox_internal_kubeconfig FILE`

  writes the kubeconfig a container on the kind network reads, whose server is the node's address on that network

- `kind_sandbox_on_kind NAME WORK OPTION… -- COMMAND…`

  runs `COMMAND`, a static binary of `WORK`, in a busybox container named `<the cluster>-NAME` on the kind network beside the node, with `--cpus 2 --memory 2g`, `WORK` mounted at its own path, the caller's user and each `docker run` `OPTION`:
  the pods reach the kind network's containers, while a host firewall can drop what they send the host at the network's gateway.
  The container is busybox as `.github/ci-images.yaml` copies it by digest (`kind_busybox`), and the caller's `EXIT` trap removes it by its name;
  `shared-clone-kind.sh`, `cache-remake-kind.sh` and `issue-pod-start-kind.sh` run their launch drivers in it

- `kind_sandbox_worker_image COMMIT`

  prints the worker image of `COMMIT` by digest: the digest the registry gives `ghcr.io/cybermonklabs/legion-worker:sha-<the first 12 hex of COMMIT>`, which `worker-image.yaml` publishes, read with an anonymous pull token that reaches `curl` on its standard input, never on an argv.
  It fails where ghcr.io gives no token, and returns 1, printing nothing, where the registry has no such tag, so the caller fails naming the tag and what publishes it:
  `shared-clone-kind.sh` and `cache-remake-kind.sh` ask it for `HEAD` where `LEGION_E2E_IMAGE` is unset, and `issue-pod-start-kind.sh` for each arm's commit

- `kind_sandbox_teardown STATUS EVIDENCE`

  when `STATUS` is not 0, writes the cluster's pods, the `legion` namespace's Sandboxes, volume claims, events and container logs to `EVIDENCE/cluster-at-failure.txt`; then deletes the cluster.
  It does nothing before `kind_sandbox_create` named a cluster, or once kind lists the cluster as gone;
  a listing that fails says neither, and the cluster is deleted all the same.
  kind's whole cluster list is read before the name is matched, for the reason the gvisor check's log is: kind writes a line per cluster, and a lookup that killed kind before its last line would leave the cluster running as one already gone

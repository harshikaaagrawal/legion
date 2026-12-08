# cache-remake-kind.sh

- `cache-remake-kind.sh`

  on two throwaway kind clusters under gVisor, the restarted daemon updates two issue pods' boot Secrets after their shared cache is remade.
  The head recovers an issue pod that already loops on the old token.
  The base leaves that pod and a second replacement pod on the cache's 401.

```sh
bash scripts/e2e/cache-remake-kind.sh     # → "cache remake kind e2e: PASS in <n>s", exit 0
gh workflow run e2e.yaml --ref <branch> -f script=cache-remake-kind
```

Run it on amd64 Linux with `docker`, `go`, `git`, `kubectl`, `curl`, `jq`, `zstd` and a tar that supports `--zstd`.
The checkout's `HEAD` must be on `cybermonklabs/legion`.
The script installs kind and uses the pinned node image as `shared-clone-kind.sh` does.
The `base` and `head` arms run in that order, each in a separate kind cluster.
Both run the head's worker image by digest, unless `LEGION_E2E_IMAGE` names another image by digest.
The hosted proof is `dispatch_only` because the image is built for the branch's head: before the proof starts, e2e.yaml's `head-worker-image` job waits on a `worker-image.yaml` run dispatched on the branch at that head (dispatching one when none is queued, running or succeeded), which publishes the head's image.

The head driver builds from the checkout.
The base driver builds from the checkout with `go test -overlay`, using merge-base versions of changed non-test files in `internal/runtime/sandbox`.
The script reads the merge-base SHA from GitHub's anonymous compare and fetches it from `origin` only if the checkout lacks it.
The script refuses an empty change list.
A 403 or 429 from the compare ends the run void with exit 2.
Both drivers launch two issues on `octocat/Hello-World` (`master`) once, under `runtimeClassName: gvisor`.
The runtime before the restart uses a one-hour refresh interval, so it never ticks.
The runtime after the restart uses the default one-minute interval and keeps the same worker stream.

| Phase | Check | Event | Head | Base |
| :--- | :--- | :--- | :--- | :--- |
| 1 | `launch` | Launch issue pods A and B, with the first launch making cache C1 | Both pods are Ready and both boot Secrets hold C1's token | Same |
| 1 | `remake` | Delete C1's Sandbox with foreground propagation, wait for it and its token Secret to disappear, and make C2 | C2 is Ready and has a new Sandbox UID and a different token | Same |
| 1 | `stuck-a` | Delete A's pod so Agent Sandbox replaces it without a launch | Within 8 minutes the new pod has the same Sandbox owner and two distinct `workspace-init` exits of 3 with the cache's 401 line | Same |
| 2 | `restart` | Cancel the first runtime, start the second, and sample both boot Secrets every 5 seconds through `secret-b` | No sample finds an empty cache token | Same |
| 2 | `recover-a` | Watch the same replacement pod for 15 minutes from the restart. | `workspace-init` exits 0 on that UID within the wait. | It never exits 0 during the wait, and its latest termination logs the 401. |
| 2 | `secret-b` | Check B's boot Secret against the three-minute deadline from the restart. | B holds C2's token by the deadline. | B still holds C1's token at the deadline. |
| 2 | `pod-b` | Delete B's pod so Agent Sandbox replaces it without a launch | The replacement exits `workspace-init` with 0 and no restart | It exits `workspace-init` with 3 and the 401 line within 8 minutes, with no exit 0 during that window |
| 2 | `log` | Read the second runtime's output. | One cache token refresh line for A and one for B, both naming the cache Sandbox and dated after the restart. | No cache token refresh line. |
| | `verdict` | Print both arms' commits and shared image, and the base's two 401 observations. | `ARM head ... pass` | `ARM base ... 401` |

The proof prints token comparisons, not token values.
The untagged test in `internal/daemon/cache_remake_kind_test.go` checks the configuration and the one-hour `GitHubRefreshInterval` override without a cluster.
`CACHE_REMAKE_EVIDENCE_DIR` defaults to a fresh `/tmp` directory.
It keeps the transcript, each arm's `legion.yaml` and driver log, and cluster diagnostics on failure.

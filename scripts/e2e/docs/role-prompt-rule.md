# role-prompt-rule.sh

- `role-prompt-rule.sh`

  a role process is launched with the role prompt the daemon composed for its role, driven through the whole daemon `legion start` boots, over a PostgreSQL the caller names and a `nats-server` of the run's own, with three real `omp --mode rpc` panes under the real `legion worker-shim`, each answered by a model stand-in of the driver's own:
  one tree with one child is seeded, so the daemon starts three roles, its root architect and its planner and the architect of the child;
  once every pane has registered and reported ready, the driver takes the `legion worker-shim` pid that claim's locator carries, finds that shim's child whose argv[0] is `LEGION_OMP_PATH` (the shim starts Oh My Pi as a child), reads that Oh My Pi's own command line from `/proc/<pid>/cmdline`, takes the word after `--append-system-prompt` from it, the path of the prompt file, and reads that file;
  each role's prompt is the bytes of every part the composer gives that role, read from the composer's snapshot below the state directory and in the composer's order, followed by a blank line and the addressing its launch carried, and nothing after it;
  the child's architect's addressing names the root's architect as the architect above it;
  and a part that is not where its role's composition puts it fails the proof naming the role, the Oh My Pi pid, the part and where its bytes stand.
  The proof holds no word of any prompt, so a changed sentence or heading of a part passes it.
  Needs an Oh My Pi (`LEGION_OMP_PATH`), `git` and `jj` 0.38 or later, and no model route; no cluster, no Claude Code and no tmux, so a Legion pod, a devbox and `e2e.yaml`'s hosted runner all run it

```sh
LEGION_OMP_PATH=/opt/omp/bin/omp \
  LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/role-prompt-rule.sh     # → "role prompt rule e2e: PASS in <n>s", exit 0
```

The live proof that a role process is launched with the role prompt the daemon composed for its role, and so with every rule that prompt carries: among them the pod memory rule every phase worker and every architect is given, the planner's own rule that its completion reports work already done, and the sub-architect's own part, which a child's architect is given in place of a root architect's.
It holds no word of any prompt.
It holds each role's composition: the parts of the composer's snapshot that `prompts.Composer.Compose` gives the role, in its order, named by their paths below the state directory's `prompts/`, where `prompts.New` writes `shared/` from the role prompts the daemon embeds and `go/` from the daemon's own parts at boot.
It reads the bytes of those parts from the snapshot once the panes run, so a changed sentence or heading of a part passes it, and a part left out of a role's composition, or one added to it, fails it for that role.
A marker planted in the snapshot would need a write between the boot's `prompts.New` and the launch's read of the parts, and this rig has no such moment: `New` rewrites every snapshot file that does not hold its embedded bytes, and the boot relaunches the three seeded claims at once.
A child's architect's addressing names the architect above it (`addressingFragment`, in `internal/daemon/specs.go`), and the proof holds that clause, which is the daemon's own Go text and no prompt part's.
The unit tests of `internal/prompts` compose each role's parts, but none of them starts a process, so none says a role process was ever launched with them, and that is what this proof is for.
It runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `awk`, `tar`, `bun` (after `bun install` at the checkout's root) and `python3` (for [`lib/loopback-dsn.py`](./lib/loopback-dsn.md#libloopback-dsnpy)) — no Docker, no cluster, no kube context, no Claude Code, no tmux and no model route — so a Legion pod, a devbox and `e2e.yaml`'s hosted runner all run it.
On the hosted runner `.github/actions/install-omp` installs the Oh My Pi `.omp-pin` names, and the job names it to the script as `LEGION_OMP_PATH`.
`LEGION_OMP_PATH` and `LEGION_TEST_PG_DSN` are required and mean what they mean for [`claim-compaction.sh`](./claim-compaction.md#claim-compactionsh), the DSN's host must be loopback as it must there, and the broker is the run's own.
Two runs of this proof, with its three panes, took 76 s and 70 s in a Legion worker pod (omp/18.16.0), the driver 59 s and 48 s of them, and the three panes were ready 19 s and 16 s into its first step.
A first run in such a pod took 179 s, with the Go build cache cold and the pinned `nats-server` installed by the run itself.
All three runs were made when the proof had a fifth step, since removed, which read files and waited on nothing.
Each of these figures is from a Legion worker pod, which runs under gVisor.
The proof waits on no clock of its own: its one wait is the panes starting Oh My Pi, loading the two plugins and reporting ready, and the command line it reads is on each process from the moment that process began.
The four checks below are [`lib/live-daemon-proof.sh`](./lib/live-daemon-proof.md#liblive-daemon-proofsh)'s.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | what [`claim-compaction.sh`](./claim-compaction.md#claim-compactionsh)'s holds, in the same words and with the same refusals |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestEveryRoleIsLaunchedWithTheRulesItsOwnPromptCarriesLive` (`internal/daemon/role_prompt_rule_live_test.go`, `-tags e2e`) |
| `proof` | the four steps below, each printing what it read between its own `== <name>` and `ok <name>` |

The driver boots the whole daemon through `run`, the function `legion start` calls, and seeds one tree with one child, so that the daemon starts three real panes of three different kinds: the tree's root architect, the planner of the same issue, which stands in `planning`, and the architect of the child, which stands in `planning` on a slot of its own.
Each pane is a real `omp --mode rpc` under the real `legion worker-shim`, started by the package's own local runtime (`internal/daemon/localruntime_live_test.go`), with this checkout's `@sjawhar/pi-envoy` and `@sjawhar/pi-legion` in an Oh My Pi profile of the run's own.
Each architect's claim is seeded holding no task, as a child architect's start leaves none and so does the start of a root past `admitted` that no hand-over carried and on which nothing was decided, and the planner's holds the task its phase's start left pending, which is what keeps admission's repair of a slotted worker off it (`internal/admit/admit.go`'s `resumeSlottedWorkers`).
The child has no planner's claim and no phases row, so that repair owes it nothing and starts no fourth pane.
This proof writes no role prompt file below the state directory, which is the one thing its seed does differently from its two siblings':
such a file is an operator's own prompt and a launch that finds one gives the pane that file and nothing else (`specs.rolePromptPaths`), so writing one would leave the composed role prompts out of every process this proof reads.

| step | driven by | read back as |
| :--- | :--- | :--- |
| `step1-every-role-of-the-tree-runs-a-pane-whose-own-argv-carries-a-system-prompt` | the three claims waited for until their panes register and report ready, then, for each, the child of the `legion worker-shim` at the pid that claim's locator carries whose argv[0] is `LEGION_OMP_PATH`, and that Oh My Pi's own `/proc/<pid>/cmdline` | one `--append-system-prompt` word in each, the path of its prompt file, with the Oh My Pi pid, its shim's pid and the bytes that file holds |
| `step2-the-planner-was-launched-with-the-prompt-composed-for-the-planner` | the planner's own prompt file, the composer's snapshot, and the planner's launch | from byte 0, the bytes of `shared/core/common.md`, `shared/core/planner.md`, `shared/mechanics/headless.md`, `shared/planner.md`, `go/planner.md` and `go/worker-common.md`, one after the other, the last with its trailing newlines dropped, each with the bytes it stands at; then a blank line and the addressing the planner's launch carried, and nothing after it, since that launch names no deployment or variant instructions, which this rig gives no launch and which end the step by name |
| `step3-the-root-architect-was-launched-with-the-prompt-composed-for-a-root-architect` | the root architect's own prompt file, the composer's snapshot, and the root architect's launch | the same of `shared/architect-root.md`, `go/architect-root.md` and `go/architect-common.md`, and the addressing the root architect's launch carried, and nothing after it |
| `step4-the-childs-architect-was-launched-with-the-prompt-composed-for-a-sub-architect-under-the-root-architect` | the child's architect's own prompt file, the composer's snapshot, and the child's architect's launch | the same of `shared/architect.md`, `go/architect.md` and `go/architect-common.md`, and the addressing the child's architect's launch carried, and nothing after it; in that addressing the clause ``the architect above you is `notifications.role.<the root architect's claim>` ``, with the byte it stands at |

The command line and the file it names are where this proof reads each prompt, and the composer's snapshot is where it reads what that prompt must be.
Only the kernel's copy of Oh My Pi's own argv says which file a role was launched with; the shim's argv does not, since a shim that dropped or rewrote the prompt would still carry it.
A part that is not where its role's composition puts it ends the proof naming the role, its Oh My Pi pid, the part, the byte it was looked for at, where its bytes stand instead and the parts the launch named, which is what a negative control's run reads.
Bytes after the addressing end it naming the role, its Oh My Pi pid, the byte the addressing ends at and how many bytes follow it, with the first of them.
What the proof stands in for lies outside the rule, and is what [`claim-compaction.sh`](./claim-compaction.md#claim-compactionsh) stands in for: the broker is a native `nats-server`, GitHub is the REST stand-in the whole-daemon drivers share, Dispatch is their board, Envoy's listener is the package's `noticeListener`, the two Apps' tokens are placeholders, and each pane's provider is a stand-in of the driver's own, which answers every turn alike.
`ROLE_PROMPT_RULE_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, or `/tmp` when it is unset, kept and printed) keeps the transcript, the `nats-server`'s log, the daemon's own and the driver's output;
the run's work directory, the driver binary among it, is under `TMPDIR` too.

# multi-repo-acceptance.sh

The observer for the multi-repository live acceptance:
a read-only CLI the operator runs by hand, one observation at a time, as a tree advances on the deployment's own repositories.
It never starts a daemon, Dispatch, or any agent of its own, and it writes nothing remote:
every admission, push, pull request and Dispatch write the acceptance checklist names is the operator's and the agents' own.

**Every judgment reads a structured source**:
the daemon's state JSON (`GET /legion/v1/state`), Dispatch's own JSON API (`GET /api/v1/issues/<key>` and `/events` — the same routes the dashboard reads, never `dispatch read`'s human prose, which truncates and has no stable grammar to parse), GitHub's API (`gh api … --jq`), and `kubectl get`/`logs`/`exec` as the operator, with `exec` run as the role itself (below), never as the bare pod shell, which carries none of a role's variables.
The one exception is a daemon message whose exact format the daemon itself produces:
those are matched as the complete literal sentence, with the run's own repository names substituted in, from a session actor named `legion-daemon:<PROJECT>` and carrying the daemon's outbox marker, never a loose substring over any author's messages.
Dispatch takes a bearer session's actor id from the request body, so that id is the message's claimed author:
whoever holds the project's Dispatch bearer can post the same text.
Such a note shows what Dispatch holds, never who posted it.
Two such sentences are quoted below, each with the symbols of the source that writes it.

```sh
export LEGION_E2E_REPO_T=<owner>/<toolchain repo> LEGION_E2E_REPO_C=<owner>/<consumer repo>
export LEGION_E2E_PIN_FILE=<path inside C that pins T's commit>
export LEGION_E2E_REPO_X=<owner>/<negative control repo> LEGION_E2E_REPO_O=<second owner>/<repo>
export LEGION_E2E_DAEMON_URL=http://127.0.0.1:<port> DISPATCH_URL=<dispatch API root> DISPATCH_TOKEN_FILE=<0600 file>
export MULTIREPO_EVIDENCE_DIR=<dir kept for the PR body>
bash scripts/e2e/multi-repo-acceptance.sh record-head "$LEGION_E2E_REPO_T"
bash scripts/e2e/multi-repo-acceptance.sh children <parent KEY>
bash scripts/e2e/multi-repo-acceptance.sh branch-base <T child KEY>
bash scripts/e2e/multi-repo-acceptance.sh pin "$LEGION_E2E_REPO_C" <T merge sha>
bash scripts/e2e/multi-repo-acceptance.sh done <KEY>...
bash scripts/e2e/multi-repo-acceptance.sh second-owner <O child KEY> <pod> [role]
bash scripts/e2e/multi-repo-acceptance.sh cache <issue KEY> <pod> [container]
bash scripts/e2e/multi-repo-acceptance.sh negative pr-in-x before <T child KEY>        # before the operator opens the pull request in X
bash scripts/e2e/multi-repo-acceptance.sh negative pr-in-x after <run id> <T child KEY>   # after it closes
bash scripts/e2e/multi-repo-acceptance.sh negative no-repo <KEY>
bash scripts/e2e/multi-repo-acceptance.sh negative repo-edit before <child KEY>        # before the operator's edit
bash scripts/e2e/multi-repo-acceptance.sh negative repo-edit after <run id> <child KEY>   # after it
```

Every input above is required and is an operator value, never a literal in the script:
an absent or malformed observation name or argument count is refused with `usage:` and exit 2 before any environment variable, tool, or network read, and so is an issue key that is not shaped `PROJECT-123` (each goes into an evidence file name and an API path);
then it refuses naming the first required variable that is unset, refuses a value that is not an `owner/name` repository shape, refuses two of `LEGION_E2E_REPO_{T,C,X,O}` naming the same repository (case-insensitively), refuses `LEGION_E2E_REPO_T` and `LEGION_E2E_REPO_O` sharing an owner (the second-owner observation needs two), and refuses a `LEGION_E2E_DAEMON_URL` whose `GET /healthz` does not answer 200 with a JSON body whose `.status` is `ok` (the body is typed, and the check reads that one field, so a daemon that adds a key to it still passes).
`gh`, `jq` and `curl` must be on `PATH`; `second-owner` and `cache` also need `kubectl`.
`second-owner` also needs `python3` on the pod's own `PATH`, never the operator's:
the worker image the `roles` container runs is checked for it at boot (`internal/capabilities/image.go`), so it is never an operator dependency to install.
There is no `dispatch` CLI dependency at all: Dispatch reads go straight to its own JSON API with the bearer `DISPATCH_TOKEN_FILE` holds.
That bearer never appears in any process's argv (`/proc/<pid>/cmdline` is world-readable):
it reaches `curl` through a `-K` config file (`mktemp`, `chmod 600`, one `header = "Authorization: Bearer <token>"` line).
An `INT` or `TERM` on the whole process group (a terminal's Ctrl-C) or on the script's own pid alone removes that file and a raw-fetch temp file mid-write and stops the script with the shell's conventional 130/143:
`raw_fetch` arms its own local traps around each fetch, since most calls run inside a `$(…)` subshell, where a variable a signal handler reads in the parent is never set, and restores the script's standing handlers before returning.
The script never touches a shared session-state root.

State and Dispatch reads go through `state_raw`/`dispatch_issue_raw`/`dispatch_events_raw`, each taking the calling observation's own name:
every evidence file is `<observation>-state.raw`, `<observation>-dispatch-issue-<key>.raw` or `<observation>-dispatch-events-<key>.raw`, never a source-only name two observations in one run could share and overwrite.
`before` and `after` are themselves two different observation names (`negative-pr-in-x-before`/`-after`, `negative-repo-edit-before`/`-after`), so they never share raw evidence either, and `children` reads state exactly once, before any child's judgment, reusing that one read (and its one raw file) for every child, so the evidence is the state every child was judged against.
Each read writes the external response straight to its own file (never through `$(…)`, which strips trailing bytes;
the temp-file-then-`mv` write is itself checked for a failed rename), and every jq path below reads that file directly, so the evidence a PR body quotes is exactly the bytes the observation judged.

Each observation prints `CHECK <name>: PASS` or `CHECK <name>: FAIL` (a FAIL exits non-zero) and writes its own summary file (`<name>.txt`) beside the raw reads it judged
— keep `MULTIREPO_EVIDENCE_DIR` and quote both in the PR body:

Each item below names an observation, then what it judges; an item that names no observation continues the one above it.

- `record-head <T>`

  T's default-branch head now (both nonempty, the head a full commit id), for `branch-base` to compare the first child commit's parent against;
  refuses a repository argument that is not T

- `children <parent>`

  Dispatch's own `GET /api/v1/issues/<parent>` for `.children[].key`, then each child's `.resolved_repo` against one `state_raw` read (made once, before any child's judgment, and reused for every child) against `.issues[<key>].repo`:
  one child resolves to T and one to C, in both, case-insensitively; a non-2xx Dispatch answer for any child fails the whole observation

- `branch-base <T child>`

  `legion/<child>`'s first commit's first parent on GitHub equals the stored `record-head`, both required to be full commit ids

- `pin <C> <T merge sha>`

  `LEGION_E2E_PIN_FILE` on C's default branch pins the sha:
  the one run of 40 or more hex digits the file holds, compared whole and case-insensitively, is the sha, so the sha in a comment beside a pin that names another commit, or inside a longer hex string, fails;
  refuses an empty or non-full-length sha argument and a repository argument that is not C;
  the file's own base64-decoded bytes go straight to `evidence/pin.txt` by redirection

- `done <KEY>...`

  Dispatch's own `.status` field for every named issue reads `done`; a non-2xx Dispatch answer fails the observation

- `second-owner <O child> <pod> [role]`

  `.issues[<child>].pullRequest.repo` is O and its phase is `verifying` or `done` (where a merged issue waits for its checks, and then stands once they pass);
  `gh api repos/<O>/pulls/<n> --jq .merged` is `true` (the daemon's phase alone is never merge proof); the pod's `legion.dev/issue` label matches the issue.
  The credential evidence is `lib/as-role.py`'s, streamed over `kubectl exec -i` into the pod's `roles` container and from there into the named role's own namespaces (the role's `legion launcher role-init`'s user, mount, PID and IPC namespaces, then its worker-shim's user namespace;
  `[role]` defaults to `implementer`), where it runs as `python3 -I -` (`-I`:
  no working directory and no user site on `sys.path`, since both are agent-writable).
  It resolves the one `worker-shim` — a process whose `exe` is `/opt/legion/bin/legion`, whose own parent is PID 1 (in the role's PID namespace, its role-init) and whose argv[1] is `worker-shim` (a test points the scan at a fake tree with `MULTIREPO_PROC_ROOT`, refused without `MULTIREPO_TEST_SEAM=1`)
  — then that shim's one child whose argv equals the shim's own argv after its `--` or, behind a plugin-reinstall launch's install wrapper (`/bin/sh -c <script> legion-plugins <agent argv>`, whose final `exec "$@"` replaces its image with the agent, `internal/runtime/sandbox/plugins.go`), the argv after the wrapper's four leading elements.
  A broker-enrolled pod's shim also parents `agent-secrets renew` and briefly `codegraph`, so parentage alone is ambiguous;
  zero or several candidates are refused by name, every candidate listed.

- The agent's `/proc/<pid>/environ` is read for two things.
  It is compared with what the image tells an agent:
  `LEGION_GH_OWNERS_DIR` must be `/var/run/legion/gh`, `GH_CONFIG_DIR` its owner's directory under it and `LEGION_GH_PATH` `/usr/local/bin/gh`; any difference is a FAIL.
  And the proxy variables come from it.
  Nothing else is taken from it, since the agent's own code (the workspace's `.omp/extensions`, its profile plugins) runs in that process and can rewrite its environment in place:
  `legion git-credential get` and `gh` run by absolute path under `/opt/legion/bin`, root-owned in the image, with `PATH`, `LEGION_GH_OWNERS_DIR` and `LEGION_GH_PATH` set to the image's constants and `HOME=/nonexistent` (TLS is verified against the root-owned CA store, so a proxy can drop a request and cannot answer one;
  a test lays fakes out under `MULTIREPO_TRUSTED_ROOT`, same marker).
  `gh api repos/<T> --jq .full_name` must say T.
  Then, for O and for T, GitHub's answer to the request a `git push` opens with, `GET https://github.com/<repo>.git/info/refs?service=git-receive-pack`, sent with the credential that helper prints for that repository:
  for each of them, `200` and an `application/x-git-receive-pack-advertisement`, which is what GitHub answers a token that may write.
  O, the issue's own repository, is the control that the network, the helper and the token are sound;
  T is a repository of another owner, so its `200` is the reach the App's installations give across owners.
  A `403` for either, a `404`, any other status, no answer or any other content type is a FAIL.
  The request writes nothing: it is the read a push opens with, and no ref of either repository changes.
  No git runs: git reads `~/.netrc`, `~/.gitconfig`, the repository's own `.git/config`, any scratch repository's and the `GIT_*` variables, all of which the agent's uid can write while the check runs;
  the request is Python's `urllib`, which reads none of them.
  What `as-role.py` prints is one JSON object, kept as `second-owner-probe.raw`; it never holds an argument's or an environment variable's value or a token.
  The agent runs with `--append-system-prompt <the path of its prompt file>`, and an agent of an older daemon ran with the composed prompt itself as that argument, so its cmdline appears only as `argv0`, `argc` and a sha256 of the whole `/proc/<pid>/cmdline`.
  The check trusts the root-owned image (`/opt/legion/bin`, the CA store, `python3` on the exec's `PATH`);
  it does not defend against an agent that can kill its own shim or ptrace the prober, which no check run beside it in the same container can.

- `cache <issue> <pod> [container]`

  the named pod's `legion.dev/issue` label matches the issue (refusing an unrelated pod outright),
  its `workspace-init` log carries the producer's exact, anchored cache-stream-with-delta success
  line, and `.repositories.live[] | select(.repo==<repo>) | .cache.ready` is `true`

- `negative pr-in-x before|after <run id>? <T child>`

  a two-call baseline protocol (the paragraph after this list).
  `before` requires the child already recorded on T or C, and captures GitHub's own highest pull-request number in X at that moment
  — the cursor `after` compares against, never a wall-clock timestamp, which skew between the operator and GitHub could fool.
  `after` PASSes only when GitHub shows a closed pull request on `legion/<child>` in X numbered above that cursor, **and** the daemon's own side is unaffected:
  the child is still recorded on the baseline's repository, and its pull request never names X

- `negative no-repo <KEY>`

  `.issues | has(<KEY>)` is `false` (refusing outright, never vacuously passing, when `.issues` is not even an object), Dispatch's own `.resolved_repo` is still `null`, and the **latest** repository note among the messages claiming the daemon's actor (`{kind:"session", id:"legion-daemon:<PROJECT>"}`) is the exact no-repository admission refusal, word for word, with the daemon's outbox marker
  — `"Legion did not admit this issue: its repository resolves to none. Set its repository (the issue header's Repository picker, or dispatch issue-update --repo owner/name), or the default repository of project <PROJECT>, in Dispatch, and move it to todo again.\n\n<!-- legion-outbox:<id> -->"` (`RefuseRecording` in `packages/daemon/internal/workflow/repository.go`, and `messageSeparator`, `messageMarkerOpen` and `messageMarkerClose` in `packages/daemon/internal/record/outbox.go`).
  Dispatch takes a bearer session's actor id from the request body (`packages/envoy/internal/dispatch/api/server.go`, `bearerSessionActor`), so the note shows what Dispatch holds, never who posted it;
  what shows the daemon declined the issue is its own state read.
  A message its author deleted reads with `deleted_at` set and no body (dispatch://INFRA-1523), and is no note ([`lib/multi-repo-none-note.jq`](../lib/multi-repo-none-note.jq), tested by `bun test scripts/e2e/lib`).

- `negative repo-edit before|after <run id>? <child>`

  a two-call baseline protocol (the paragraph after this list).
  Its precondition: `LEGION_E2E_REPO_X` is a repository Legion does not serve for the project, because a GitHub App is not installed on it.
  When both Apps are installed on X, the daemon moves the record onto X, and the control fails.
  `before` captures the daemon's recorded repository and refuses outright if Dispatch already resolves the issue to X.
  `after` requires: the daemon's record unchanged;
  Dispatch's own `.repo` for the issue now reading X;
  an `issue.updated` event whose `.seq` is above the baseline's own last-seen `.seq` with `.payload.repo` equal to X (Dispatch's own sequence cursor, never a wall-clock comparison, and never merely "any `issue.updated`", which the daemon's own routine status writes also emit);
  and the daemon's kept-repository message, with its claimed actor id and outbox marker (as for `negative no-repo`) (`noteRepositoryChangeWaits` in `packages/daemon/internal/workflow/repository.go`).
  The message names why X is not served and what a person can do, and ends with when Legion moves the issue itself, so the check matches word for word the opening every variant shares, `"Legion did not move this issue off <repo>: "`, with the baseline's own spelling of the kept repository, and the closing sentence just before the outbox marker.
  The closing is `"Legion moves the issue at its next event or at Legion's next boot, once both Legion Apps are installed on <X>."`, whose `<X>` is Dispatch's spelling and is compared with `LEGION_E2E_REPO_X` case-insensitively.
  Since dispatch://INFRA-4401 (#4493) the daemon reads no repository mapping, so a mapped X is told that closing too, and a message with another closing, the one a mapped X was told before (`"Legion moves the issue itself once it serves the repository that Dispatch resolves the issue to."`) among them, fails the check.
  The check accepts each refusal the daemon writes between them: `the <role> App is not installed on <X>.` or `the implement and review Apps are not installed on <X>.`, then `Install it on <X>, or set another repository (…).`.
  A message its author deleted is no note ([`lib/multi-repo-kept-note.jq`](../lib/multi-repo-kept-note.jq), tested by `bun test scripts/e2e/lib`).

**The two-call baseline protocol** (`negative pr-in-x`, `negative repo-edit`):
`before` mints a fresh run id, captures the baseline under `$MULTIREPO_EVIDENCE_DIR/runs/<run id>/baseline.json` (the directory made with a plain `mkdir`, the file written with `set -o noclobber` — both fail loudly rather than overwrite, so two overlapping `before` calls for the same issue can never collide), binds it to the project, the daemon URL and the issue's own generation, and prints `BASELINE <name>: captured` — never `PASS`, since capturing a baseline is not an acceptance judgment.
`after` takes that exact run id back (rejecting one that is not a bare id
— no `/`, no `..`) and refuses a missing, foreign (another issue, operation, project or daemon URL than the baseline's, or a generation that moved since
— a hand-over or re-admission mid-control), or stale (more than 24 hours old) baseline before judging anything.

`scripts/e2e/lib/multi-repo-acceptance.test.ts` pins the script's refusals and every jq path above against two `Bun.serve` stubs (the daemon's `/legion/v1/state` and Dispatch's own `/api/v1/issues/*` JSON API) and fake `gh`/`kubectl` on an isolated `PATH`;
`scripts/e2e/lib/multi-repo-negative.test.ts` pins the three `negative` observations and `scripts/e2e/lib/multi-repo-second-owner.test.ts` pins `second-owner`;
the three share `scripts/e2e/lib/multi-repo-acceptance-harness.ts`.
For `second-owner`, the fake `kubectl exec` runs `lib/as-role.py` locally against a fake, deterministic `/proc`-shaped tree built per test (`fakeProcTree` in `multi-repo-proc-tree.ts`, wired in through `MULTIREPO_PROC_ROOT` and the `MULTIREPO_TEST_SEAM` marker it requires):
scanning the host's own `/proc` would pick a sibling session's process on a shared devbox.
The image's `legion`, `gh` and gh directory are fakes laid out under `MULTIREPO_TRUSTED_ROOT` (same marker), and GitHub is a stub (`MULTIREPO_GITHUB_URL`, same marker) that answers the receive-pack advertisement request per repository and token.
The tree builds the shapes a real process tree cannot reliably reproduce on demand:
no worker-shim, two, a shim whose parent is not PID 1 or whose `exe` is not `/opt/legion/bin/legion`, two children whose argv both match the shim's, and a broker-enrolled shim's `agent-secrets renew` and `codegraph` children beside the agent.
One test spawns a real `sh -c 'exec "$@"' legion-plugins sleep 999` and copies that process's own post-exec `/proc/<pid>/cmdline` into the tree, so the install-wrapper match is checked against what the kernel produces.
The regressions pin each way an observation could print PASS without the fact it names:
a failed Dispatch read that prints the bearer;
repository names that merely contain T's;
a merged-PR claim the phase alone cannot prove;
a push-access answer for T that is a `200`, a `404`, no answer, another repository's refusal or a multi-line body, and one for O that is not an advertisement (a missing positive control);
an unanswered credential helper; a `~/.netrc`, `~/.gitconfig` or `GIT_*` variable the agent plants (git never runs, so none can reach the answer);
a role process that cannot be told apart from its neighbors;
evidence that holds an argument, an environment value or a token (checked at a 130 KB prompt and across every evidence file);
a `hashlib.py` in the exec's working directory or a `.pth` in the user site;
a pin file that mentions the sha beside another pin;
a default branch with a `?` in it; an issue key shaped like a path;
a baseline that is missing, foreign, stale or shared;
two observations in one run whose raw evidence would overwrite each other;
a SIGTERM or a group SIGINT mid-fetch; a cache fetch slower than a minute; and an operator's spelling of X that differs in case from Dispatch's.
The live acceptance on the deployment's own repositories is the operator's; this suite does not run it.

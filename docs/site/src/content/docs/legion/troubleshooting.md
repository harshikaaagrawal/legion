---
title: Troubleshooting
description: The failures Legion reports, what each means, and the command that shows it.
sidebar:
  order: 5
---

Legion refuses loudly rather than carrying on in a state it cannot vouch for: a refusal names what
is wrong and, usually, what to do. This page collects the ones an operator or a user meets, grouped
by where they show up. The commands assume `legion.yaml` and the operator token are in the current
directory; `<KEY>` is an issue key such as `WIDGETS-12`.

## The daemon will not start

**Run the configuration check first.** It makes every refusal the boot would make from the file,
the environment and the files the configuration names, and starts nothing:

```sh
legion config check --config legion.yaml
```

| It says | What to do |
| --- | --- |
| `runtime.kubernetes.image must be pinned by digest (@sha256:…)` | Pin the image by digest, never a tag ([The worker image](/legion/legion/running-legion/#the-worker-image)). |
| `bind 127.0.0.1 is not an address a pod can reach, …` (or the same for `daemon_url`, `envoy_url`, `dispatch_url`, a `nats_urls` entry, or `advertise_host`) | Every address handed to a pod must be one a pod reaches: the daemon host's own address, never loopback or `0.0.0.0` — except `bind`, which may be `0.0.0.0` once `advertise_host` names the stable address pods dial instead. |
| `bind 127.0.0.1 is loopback, where no pod reaches the worker stream, whatever advertise_host names; …` | With `advertise_host` set, `bind` is where the daemon listens: `0.0.0.0`, or the daemon host's own address. |
| `advertise_host must be an IP address or a DNS name, …` or `advertise_host is not used when runtime is tmux: …` | `advertise_host` is the host alone (no scheme, port, path or brackets), and only `runtime: kubernetes` reads it. |
| `<key> must be an IP address or an ASCII DNS name; it holds a character that is not ASCII` (for `advertise_host`, `bind` or an NFS volume's `server`; and for `daemon_url host`, `envoy_url host`, `dispatch_url host`, `nats_urls host` or `runtime.kubernetes.agent_secrets.url host`) | The value has a character outside ASCII; it is not printed, since a value written here whole can be a credential pasted in its place, a URL's host can be a password's tail (a password holding an unencoded `@` leaves its tail where the host goes), and a token written beside such a character would print with it. Write the name in ASCII letters, digits, hyphens and dots (an internationalized name in its `xn--` form), and percent-encode a password's `@` (`%40`). |
| `<key> is required when runtime is kubernetes: …` | Add the key; the message says why a pod needs it. |
| `worker_stop_timeout_seconds must be at least 9 when runtime is kubernetes: …` | Raise it to 9 or more. A role's stop gives its agent 5 s to exit, drains its output for 1 s and waits at least 3 s for the CodeGraph warm-up to release its lease on the issue volume; a smaller grace would let the pod kill the shim with the lease held, and the role's relaunch would skip its own build for a minute. |
| `projects must configure <PROJECT>, the daemon's own project` (or `projects must configure the project the key project names, the daemon's own`) | `project` must also be a key of `projects`. If the project key contains a run of 8 or more hex digits, or a run of 10 or more letters or digits that contains a digit or spans at least 16 bytes, ignoring case, this message names it `project` instead. Other messages use `projects[<n>]`, its position in `projects` counted from 0, where this table writes `projects.<KEY>`. |
| `postgres_dsn is required (or set LEGION_POSTGRES_DSN)` | Give the daemon its database. |
| `<LEGION_LEAK_CHECK_REPOSITORY or leak_check.repository> is set and the manifest sha256 is not: …` or `<LEGION_LEAK_CHECK_MANIFEST_SHA256 or leak_check.manifest_sha256> is set and the repository is not: …` | The deployment's shared leak check is two values, set together or not at all: the repository it is published from and the check's manifest digest, one sha256 over every file it runs from ([Worker image](https://github.com/sjawhar/legion/blob/main/docs/kubernetes.md#worker-image)). Set the half the message names, in the daemon's environment or in `legion.yaml`; or unset the half that is set, and the daemon runs no shared leak check. |
| `connect to Postgres at …: default_query_exec_mode=<mode> is refused: the store's text rule needs the type of each parameter, which pgx learns from the server only in cache_statement, cache_describe and describe_exec` | `postgres_dsn` sets `default_query_exec_mode` to `exec` or `simple_protocol`, in which pgx sends each value with no parameter type, so the store cannot apply its text rule to what it writes. Remove `default_query_exec_mode` from the DSN, or set another mode: `cache_statement` (pgx's default), `cache_describe` or `describe_exec`. |
| `unknown key <key>` (or `unknown key at line <n> under <mapping>, whose name has no key's shape (…)`) | A typo, or a setting Legion no longer has; the message says which when it knows. `Unknown key "projects.<KEY>.repo": the daemon takes each issue's repository from Dispatch …` is one: set the issue's repository, or the project's default repository, in Dispatch and delete the key ([Upgrade](/legion/legion/running-legion/#upgrade)). A name outside the keys' grammar (lower-case letters, digits and `_`, from a letter, 40 at most, with no run of 8 hex digits, no run of 10 letters and digits that holds a digit and no run of 16 letters and digits), such as a token or a URL pasted where a key goes, is named by its line alone: open the file at that line. A typo holding a `-` or an upper-case letter is named by its line too. |
| `omp_invocation is not used when runtime is kubernetes: …` | Remove it: every pod runs the worker image's Oh My Pi. |
| `worker_backends.architect is claude (Claude Code), which runs only planner, implementer, tester, reviewer, merger and each role of the deployment: …` | Claude Code runs the phase workers and each role the deployment defines in `roles`; leave the architect on `omp`. |
| `worker_backends runs a role on claude, and boot is missing …` | Under tmux, give the daemon's environment what the message names: `LEGION_CLAUDE_PATH` and `LEGION_BUN_PATH` (or `claude` and `bun` on `PATH`), and `LEGION_CLAUDE_PLUGIN_DIR`, the absolute path of a built `packages/claude-envoy`. A Kubernetes daemon needs none of them: the worker image carries the plugin and Claude Code's pin, and each Claude role's pod installs the pinned Claude Code at launch, so `worker_backends` is accepted there with nothing else set. A launch whose install fails or does not verify fails, printing a `legion claude-code: …` line, so such a pod must reach the npm registry. |
| `role_config_files.<role> entry <file> is under no runtime.kubernetes.pod.volume_mounts mount_path: …` (or `… is not among the items volume <name> projects …`) | Under Kubernetes a role's overlay must be a file the operator's mounts carry: mount the ConfigMap holding it, or add the item. If the overlay path contains characters outside `a-z`, `0-9`, `.`, `_`, `-` and `/` or a token-shaped run, the message uses `entry <n>` and omits the mount path and the suggested item path. For a projected item path that fails the same check, it uses `item <n>`. A token-shaped run is 8 or more hex digits, or 10 or more letters or digits that contain a digit or span at least 16 bytes, ignoring case. The message names a volume whose name has neither a key's shape nor a role's by its place (`runtime.kubernetes.pod.volumes[<n>]`). |
| `role_config_files.<role> names <file>, which the <role>'s Oh My Pi could not read: …` | Under tmux the file must exist on the host and be readable by the daemon's user, as every pane is. |
| `role_config_files.<role> …` (another refusal) | The message names the entry: a role that is not Legion's, an empty list, a relative path, a path named twice or already every role's, the controller without `controller: daemon`, or a role on `claude`. |
| `worker_stall_backstop_hours.<role> (<bound>) is below the whole stall ladder the <role>'s own plugin runs (<longest call> + <grace> + 2 × <step> = <ladder>, where the first number is …): …` (or, for a bound the message does not print, `worker_stall_backstop_hours.<role> is below the whole stall ladder the <role>'s own plugin runs (<longest call> + <grace> + 2 × <step> = <ladder>, where the first number is …): …`) | Raise that role's bound to the ladder the message names, or set `0` to switch the backstop off for that role. The daemon's backstop is there for a worker whose own stall watch is itself broken, and the daemon cannot see that watch running, so a bound below the ladder would end a turn the plugin it backs up is still recovering. The ladder is the longest one call of that worker can legitimately run, plus the grace over a deadline a call declared for itself (`LEGION_STALL_CALL_GRACE_MS`, 5 minutes), plus the two gaps between the recovery steps (`LEGION_STALL_STEP_MS`, 2 minutes each). The longest call is the larger of two numbers, and the message says which one it took: the bound a tool call no deadline judges gets (`LEGION_STALL_CALL_BOUND_MS`, by default 4 hours for an implementer and a reviewer and 1 hour for every other role and the controller, and that default again where the deployment sets `0`, which switches the worker's watch off rather than bounding its calls at zero), and the hour the host clamps a deadline a call declares for itself to ([legion.yaml](/legion/legion/running-legion/#legionyaml)). The message omits any number whose text contains a run of 8 or more hex digits, or a run of 10 or more letters or digits that contains a digit or spans at least 16 bytes, ignoring case. It leaves the bound's `(<bound>)` out, names `LEGION_STALL_CALL_BOUND_MS`, `LEGION_STALL_CALL_GRACE_MS` or `LEGION_STALL_STEP_MS` in place of the number that variable set, and writes `their sum` in place of the ladder. |
| `projects.<KEY>.memory.mode must be off, on, or random (got "…")` | The mode is one of three words: `off` (the default, and what a project with no `memory` block gets), `on`, or `random`. |
| `projects.<KEY>.memory is <mode> and names no config_files: …` | A mode other than `off` draws new trees into the memory group, and those trees read their overlays from that key: name at least one, or set `mode: off`. |
| `projects.<KEY>.memory names config_files, and worker_backends.<role> is claude, which reads no PI_CONFIG_FILES: …` | A block that names overlays hands them to every memory-group tree's roles whatever the mode is, and Claude Code reads no `PI_CONFIG_FILES`: put every issue role on Oh My Pi, or take the overlays out of the block. |
| `projects.<KEY>.memory.config_files entry <file> is under no runtime.kubernetes.pod.volume_mounts mount_path: …` (or `… is not among the items volume <name> projects …`) | As for a role's overlay: under Kubernetes a memory overlay must be a file the operator's mounts carry, so mount the ConfigMap holding it, or add the item. It is refused at `mode: off` too, since a tree already drawn into the memory group still names it. |
| `projects.<KEY>.memory.config_files names <file>, which a memory-group role's Oh My Pi could not read: …` | Under tmux the file must exist on the host and be readable by the daemon's user, as every pane is. |
| `projects.<KEY>.memory.config_files …` or `projects.<KEY>.memory.instructions …` (another refusal) | The message names the entry: an empty list, a relative or unclean path, a path holding `:`, which separates the overlays `PI_CONFIG_FILES` names, or a path named twice. |
| `memory instructions file <path> could not be read: …` or `memory instructions file <path> is empty` (or, for a path the message does not print, `memory instructions names a file that could not be read: …` or `memory instructions names a file that is empty`) | Boot reads that file from the daemon's own disk and puts its text in every memory-group role's prompt, so give it a readable file with text in it, or take `instructions` out, which appends nothing. Boot reads it whatever the mode is, since a tree already drawn into the memory group is given it. The message omits a path with characters outside `a-z`, `0-9`, `.`, `_`, `-` and `/` or with a run of 8 or more hex digits or a run of 10 or more letters or digits that contains a digit or spans at least 16 bytes. The run checks ignore case. |
| `projects.<KEY>.memory and projects.<KEY>.experiments.memory are one experiment written twice: the memory block is the experiment named memory, so write the block or the key, not both` | The `memory` block **is** the experiment named `memory`, so the file declares it twice. Keep one spelling: the block, or `experiments.memory`. The block is accepted and refused in no other new way. |
| `projects.<KEY>.experiments.memory names the variants …: its variants must be exactly memory and none, since a draw of it is served to every pod as the issue state's memoryGroup, whose wire enum is those two words, and a third makes the whole body fail to parse` | Name that experiment's two arms `memory` and `none`, or declare your own experiment under another name, which may name whatever arms it likes. |
| `projects.<KEY>.experiments.memory is unit issue: its unit must be tree, since a draw of it is served to every pod as the issue state's memoryGroup, memoryDrawMode and memoryDrawnAt, which are the draw of the issue's tree, one answer for every issue of it` | The experiment named `memory` is drawn once for a whole tree, as the `memory` block always has been: take `unit` out, or set `unit: tree`. To draw something for each issue on its own, declare it under another name. |
| `projects.<KEY>.experiments.memory names plan: the memory experiment never sets how an issue is done, since a draw of it is the tree's memory group, so take plan out of its variants and set it on an experiment of its own` | A draw of the experiment named `memory` is the tree's memory group and never says how an issue is done: take `plan` out of its arms, and declare an experiment of your own name, `unit: issue`, whose arms name `plan`. |
| `projects.<KEY>.experiments must be a mapping of an experiment's name to its block` (or `projects.<KEY>.experiments.<NAME> must be a mapping`, `projects.<KEY>.experiments.<NAME>.variants must be a sequence of variant blocks`, or `projects.<KEY>.experiments.<NAME>.variants[<n>] names no name: a draw records the variant it drew by name`) | The shape: `experiments` is a mapping of a name to a block, a block is a mapping, its `variants` is a sequence of mappings, and each arm names a `name`. |
| `projects.<KEY>.experiments key "…" must match ^[a-z0-9-]{1,32}$: an experiment's name is recorded with every draw it makes` (or `projects.<KEY>.experiments.<NAME>.variants[<n>] name "…" must match ^[a-z0-9-]{1,32}$: a draw records the variant it drew by name`, `projects.<KEY>.experiments.<NAME>.variants names <name> twice`, `projects.<KEY>.experiments[<n>] names the experiment projects.<KEY>.experiments[<m>] names: …`, or `projects.<KEY>.experiments.<NAME>.variants[<n>] names the variant projects.<KEY>.experiments.<NAME>.variants[<m>] names: …`) | An experiment's name and an arm's name are 1 to 32 characters of `a-z`, `0-9` and `-`, and each is named once, because every draw records both. A valid name can still contain a run of 8 or more hex digits, or a run of 10 or more letters or digits that contains a digit or spans at least 16 bytes, ignoring case. Refusals use its position from 0, `experiments[<n>]` or `variants[<n>]`, in place of `<NAME>` or `<ARM>` in this table. |
| `projects.<KEY>.experiments.<NAME>.mode must be off, on, or random (got "…")` | The mode is one of three words: `off` (the default, and what a block that names no mode gets), `on`, or `random`. |
| `projects.<KEY>.experiments.<NAME>.unit must be tree or issue (got "…")` | The unit is `tree`, the default, which draws once for a whole tree and gives every issue of it the same arm, or `issue`, which draws for each issue on its own. |
| `… at line <n> has no key's shape (…): it must be …` | The key takes one of the few words the message lists after `it must be`: a `mode` or a `unit`, an arm's `plan`, a backend of `worker_backends`, a hook's `on`, a role's `github_app`, `production_check` or `runtime.tmux.take_over`. The word at that line is none of them, and it has no key's shape (lower-case letters, digits and `_`, from a letter, 40 at most, with no run of 8 hex digits, no run of 10 letters and digits that holds a digit and no run of 16 letters and digits). Such a word can be a token pasted where the word goes, so the message names the key and its line, never the word: open the file at that line and write one of the words the message lists. A word of a key's shape is named as written instead, in the key's own refusal, such as `… must be off, on, or random (got "…")`. |
| `projects.<KEY>.experiments.<NAME>.roles names "…", which is not a Legion issue role (…)` (or `projects.<KEY>.experiments.<NAME>.roles names no role: …`, `projects.<KEY>.experiments.<NAME>.roles names <role> twice`, `projects.<KEY>.experiments.<NAME>.roles entry <n> is outside the role grammar: …`, or `projects.<KEY>.experiments.<NAME>.roles must be a sequence of Legion issue roles, …`) | `roles` lists the issue roles whose launches load the experiment's arms, each once: `architect`, `planner`, `implementer`, `tester`, `reviewer` or `merger`. The controller runs in no experiment. For every issue role, leave the key out. |
| `… entry <n> is outside the role grammar: …` | A list of roles' names, an experiment's `roles`, a project's `default_steps` (each entry a role, or a role and a key, as `acceptance:owner`) or a hook's `roles`, holds an entry at that place, counted from 1, that is no word of the role grammar: `a-z`, `0-9` and `-`, from a letter, at most 32 characters, with no run of 8 hex digits, no run of 10 letters and digits that holds a digit and no run of 16 letters and digits. Such an entry can be a token pasted where a role goes, so the message names the list and the entry's place, never the entry: open the file at that entry and write a role the list takes. |
| `projects.<KEY>.experiments.<NAME>.variants is required: an experiment draws among the variants its block lists` (or `projects.<KEY>.experiments.<NAME>.variants lists no variant: …`, or `projects.<KEY>.experiments.<NAME> is <mode> and lists one variant: …`) | List the arms the experiment compares. A mode other than `off` needs at least two of them: a draw among one arm measures nothing, so list the arm it is compared against, or set `mode: off`. |
| `projects.<KEY>.experiments.<NAME> is on and names no on_variant: …` (or `projects.<KEY>.experiments.<NAME>.on_variant names "…", which is no variant of the experiment (…)`, or `projects.<KEY>.experiments.<NAME>.on_variant at line <n> names no variant of the experiment (…)`) | `mode: on` gives every new unit one arm, so name that arm in `on_variant`, and name one this experiment lists. An `on_variant` of no key's shape is named by its line alone. |
| `projects.<KEY>.experiments.<NAME>.variants.<ARM>.weight must be a whole number above zero (got <n>): …` (or, for a weight the message does not print, `projects.<KEY>.experiments.<NAME>.variants.<ARM>.weight must be a whole number above zero: …`) | A weight is the arm's share of a random draw against its siblings'. An arm of no weight is never drawn, so take it out of the list instead. The message omits `(got <n>)` if the formatted weight contains 8 or more decimal digits in a row. This suffices because decimal digits also count as hex digits in the token rule. |
| `projects.<KEY>.experiments.<NAME>.variants.<ARM> names config_files, and worker_backends.<role> is claude, which reads no PI_CONFIG_FILES: …` | An arm that names overlays hands them to every role its experiment reaches (`roles`, every issue role where it names none) of a unit drawn into it, whatever the mode is, and Claude Code reads no `PI_CONFIG_FILES`: put each role the experiment reaches on Oh My Pi, leave the role out of the experiment's `roles`, or take the overlays out of the arm. |
| `projects.<KEY>.experiments.<NAME>.variants.<ARM>.config_files entry <file> is under no runtime.kubernetes.pod.volume_mounts mount_path: …` (or `… is not among the items volume <name> projects …`) | As for a role's overlay: under Kubernetes an arm's overlay must be a file the operator's mounts carry, so mount the ConfigMap holding it, or add the item. It is refused at `mode: off` too, since a unit already drawn into the arm still names it. Mounting it replaces every live issue pod of the deployment, so add it when no role of an affected issue is mid-turn. |
| `projects.<KEY>.experiments.<NAME>.variants.<ARM>.config_files …` or `projects.<KEY>.experiments.<NAME>.variants.<ARM>.instructions …` (another refusal) | The message names the entry: an empty list, a relative or unclean path, a path holding `:`, which separates the overlays `PI_CONFIG_FILES` names, a path named twice, or, under tmux, an overlay no role drawn into the arm could read. |
| `instructions file <path> of experiment <experiment> variant <variant> could not be read: …` or `instructions file <path> of experiment <experiment> variant <variant> is empty` (or, for a path the message does not print, `instructions of experiment <experiment> variant <variant> names a file that could not be read: …` or `instructions of experiment <experiment> variant <variant> names a file that is empty`) | Boot reads every declared arm's `instructions` from the daemon's own disk and puts its text in the prompt of every role of a unit drawn into that arm, so give it a readable file with text in it, or take the key out, which appends nothing. Boot reads it whatever the experiment's mode is, since a unit already drawn into the arm is given it. The path is printed as a memory block's is, and an experiment's or an arm's name that holds a token's run as `[a name that holds a token's run]`. |
| `projects.<KEY>.experiments.<NAME>.variants.<ARM>.plan must be owner or default (got "…")` | An arm's `plan` says how the issues drawn into it are done, `owner` or `default`. An issue of `owner` takes the plan its owner gives with `register_plan`. An issue of `default` runs the project's `default_steps`. Legion takes from its owner only a version that changes nothing but the text of its running task `default`. Once the daemon records such an issue, every other `register_plan` and every `stop_task` of its owner are answered `409 PLAN_NOT_TAKEN`. |
| `projects.<KEY>.experiments.<NAME>.variants.<ARM>.plan is owner-alone: the owner doing the whole issue itself in one step. This release of Legion does not carry it out yet.` | This release takes `owner` and `default` alone: write one of them, or take `plan` out of every arm of the experiment. |
| `projects.<KEY>.experiments.<NAME>.variants.<ARM> names no plan: each variant of an experiment that sets plan names how its issues are done` | An experiment that names `plan` in one arm names it in every arm, so that each issue it draws is in a group: write `plan` in each arm, or in none. |
| `projects.<KEY>.experiments.<NAME> sets plan and is unit <unit>: an experiment that sets how an issue is done draws for each issue, so write unit: issue` | Each issue keeps the group of its own draw for its whole life, so an experiment that sets `plan` draws for each issue: write `unit: issue`. |
| `projects.<KEY>.experiments.<NAME> and projects.<KEY>.experiments.<NAME> both set plan: one experiment sets how an issue is done` | Each issue would hold two words on how it is done, which may disagree, and one experiment would be measured under the other's arms: keep `plan` in one experiment of the project. |
| `projects.<KEY>.commit_issue_trailer_repos[<n>] must be "owner/name" (got "…")` or `projects.<KEY>.commit_issue_trailer_repos names <owner>/<name> twice` (or, for an entry the refusal does not print, `projects.<KEY>.commit_issue_trailer_repos[<n>] must be "owner/name": …` or `projects.<KEY>.commit_issue_trailer_repos[<n>] names the repository projects.<KEY>.commit_issue_trailer_repos[<m>] names: …`) | Each entry is one repository, written `owner/name`, and one repository is named once: names are compared as GitHub compares them, without case, so a second spelling of one name is the file saying the same thing twice. If an entry contains a run of 8 or more hex digits, or a run of 10 or more letters or digits that contains a digit or spans at least 16 bytes, ignoring case, the message gives its position alone. Open the file at that entry. |
| `projects.<KEY>.commit_issue_trailer_repos[<n>] (<owner>/<name>) and projects.<KEY>.commit_issue_trailer_repos[<m>] (<owner>/<name>) name one repository: repository_renames makes … one repository, so the list names it twice; name it once` (an entry the refusal does not print is named by its place alone, with no `(<owner>/<name>)` after it) | A configured rename makes the two entries select the same repository. Keep the one the project uses now and delete the other. |
| `<PROJECT> is already running (pid <n>)` (from `legion start` itself) | A daemon for this project is already registered on the machine: `legion status <PROJECT>`, `legion legions`. |
| `project <PROJECT> is held by another live daemon on this database: <boot>, pid <pid>, host <host>, server session <server pid> since <time>` or `the hold keys of projects <PROJECT> and <OTHER> collide on this database: <boot>, pid <pid>, host <host>, server session <server pid> since <time>` (from `legion start` itself, once its store opened and its tries of the project's hold spanned at least 90 seconds) | Another daemon holds this project on this database, where `<boot>` is the `daemon_boot row <id> (started <time>)` that the holder's session names, `daemon_boot row <id>` alone where its row cannot be read, or `a holder whose session names no boot`, which a daemon that recorded its boot also shows where naming it on its hold failed: if this daemon is to drive the project, stop that one first, with the pid the refusal names, on the pod or host whose name starts with the refusal's host, since the server can cut the host short; a pod and its replacement can share that start and that pid, and the `daemon_boot` row and the server session the refusal names tell the holder apart; where no running daemon is the holder, its server session outlived it, and [Clearing a hold a vanished daemon left](https://github.com/sjawhar/legion/blob/main/docs/kubernetes.md#clearing-a-hold-a-vanished-daemon-left) reads the holder and ends that session; the second text means the holder's session names another project whose key equals this one's on this database, so give one of the two projects a database of its own ([One daemon of a project on a database](https://github.com/sjawhar/legion/blob/main/docs/kubernetes.md#one-daemon-of-a-project-on-a-database)). |
| `capability <name> is open: <detail>; to record a decision, add to legion.yaml: capabilities.decided.<name>: "<reason>"` (after the `Config OK` line, exit 0) | A report, not a refusal: the deployment leaves a worker capability open. The check names the rows the file alone decides — `resource-limits` while a role lacks CPU and memory in both requests and limits, `secrets` while no broker is configured — and the daemon logs the same line at boot for every open row, `model-fallback` included when the probe read `retry.modelFallback` false under your overlay or could not read it at all (the probe's OK line marks that `model-fallback=unread`, the probe pod's log says why), `pool-capacity` when the image probe pod was Unschedulable before it scheduled (the detail counts the attempts that waited and quotes the scheduler's reason), and `repository-cache-room` when a repository cache's last health read carries a failure for lack of space, logged also at the first controller tick after the row opens (the detail names each such cache with its claim, its room and the step that failed, and says that room comes from growing the cache's claim in place and raising `runtime.kubernetes.repository_cache.volume`). Close the gap, or add the `capabilities.decided.<name>: "<reason>"` line it prints to record your decision. `legion state --json` lists every row under `capabilities`, each deployment row carrying `source` (`configuration` or `boot`, and `caches` on `repository-cache-room`), and the controller's daily report names each open one. In the daemon's log alone (the check prints no such row), a line without the `; to record a decision` tail — `capability <name> is open: pod <sandbox>/<container> (<role>, <issue>): <fact>`, or `pane <window>:<pane>` under tmux — is a live row (`subagents`, `web-search`, `mcp`, `repository-extensions`, `dispatch-envoy-tools`, `github`) that a running session's own check at its start failed: the daemon logs the fact alone, with the claim, role, issue and locator as the line's attributes, as the session reports ready, then this pod-naming form at boot and at the first controller tick after the set of open rows changed, and `legion state` shows the row `open` with that detail, naming each failing session. The fact is what the session measured inside its Oh My Pi (`web_search is not a registered tool`, `not connected: <server> (<error>)`, `agents the prompts dispatch that the task tool does not resolve: <names>`, `not discovered: <paths>`, `Envoy tools missing: <names>`, `dispatch read failed: <stderr>`, `gh viewer login failed: <stderr>`, or `did not finish within 8 s`, which the `github` row follows with the step `legion gh` was in: `did not finish within 8 s; at <step>, <ms> ms after legion gh started`, or `did not finish within 8 s; legion gh wrote no step`). No `capabilities.decided` line applies: fix what the fact names in the session's environment, and the row heals when that process is relaunched with the gap closed or reports anew at its next boot — a session that booted during a Dispatch, GitHub or search-provider outage reads open until then. The session's own report is under `issues.<KEY>.architect.capabilities` or `issues.<KEY>.workers.<role>.claim.capabilities` in `legion state --json`. |

**At boot, after the check passes**, the daemon checks its GitHub Apps, the cluster and the image.
The key proof under the App's JWT mints no token for an owner; every other step of the boot that
reads GitHub or writes a cache's credential mints the token that step needs. One such step fills a
record that lacks its repository columns, one read per such record bounded at 15 seconds, a read
that fails leaving the record for the daemon to fill later. The one-time rename pass of
`repository_renames` reads GitHub for a pair only while a stored row still names the pair's
`from`: then it reads both role Apps' installations on each of the pair's names that the daemon
holds no answer for (at boot, both) and, where the daemon holds no spelling of the `to`, GitHub's
spelling of it, each read bounded at 15 seconds; once no row names a pair's `from`, the pass reads
nothing of GitHub for that pair. A project with no
repository, or with no default repository, boots all the same, and when no live record names a
repository it logs one line at info, `workflow: no live record of the project names a repository,
so the daemon serves no repository until an issue names one`, which is no fault. Once the API
serves, the daemon prepares each repository its records name, beside the boot: it reads both role
Apps' installations on it, its name and default branch, and Dispatch's webhook App on it.

- **A GitHub App's key is refused.** `prove the <role> App's key by reading its installations: …`:
  GitHub refused the App-level read of that App's installations, so the App's key or its id is
  wrong, or GitHub refuses the App. Correct the App's `app_id` or its key under `github_apps` in
  `legion.yaml`, and start the daemon again. An App installed on no account is no refusal: the
  daemon boots and logs it once.
- **A repository a role App cannot work.** A repository that a record names, and that a role App
  is not installed on or that GitHub does not have, never stops the daemon and changes no record.
  `legion state` prints a `repository <owner>/<name>: <why>` line for it, `legion state --json |
  jq .repositories.live` shows its `apps` and `readError`, and the log says it once (`GitHub's
  answer for a repository leaves it unworkable for now`). The daemon reads the repository again on
  its own, 30 s doubling to 10 min, and the line goes once GitHub answers that both Apps are
  installed. An issue on such a repository that the daemon does not record yet is not admitted,
  and the daemon says why on the issue: install the App, and move the issue to `todo` again.
  A reason that reads `the <role> App's installation on <owner>/<repo> could not be read: …` is
  GitHub not answering, not a missing App: the daemon reads it again on the same backoff. An issue
  handed to Legion on such a repository has nothing said on it, and the daemon recovers it from
  Dispatch's listing once GitHub answers, with nothing to move. A `child-release-stalled` notice
  that names such a repository says which parent to release first: the recovery records no child
  under a parent that is not `todo`.
- **A launch on an issue that names no repository.** `<KEY> names no repository: set the
  repository of <KEY>, or the default repository of project <PROJECT>, in Dispatch`. A claim an
  operator starts on an issue the workflow does not record works the repository Dispatch resolves
  for that issue (its own, else its nearest ancestor's in its own project, else the project's
  default), and this issue resolves to none. Set the issue's repository, or the project's default
  repository, in Dispatch, and start the claim again. The daemon refuses that launch alone and
  stays up. The same launch is refused, naming the cause, when Dispatch does not answer, when a
  role App is not installed on the repository, or when GitHub does not answer its read.
- **A stamped repository.** The daemon compares `projects.<KEY>.commit_issue_trailer_repos` with
  nothing at boot: the loader checks each name's shape and two names of one repository (the table
  above), and a pane stamps a commit when the repository it works is on the list. A misspelled name
  matches no repository, so no commit is stamped for it and no line says so: compare the list with
  the repositories `legion state` lists.
- **Records with no repository.** A log line `workflow backfill: a record is left as it is, without
  its repository columns, and the backfill tries it again` with the cause `Dispatch resolves no
  repository for it: set its repository in Dispatch`: a record written before the record carried
  its repository resolves to none. The boot goes on, the daemon tries the record again, 30 s
  doubling to 10 min and at each boot, and each launch of its issue is refused until it is filled.
  Set the project's default repository in Dispatch, or the issue's own.
- **A record whose work is elsewhere.** The same log line with the cause `Dispatch resolves it to
  <owner/name>, but its pull request #<n> is on <owner/name>` (or `its workspace <dir> is in
  <owner/name>`) `: set the issue's repository in Dispatch to …`: the issue worked in that
  repository, but its own repository or an ancestor's in its own project, set in Dispatch since,
  resolves it elsewhere. Set the issue's repository in Dispatch to the one the cause names, with
  the command it names; the daemon fills the record at its next try.
- **Agent Sandbox is missing.** The refusal names `the Sandbox CRD sandboxes.agents.x-k8s.io` or
  `the Agent Sandbox controller Deployment agent-sandbox-system/agent-sandbox-controller`, and
  whether the API answered 404 or 403. A 403 means the daemon's identity lacks the get the
  [RBAC list](/legion/legion/running-legion/#the-cluster) names.

  ```sh
  kubectl get crd sandboxes.agents.x-k8s.io
  kubectl -n agent-sandbox-system get deployment agent-sandbox-controller
  ```

- **The image probe refuses.** The daemon runs the worker image's plugin load probe and capability
  check in a probe Sandbox, `legion-probe-<project>-<digest prefix>`, and quotes the probe's log.
  The causes it names:
  - the image's plugin speaks another daemon contract than this binary: run the `legion` binary
    from the same commit as the image ([Upgrade](/legion/legion/running-legion/#upgrade));
  - the registry does not have the image (`… failed its probe: the registry does not have image
    <image>: …`, quoting the kubelet's `rpc error: code = NotFound … not found`): the configured
    digest was never pushed, or was pushed to another repository. Point the daemon at a digest the
    registry holds (`docker manifest inspect <image>` answers for one it has); if it does, and your
    nodes pull through a mirror, the mirror lacks it. The probe refuses this once the kubelet has
    met that answer on two pulls, within about half a minute; a pull refused for credentials, a
    network failure or a rate limit is retried instead;
  - an agent's model does not resolve (`task agent <name> … role <role> is not configured`), or its
    key does not work: name the role in your overlay's `modelRoles`, re-run `apply.sh`, and check
    the credential your `models.yml` reads;
  - the probe pod cannot mount the providers Secret (`… cannot mount the providers Secret
    legion-<project>-providers …`): create the Secret with every key `provider_keys` names;
  - the probe pod cannot mount a volume of your `runtime.kubernetes.pod` block that a `volume_mounts`
    entry mounts (`… cannot mount volume "<name>", which runtime.kubernetes.pod.volumes gives it from
    ConfigMap "<name>" …`, or `Secret "<name>"`, quoting the kubelet's `configmap "<name>" not found`,
    `secret "<name>" not found` or the key it could not find): create the object in the daemon's
    namespace, or fix the name or key in the block. The daemon refuses on the kubelet's first
    `FailedMount` (a volume no container mounts is never attempted, so never refused), minutes into
    the boot, and `legion probe-boot` shows the same refusal before a restart; a container waiting
    `CreateContainerConfigError` for an object its environment reads (`… cannot configure its
    container probe (waiting: CreateContainerConfigError) …`) has the same remedy;
  - the probe pod cannot mount a share of your `runtime.kubernetes.pod` block (`… cannot mount volume
    "<name>", which runtime.kubernetes.pod.volumes gives it from PersistentVolumeClaim "<claim>" …`
    or `… from NFS export <server>:<path> …`): the claim is missing from the daemon's namespace
    (`persistentvolumeclaim "<claim>" not found`), or the node's mount failed (`mount failed: …`,
    such as `mount.nfs: Connection timed out` for a server the nodes cannot reach, or `access denied
    by server` for an export it does not have). Create the claim, or check that the nodes reach the
    server and the export exists. `… could not start its container probe over its mounts, which
    gVisor could not read …` is a share the node mounted but cannot read: check the server's export
    and its NFS version. With two or more claims the refusal reads `… cannot mount PersistentVolume
    "<pv>", bound to one of the claims runtime.kubernetes.pod.volumes gives volumes <a>, <b> from …`:
    `kubectl get pv <pv> -o jsonpath='{.spec.claimRef.name}'` names the claim. A CSI driver's
    `Aborted`, `DeadlineExceeded`, `Unavailable`, `ResourceExhausted` or `Canceled` is left to the probe's
    budget while the kubelet retries it; a claim must be `ReadWriteMany`, since every issue pod mounts it from its own node;
  - the image names another NATS user than the daemon's seed: put the agents' seed in the providers
    Secret's `NATS_NKEY_SEED` key;
  - `capability <name> is missing: <detail>` in the quoted log: the image lacks a tool the capability
    check looks for (`chromium`, a language server, `go`, …), or an operator pod env such as
    `PUPPETEER_EXECUTABLE_PATH` names one that does not run. Rebuild the image from a commit whose
    Dockerfile carries it, or fix the variable; the worker-image workflow fails the same way on an
    image that lacks one;
  - `Succeeded without checking the capability list (its legion CLI predates the check)`: the image's
    `legion` is older than this daemon's capability check. Build the image from this daemon's
    commit.
  - `… does not take --session-id (omp-session-id=absent …)`, `… could not read whether its Oh My
    Pi … takes --session-id …` or `… its legion CLI predates the omp-session-id mark …`:
    `runtime.kubernetes.agent_secrets.exchange_audience` is set, so the daemon starts each new Oh My
    Pi role with `--session-id <id>`, and the image's Oh My Pi does not take that flag, or nothing
    shows that it does. The third message comes from an image whose `legion` speaks this daemon's
    contract but prints no `omp-session-id` mark. An image whose `legion` is older than this release
    is refused for its daemon contract instead (the first cause above). Use a worker image with an
    Oh My Pi from the cybermonklabs/oh-my-pi release `v18.18.6-sami.20261117-074351` or a later
    one, and a `legion` from this daemon's release or a later one, or unset `exchange_audience`.
    The Oh My Pi that this release's `.omp-pin` names is that release or a later one, so an image
    built on that pin passes.
  - `… refused role <role>'s Oh My Pi overlays: <file> cannot be read: …` (or `Oh My Pi refuses
    <file>: error: …`, quoting Oh My Pi's own error): a file `role_config_files` names for that
    role is not in the mount you gave it, or Oh My Pi cannot parse it. Add the key to the ConfigMap
    the mount serves (an `items` entry too, when the volume lists them), or fix the file or the
    path; `its legion CLI has no -role-config-files` is an image older than the key, built before
    this daemon's commit. Under tmux the boot gate refuses the same way: `boot gate:
    role_config_files.<role>: the <role>'s Oh My Pi would not start: Oh My Pi refuses <file>: …`.

  A model key that fails at boot refuses the boot even when the cause is a passing network blip,
  since the probe cannot tell the two apart. Start the daemon again once the cause is gone.

## An edited instructions file does not reach the workers

A running daemon reads the deployment's `instructions` file, and each declared arm's, again before
every launch, so an edit reaches each role at its next launch. A role that is running keeps the
prompt it launched with until then.

- **The daemon logs `legion daemon launches with the instructions it last read: the file no longer
  reads` at WARN.** The file `file` names was missing, unreadable or blank when a launch read it
  (`error` says which). Launches go on carrying the text the daemon read last. Fix the file: the
  next launch reads it again and logs `legion daemon read an edited instructions file`, or
  `legion daemon reads an instructions file again` when it holds the text the daemon kept.
- **The daemon logs `legion daemon launches with the instructions it last read: its copy could not
  be replaced` at ERROR.** The daemon read the edit but could not write its own copy under the state
  directory, which the prompt is composed from (`error` names the path and the cause). Launches go
  on carrying the old text while the old copy is still there. Never delete the copy yourself: while
  the write fails, each launch whose prompt reads that copy fails to compose it. For the deployment's
  copy that is every launch, the controller's included; for an arm's copy, the memory block's among
  them, it is each launch of a unit drawn into that arm. Fix what `error` names:
  - `permission denied`: give the daemon's user write access to the copy's directory.
  - `file exists`: a directory stands at the copy's path, so the old copy is already gone and each
    launch that reads it fails. Remove that directory.
  - `not a directory`: a file stands where the copy's directory should be. Remove that file.
  - `no space left on device`, `disk quota exceeded` or `read-only file system`: free space or
    quota on the state directory's volume, or remount it writable.

  The next launch writes the copy and logs the edit.
- **The daemon logs none of these lines, and the edit is still not in a new launch's prompt.**
  Under Kubernetes, check how the daemon's pod mounts the file: the kubelet updates a ConfigMap
  mounted as a directory, but never a file mounted by `subPath`, so the daemon goes on reading the
  text of its pod's start. The kubelet also takes up to its sync period, about a minute, to update
  a mounted ConfigMap.

The daemon logs each refusal once, so a launch with no new line carries the same text as the last.

## The daemon stops

On SIGTERM (`legion stop`, a rollout, a node drain) the daemon logs `legion daemon stopping`, with
`deciding` naming each claim whose decision is in flight and its event. It cuts short every
relaunch and suspension it started itself and, once it is ready, the boot steps still
running. A request in flight from the operator or an agent gets up to 8 seconds to finish, so a
suspension or stop whose agent is already exiting is recorded. An operator request that would
change a claim and that the daemon accepted before the stop began, but had not started deciding,
is answered `503` (`<request> refused: the daemon is stopping; ask again once it is back`); one
sent once the stop has begun gets the same 503, or finds no daemon listening once the daemon has
closed its API listener. Repeat either once the daemon is back. It logs `legion daemon stopped`
once it has recorded the boot's end. It waits at most 10 seconds for its own work before it records
that, so it stops well inside a pod's termination grace. It ends no agent: the next boot re-adopts
every pod or pane still running and relaunches each launch the stop cut short.

A signal that comes before the daemon is ready ends the boot step under way when that step runs on
the signal's context, as the plugin gate, the store's open, the GitHub Apps' key proof, the image
probe and the NATS and Dispatch readiness checks do; a step that runs on the boot's own budget, as
migrating the store does, is not cut short and runs to its end, within 30 seconds. A daemon with the
workflow (`dispatch_url` set) records its boot once its key proof has passed, before its image
probe and its readiness checks: a signal during the record leaves no boot, and a signal after it
leaves a boot it stamps as it stops, which `daemon.boots` counts; a daemon without the workflow
records no boot before it is ready. The daemon stops at the step the signal ended, at the next step
that runs on the signal's context, or once it is ready, and stamps any boot it recorded.

- **`legion daemon stopped draining the API`.** A request was still in flight after those 8
  seconds. The daemon cut it short, the caller got an error, and the next boot takes its claim up;
  repeat the request once the daemon is back.
- **`legion daemon stopped waiting for its work`.** Some of the daemon's work had not ended when that
  wait ran out, which takes a call into a process that does not answer; `deciding` names each claim
  whose decision was still running, with its event. The daemon stopped anyway, and the next boot
  takes those claims up.

## The controller

- **The daemon logs `controller not registered; run legion controller start`.** Nobody is running
  the controller. Start it ([Start the controller](/legion/legion/running-legion/#start-the-controller)).
- **The daemon logs `controller not registered; run legion controller start only under controller:
  operator; this daemon launches its own controller and relaunches it`.** The controller the daemon
  launches has not registered, or its session is gone. The line's `claimState` says where its claim
  is: `launching` while a launch is in flight, `failed` or `retired` while the daemon waits to retry
  it. For a launch that keeps failing, see "The daemon-launched controller keeps failing" below.
- **`legion controller start` is refused: `this daemon launches the project's controller itself
  (controller: daemon), so legion controller start has none to start`.** The daemon runs its own
  controller, as a pod in the cluster or a pane under tmux; reach it through Dispatch instead.
- **The daemon-launched controller keeps failing.** `legion claims list` shows its claim,
  `legion-<project>-controller`, and the daemon logs why each launch failed and when it retries a
  failed one. `kubectl -n <namespace> describe pod legion-<project>-controller` and its logs show the
  pod's own side. If the stopped controller's session was lost with its volume or wedged by a
  provider refusal, take its recorded session from the claim and run `legion claims forget-session
  --claim legion-<project>-controller --session <recorded session id> --operator-token-file <file>`.
  The daemon clears the claim's matching session record only; it does not read or change the session
  database, so its old row remains. Its keeper then retries the claim with a fresh session.
- **The daemon refuses to boot: `stop legion-<project>-controller, the controller an earlier boot
  under controller: daemon launched, since this daemon leaves the controller to its operator
  (controller: operator): …`.** `legion.yaml` was switched back to `controller: operator`, and the
  daemon could not stop the pod it launched before; the end of the line says why (most often the
  cluster refused the Sandbox's deletion). The refusal leaves the pod and its registration as they
  were. Fix the cause and start the daemon again, or set `controller: daemon` back, which re-adopts
  that controller with its registration, grants and wakes still working.
- **The daemon refuses to boot: `end the registration of legion-<project>-controller, the controller
  an earlier boot under controller: daemon launched, since this daemon leaves the controller to its
  operator (controller: operator): …` (or `read the controller record to end the registration of
  …`).** The daemon stopped its controller's pod but could not write the controller record; the end
  of the line is the store's error. Start the daemon again once Postgres answers: the next boot finds
  the claim retired and ends the registration before it serves anything. The record names the
  stopped pod's session until then, but no refused boot serves the state; it shows as the state's
  `controllerLocator` only if you set `controller: daemon` back before an operator boot succeeds.
  Nothing can act as that session, since the process that held its registration secret ended with
  the pod; the pod's Secret held no registration secret, only its boot token, which an operator's
  daemon refuses (409), and the launch's Envoy and Dispatch bearers.
- **`… the daemon answered 403 Forbidden: Invalid operator token — the operator token does not match
  the daemon's operator_token_file`.** Your `operator_token_file` holds a different value than the
  daemon's.
- **`could not reach the Legion daemon at <daemon_url>: …; is the port-forward running?`** Fix
  `daemon_url`, pass `--daemon-url`, or start the tunnel; the command never tries another address.
- **`… is readable by its group or others (mode 0640); chmod 0600 it`.** The operator token and the
  NATS seed must be readable by you alone.
- **`stdin is not a terminal: Oh My Pi would run headless print mode, …`** Run
  `legion controller start` at a terminal. With no terminal, Oh My Pi would run the controller's
  start command headless, after the daemon had already revoked the running controller, so the
  command refuses before it asks the daemon for anything.
- **`unknown key "<key>" in the controller configuration; …`** The controller reads its own small
  file, not `legion.yaml`; compare with `deploy/kubernetes/daemon/controller.yaml.example`.
- **The plugin refusal.** `legion controller start` probes your Oh My Pi before it asks the daemon
  for a controller credential, and refuses one that does not load Legion's plugin or loads one speaking another
  daemon contract. Install the plugin from the same image as the daemon.

Whether the daemon sees a controller:

```sh
legion state --config legion.yaml --json | jq .controllerLocator
```

## An issue does not start

The daemon answers this itself for every issue that is not working now, in `why` on the issue:

```sh
legion state --config legion.yaml --json | jq '.issues["<KEY>"] | {why, waitingLine}'
```

`why.state` is `claim_stopped` for a claim nothing will wake (the stranded claims below),
`waiting` for an issue that waits (in the admission line, as a merged issue in `verifying` whose close waits, or as an issue of `admission.active` whose next change's start waits for the head its last pull request merged), `blocked` for one a Dispatch link or an open
child below it holds, and `unlisted` for one the record holds in the workflow that stands in
none of the three admission lists; `why.reason` is the sentence. An issue holding an admission
slot carries no `why` unless it also stands in `admission.waiting` or `admission.blocked`, a
stranded claim names it, or its next change's start waits for the head its last pull request
merged: an answered root reads `waiting`, a next change whose record names no merged head reads
`waiting` until the record names the merged head (a merge recorded with its head, or GitHub's answer written onto the merge snapshot) or its start at the branch has run, and an issue at work whose worker runs, one `held` and a root
whose ask a person has not answered yet, which `waitingOn` answers for, read nothing. Neither
does an issue the record does not hold in the workflow (`done`, `backlog`, `icebox`,
`triage`). The daemon serves
`why` to a caller at contract 85 and above, which is where `waitingLine` gains `partPlace` and
the rest of the line's own members; from an older daemon, or an older pod, read the list that
follows.

Check, in order:

1. **The label.** The issue must carry the Dispatch label `legion`. A root without it is never
   admitted, whatever its status.
2. **The status.** A root runs from `todo`. In `triage`, a person's `legion` label is queued by the
   daemon, and the root moves to `todo` itself; a label a session set waits for the controller. A
   root the daemon recorded that a person moved back to `triage` is never queued again: it runs
   again only from `todo`. In `backlog` or `icebox` it does not run.
3. **The project and its repository.** The issue's project must be the daemon's, under `projects`
   in `legion.yaml`. The issue may name any `owner/name`. An issue
   whose repository resolves to none, or to one a role App is not installed on, is not admitted: the
   daemon says why on the issue (`Legion did not admit this issue: …`), once until the cause
   changes. For one that resolves to none, set the issue's repository (the issue header's
   Repository picker, or `dispatch issue-update --repo owner/name`), or the project's default
   repository, in Dispatch; for the other, install the missing App. Then move the issue to `todo`
   again. A child of a tree is told the same way, and the architect that owns its parent
   (the tree's architect when its parent is not recorded in the tree) gets a `child-not-recorded`
   notice.
4. **The slots.** When every slot is taken the issue waits its turn:

   ```sh
   legion state --config legion.yaml --json | jq .admission
   ```

   `active` lists the issues holding a slot, roots and children alike.
   `waiting` lists the issues in line, `trees` lists the roots of the live trees, `cap` is
   `admission_cap` (which counts only holders that are not P0), `p0Holders` counts the holders
   that are P0 outside `cap`, and `p0Bound` gives the P0 bound in force.
   A P0 issue needs no free regular slot and starts outside `cap` while below any P0 bound.
   A parent whose own first phase waits for its open children is in `blocked`, with each child it
   waits for.
   So is a parent in phase `awaiting_children`, whose phases had started: it holds no slot, `held`
   names it `awaiting_children`, and it goes on by itself once no child under it is open
   ([Concepts](/legion/legion/concepts/#trees-and-the-architect)).

   Each waiting issue's `waitingLine` says where it stands and why.
   `priority` gives the decision's band under priority first, not the issue's own priority.
   `partPlace` and `partLength` count within the same band and part.
   `holdsSlot` is true when the issue already holds a slot.
   The entry carries `since` for returned work, or `ownRank` and `rootKey` for a new start.
   The entry also carries `reason`, the daemon's
   own sentence. Plain `legion state` prints that sentence for the first ten waiting issues under
   the `admission:` counts, each line reading `<KEY> <place> of <N>, <part>: <reason>`, and then
   `and <N> more`. It prints `waiting line: none` while nothing waits, and `waiting line: the
   daemon sent no reasons at this caller's contract` where the daemon served this caller no
   sentence. Dispatch's delivery rank decides the order.
   Within each band, returned work stands before new starts, oldest first.
   Under board rank alone, there is only one band and `waitingLine.priority` is absent.
   Check `admission.rank.unread` or the `rank:` line if the daemon starts nothing from the line.
   The daemon waits for a current decision from Dispatch before it starts an issue from the line.
   It does not wait where `admission.rank.unread` says `Dispatch has no delivery-rank route: it runs a release before the reader release`.
   It then starts the line in the order it used before that release, priority first, and logs `delivery rank fallback` at each read.

5. **GitHub refuses its branch.** Before the architect starts, the daemon creates the issue's
   branch, `legion/<KEY>`, on GitHub in the issue's recorded repository at its recorded default
   branch, as the implement App, and again before the worker of each tree member's first step
   starts, so no agent's push is the one that creates it (GitHub can refuse that push on a large
   repository). A branch GitHub already has is kept as it is. While GitHub answers with a rate
   limit, a 5xx, a 401 or nothing, the architect or the worker waiting for it does not start: the
   daemon retries, backing off to about a minute, and logs each failure as an error whose `msg` is
   `outbox row failed`, with `kind` `issue_branch`.

   A refusal that a retry meets again ends the row instead: a 403 that is no rate limit, a 404, a
   409, a create's 422, a base ref that names no commit, or a branch name the deployment's
   private-name rules match. The daemon logs it once, records it, tells the owning architect once
   for each generation (a `branch-refused` notice), and starts the issue's roles without the write,
   so the first push makes the branch. The daemon logs the refusal for good like this:

   ```text
   {"level":"ERROR","msg":"outbox issue branch refused for good and dropped, and its architect is told once a generation","row":81,"issue":"WIDGETS-12","write":"create","refusal":"forbidden","told":true,"error":"create the branch of WIDGETS-12, which its roles' starts wait for: create refs/heads/legion/WIDGETS-12 on acme/widgets at <default branch's commit>: GitHub answered POST /git/refs with 403: {\"message\":\"Resource not accessible by integration\",…}"}
   ```

   `legion state` lists the refusal in its `refused issue branches` block. Fix what GitHub names,
   such as the implement App's permissions or a ruleset on `legion/*` branches. The issue's next
   branch row, at its next change or its next run, then clears the refusal from `legion state` once
   a create ends with no error — the branch it makes or one the roles' first push made already
   standing — or a next change's move writes the branch.
6. **Someone else holds it.** A root's architect's first act is to claim the root in Dispatch.
   When a person or another session already holds that claim, the root's architect starts nothing
   and asks the holder, on the root, to release it or take the issue back; the tree keeps its slot
   meanwhile. A child's own architect claims nothing in Dispatch.

## A tree waits on a person

When a root's architect asked a person a question on the root and nothing else of its tree runs,
its phase is `awaiting_person`: it keeps the slot it took when the daemon started it, while its
architect stays live to read the person's comments and replies. Read the wait:

```sh
legion state --config legion.yaml --json |
  jq '.issues["<KEY>"] | {phase, waitingOn, designGate, gatedSteps}'
```

`waitingOn.kind` is `ask` for a wait on a question, with `waitingOn.ask` the question, or `gate`
for a wait on the spec's approval, with `gateVersion` and `artifactId`; `since` is Dispatch's time
of the hand-back the wait began at. `answeredAt` means the wait was answered, and `answeredBy`
names how — not always by a person: `ask` or `reply` (a person's act on an ask of the root),
`changes_requested` (a person's changes request on the spec), `version` (a newer spec version once
the approval request is on the architect's turn), `closed` (a session or anyone else who is not a
person closed the question), `turn` (a session handed it back to the agent's turn), `retracted`
(Dispatch's settlement), and `approved` also when the spec's gate stands open with nobody's
approval on a deployment that gates no step, or when the last gated step was taken out of
`gates.design` while the root waited on it. The root is in `admission.active` throughout, since an
issue in `awaiting_person` keeps its admission slot
([Admission and the `legion` label](/legion/legion/concepts/#admission-and-the-legion-label));
once it is answered it stands in `admission.waiting` too,
within its band of Dispatch's delivery rank, among the issues whose work came back, oldest first, until the pass that resumes it. That resume
takes no further slot, so it happens however full the cap is, whether or not the design gate has
opened. While the root stands in the line, `waitingLine` on the
issue gives its place in the line and the line's length, its `part` `returned`,
its `kind` `answered`, its `holdsSlot` true and a `reason` saying a person answered it and that it holds
its slot already, and its `why.state` is `waiting`.
`waitingLine.priority` gives the decision's band only under priority first.
If the decision is not current, the daemon lists the waiting issues but starts none of them from the line, this resume included,
and the root's `reason` says that the daemon starts no issue from the line until it reads Dispatch's delivery rank decision.
Where Dispatch serves no delivery-rank route, the daemon resumes the root in the order it used before the reader release,
and the `reason` says that Dispatch serves no delivery-rank route, so the line takes the order before the reader release.
Nothing is sent to its architect about
the wait, and the daemon resumes the root by itself on that pass, so neither the
place nor the wait is anything to act on.
Do not park it or
start it by hand. Without `answeredAt`, check, in order:

1. **The question is still with the person.** `dispatch read <KEY>` shows the root's asks. A
   person's answer, resolution or reply on any ask of the root wakes it, whichever ask the wait
   names, and so does their approval or changes request of the spec, or the spec's gate standing
   open (`designGate.approvedVersion` equal to `currentVersion`) on the next admission pass. A
   question Dispatch retracted or a session closed, or one a session handed back to the agent's
   turn, wakes it once nothing else is with the person. An agent's answer or resolution of another
   ask never wakes it, nor does a person's act from before the wait began.
2. **The hand-over label.** A root whose `legion` label was taken off is not resumed: the daemon
   takes it out of the workflow (`phase: done`) and tells nobody; `legion state` shows the root at
   `phase: done` beside the status it ran with. Put the label back and set the root to `todo` to
   queue it again.
3. **The Dispatch claim.** `dispatch read <KEY>` shows `Claimed by:`. A claim held by a person or a
   session outside the tree stops the resume and takes the root out of the workflow the same way:
   Legion never resumes work another owner took. Release the claim, then `todo` with the label
   queues the root again.
4. **An answer the daemon never saw.** When `dispatch read <KEY>` shows the person already
   answered after `since` and none of the above holds, the answer's event never reached the
   daemon, and nothing re-reads a waiting root's asks until the next boot. Restarting the daemon
   (`legion restart`) catches the root up from its catch-up cursor: the boot applies the root's
   Dispatch event log after the cursor, with the root held until the whole window is in, then
   decides it once. A restart does not read an answer recorded before the root's first catch-up
   on this release, for a root recorded before the catch-up cursor existed and given no work
   since: that first catch-up only sets the cursor to the issue's latest sequence and replays
   nothing, and a boot whose read of the root Dispatch refused leaves it with no cursor, so the
   next boot's catch-up is that first one. In that case, or without a restart, have the person (or
   anyone acting as them) add a reply in the thread of any ask of the root, one that leaves the
   turn with the agent: that new act wakes the root on its own event.

A root whose architect registered its spec while the approval request waits on the person is in
`awaiting_person` with `waitingOn.kind` `gate`, once nothing else of its tree is at work; one still
`admitted` waiting on its design gate stays there for one of the reasons above, or because
Dispatch shows the request on the architect's turn (a reply or a newer version since the request),
when the architect has nothing handed to the person.
It keeps its slot there,
unless its gate has opened once and it waits on another issue
([Admission and the `legion` label](/legion/legion/concepts/#admission-and-the-legion-label)).
A root waiting on its gate at a daemon's deploy
is recorded as waiting at that daemon's first boot, keeping its slot. The gate stays closed until a person approves the
spec at its current version; `designGate.approvedVersion` is `null`, or lower than `currentVersion`,
until someone approves the latest version from the document's header or the Inbox. An approval of an
earlier version does not count: the spec changed since. The gate holds the tree's start and its
merger's start, and work already in flight goes on. `gatedSteps` carries one entry for each step
that holds the tree, each with its own `artifactId`, `currentVersion`, `approvedVersion` and
`status` (`unregistered`, `waiting`, `approved`, `changes_requested`, `open_on_basis` or
`pending_on_basis`): one per step `gates.design` lists, then `criteria` where the deployment's list
names `spec` and not `criteria` and the root registered its Verification document. The tree waits
until every entry reads `approved` or `open_on_basis`, and `designGate` beside it is the `spec`
step's record alone.

A root whose architect wrote its spec as a view on an ancestor can register the step on that
ancestor's approval. Then the step reads `open_on_basis`: it is open, and no person approved the
root's own version. `basis` names the ancestor `issue`, its `artifactId`, the approved `version`,
the `approver` and `approvedAt`, and `approvedVersion` is the root's version that its architect
registered. A step that reads `pending_on_basis` is closed until a person approves the ancestor's
version that `basis` names; `basis.askId` is the open approval request, so read that request on the
ancestor, not an approval request on the root. On a root, `treeRuns` says whether its tree runs:
`false` on a root that lingers, or that waits in the line for its tree to open after a
re-admission, whatever its architect's claim reads.

## A parked tree did not come back after a decision

A root in `backlog` or `icebox` runs again when a person sets it to `todo` with its `legion` label
on, when a person asks the controller to start it, when a person approves its spec and it keeps its
`legion` label and has no parent or a parent of another project (the daemon then sets it to `todo`
itself; an approval Dispatch
carries from an earlier one does not count, and neither does an approval the daemon applies after
the root's status changed again, because it reached the daemon late or the operator replayed it),
or, when the controller parked it for a hold of its own, once the controller judges that a
person's decision gives its work a next step or its walk finds the hold's cause gone or its event
happened. The controller marks such a park with a comment on the root that begins
`Parked by Legion while it waits on:`. First find whether the daemon relayed the decision. Its
JSON log names the issue and the root on each of these lines but one, which the list says:

- `outbox parked decision sent to the controller` or `workflow: a person's decision on a parked
  tree goes to the controller`: the daemon queued the decision for the controller, which receives
  it once a session holds the controller's claim. A changes request's publish first asks again
  whether the person's approval followed it; when it did, the row ends with `outbox relayed changes
  request finished without publishing: the person's approval followed it`, which names the
  approved version, and the controller is not told. When that approval sets the root back to
  `todo` before the row runs, the re-admission's clear of the tree's generation ends the row
  instead, with `workflow: a queued changes request finished unpublished at its generation's
  clear: the person's approval followed it`, which names the approved version too.
- `workflow: a person's approval of a parked root is older than a change of the root's status; the
  root is not queued as their handover` (a warning with `approval_seq`, `status_change_seq` and
  `controller_told`): the root's status changed after a person approved its spec, so the approval
  queues nothing. `approval_seq` is the Dispatch event of the approval, and `status_change_seq` is
  the later event that changed the status. `controller_told=true` says that the controller also
  got a parked decision whose reason says this. For a root the daemon does not record,
  `controller_told` is `false` and the warning is the only notice. Set the root to `todo` to run it.
- `outbox parked decision not relayed: the person's approval followed it`: the person approved
  that version or a later one after the decision, so the controller is not told of a decision the
  approval replaced. The line names the approved version. The same rule ends a changes request
  queued for a tree's own architect, with `outbox changes request finished without publishing:
  the person's approval followed it`, the one line here that names the issue and not the root.
- `outbox parked decision not relayed: the gate no longer holds the approval it reports`: the
  decision is an approval, and the gate holds it no more: a later changes request cleared it, or
  another document was registered on its step. The line names the approval's version.
- `outbox parked decision not relayed: a newer changes request of its document replaced it`: a
  later changes request of the same document is kept under the same reference, so the controller
  is told that one and not this one. The line names the reference and the version.
- `outbox parked decision not relayed: it names no person`: the gate opened on a deployment that
  gates no step, so no person made the decision.
- `outbox parked decision not relayed: its root is not parked` or `workflow: a decision on a
  lingering root someone moved back into the workflow is not relayed`: someone moved the
  lingering root back to a status of the workflow (`in_progress` and the like), so it is nobody's
  parked tree.
- `outbox parked decision not relayed: its tree hears it` or `outbox parked decision not relayed:
  its root has no record`: the tree runs and its architect hears the decision, or the daemon keeps
  no record of the root.
- `outbox parked decision handled before under this key`: the same notice came through again (a
  re-held copy, or a run of its row again); the first line logged under that key says what became
  of it.
- `outbox parked decision kept for its root's start, which waits for its slot` or `workflow: a
  person's decision on a tree waiting for its slot is kept for its architect's start`: the root was
  set to `todo` already, so no controller is told, and its architect's start names the decision.
  The daemon keeps the decision under the issue it was made on, so the architect it is owed to is
  the one of the tree that issue stands in now: a child handed over into a tree of its own, an
  orphaned child and a queued root adopted into a live tree each take what was decided on them
  with them. It is kept until the one start or catch-up that names it has told an architect of
  that tree — a catch-up at its publish, a start's task at the moment the turn that takes it
  starts — and one that reaches no architect hands it to a fresh catch-up of that tree's current
  architect (`outbox start finished without giving its claim the task; the decisions it named are
  handed over`), or leaves it for the next start while the tree is parked.
- `supervise: the root of this task's tree has no architect to hear it; the task stays pending`: a
  root architect's start task met a parked, lingering or waiting tree. It is sent when the tree's
  next start runs; nothing to do.
- `supervise: this held task is written again as the record stands at this send, without any item
  that is no longer this tree's to tell now`, or `supervise: nothing this held task named is this
  tree's to tell now; it is retired rather than sent`: while the task waited, the record moved under
  what it named, and the send writes it again from the record as it stands then.
  It drops an item for reasons such as these: the person's later word superseded it; the step's
  gate now stands open while it holds the kept approval it named, opened by the person's approval
  or by an ancestor's approval while the gate keeps the person's apart, so no approval is owed for
  it; the step of the kept approval it named was told open and a newer version of its document
  still owes Dispatch's digest, so the send withholds that approval and keeps it for the tree's
  next start or ready, which names it once the digest reports the approval not current; the
  deployment no longer gates the step of that approval; or it was decided on an issue that left
  this tree. A rewrite can also drop nothing, where the kept approval it names is now named at a
  later version of its document. What left is owed to the tree it stands in now, whose architect
  is written a catch-up naming it at once; nothing to do.
- `workflow: a session's reply on a parked tree is not relayed`, `workflow: a session's answer or
  resolution on a parked tree is not relayed`, or `workflow: a session's decision on a tree waiting
  for its slot is not kept`: an agent wrote it. It stays on the ask for the person who asked.

Then read the controller's comment that begins `Parked decision read:`, on the root and on the issue
where the decision was made. For a question, it is a reply on the question's own ask, which answers
it or says that `todo` on the root brings the architect back to answer. It says what the controller
judged. The tree stays parked when the park is not the controller's own hold, the park with its
`Parked by Legion while it waits on:` comment beside it: a person's park, another agent's session's,
or an operator's `legion issue status` (the comment names who, and the tree runs when a person sets
it to `todo`, approves its spec when it has no parent or a parent of another project, or asks the
controller to start it). It stays
parked too when the decision is older than the park, when the root is `done` or `triage`, or when
the decision only questions the work. When the controller was down, its next start walks the parked
roots. That walk reads only the last 10 events of each issue. The walk runs at each start and on
each `tick`, and its `todo` on the controller's own hold comes with a comment that cites the mark.

## An issue is held

**A provider's failure almost never holds the issue.** A turn that ends in an error the model's
provider returned keeps its task: the daemon sends the same task to the same session again after 30
seconds, then 60, then 120, doubling to at most 10 minutes between sends, with no attempt limit and
no new session. Each such turn logs the warning `supervise: the turn this task's prompt ran ended
in a provider error; the task is kept and sent again`, which names the model, the HTTP status and
whether the provider marked the error retryable, and the send that follows it logs `supervise: this
provider error can clear; the task goes to the same session again after a wait`, with the attempt
and the wait. The re-sent prompt tells the agent the turn stopped, names the HTTP status the
provider answered when it answered one, and carries none of the provider's own words. A content
filter is sent again because Oh My Pi's router has already cooled the model that refused, so the
next prompt goes to the next model of its fallback chain that is not cooling
([Starting fresh when a session is lost or wedged](https://github.com/sjawhar/legion/blob/main/docs/kubernetes.md#starting-fresh-when-a-session-is-lost-or-wedged));
a 429, a 408, a 401, a 403, a 5xx and an error the provider answered no status for are sent again
too: a credential error is the fleet's rather than this claim's work, so it climbs the ladder like
any other and the `provider-errors` notice at six (below) is what tells a person. A session that
reached Oh My Pi's cost cap (`session.maxCost`; Oh My Pi gives the result the code `cost_cap` and
sends no request) climbs the ladder too: the re-sent prompt and the notice name the cost cap, and
the next send after a person raises the cap goes through. A turn that no model the session may
use can serve (Oh My Pi's router gives the result the code `no_route` and sends no request: each
model of the chain is above the effort cap or held back by spent usage or a usage reserve) climbs
the ladder too, and the re-sent prompt and the notice name `no model this session may use can
serve its turn (no_route)`. pi-legion reports such a run, and any run Oh My Pi ended before its
first request with no reply, as refused, so a clean report no longer ends the run of errors before
the notice at six. A newer
task for that claim replaces the one the error took back and is sent at once, so it does not wait
out a ladder that reaches ten minutes a step; while that claim's session is being compacted it
waits for the compaction's end instead, as everything the claim is owed does. An update round
waits for none of this: the daemon publishes the round's message to the role's own topic, and the
round ends at its bound whether or not a turn of that role succeeds.

**One provider error holds the issue**, for its architect: an error whose HTTP status is a client
error, 400 to 499, that is none of 401, 403, 408 and 429, and that is no `cyber_policy` refusal
(below). A malformed request is the case it exists for. The claim fails with `why` reading
`a provider error that cannot clear ended this claim's turn: <cause>`, where the cause names that
status, and the hold is the architect's to retry or escalate as any held phase is. The claim's own
record carries that failure under the cause word `provider_error`, with the same sentence as its
`detail`.

**OpenAI's `cyber_policy` refusal clears, whatever status it came with.** Oh My Pi gives that
refusal of the session's content the code `cyber_policy` (a gateway relays it as a 503 or a 400,
and a request Oh My Pi held after such a refusal carries none). Oh My Pi's router serves the
session's next run on the next model of its `retry.fallbackChains` that is not cooling, in the same
session, and pi-legion reads the refusal as a content filter, as it reads every provider's: where
Oh My Pi left a refusal where it is, pi-legion records it with Oh My Pi
(`ctx.models.recordFailure`) and makes no switch of its own. Oh My Pi cools every OpenAI route
for `retry.cyberPolicyCooldownMs` (one hour by default) and sends no request to one while that
cooldown runs; the first run after it ends serves on the session's own model again. Nothing else
ends that cooldown (dispatch://LINUX-2296/comment/7ff463a6-225f-4e14-9e4b-3f213e7eff98): no prompt
of the daemon's, no message and no input. pi-legion keeps no cooldown and no deadline, and makes
no return of its own. The daemon sends the task again on the ladder above, as for every error that
clears, and the re-sent prompt and the `provider-errors` notice name `OpenAI's cyber_policy refusal
of this session's content`. The return sends the session's history to OpenAI again, the refused
content included, so a session OpenAI refuses again falls back again and cools again. The cyber_policy
ladder that retried the refused request four times inside the turn is removed, with its
`LEGION_CYBER_POLICY_*` settings.

**A claim a daemon before this release failed under `cyber_policy` is retried as any claim a
provider error failed.** One rule holds for every model fallback
(dispatch://LINUX-2296/comment/7ff463a6-225f-4e14-9e4b-3f213e7eff98):
the turn goes on in the same session on the next model of the chain, the model that failed waits
out a cooldown, and only the end of that cooldown sends the session back to it. That daemon failed
such a claim and held it: it refused every start of its own of the claim, and launched its agent
again only for a start someone decided, in a new session. This release holds no claim. Store
migration `20261205174728_release_cyber_policy_holds` clears `claims.held_for`, so each claim that
daemon held reads as failed under `provider_error`, with its session and its failure sentence, and
every start retries it on that session: a role's next phase start, a child architect's next phase
start, the starts a re-admission gives the tree's members, a production check's look, the
architect's `retry_or_escalate` of the held phase, the operator's `legion claims retry`, and the
keeper of the daemon's own controller. Its `worker-died` notices promise the same start as any
failure's. The same migration takes the outbox key `decided`, which that daemon wrote on a start
someone decided, off each queued start, since this release refuses a row that carries it.

**A rollback past this release holds nothing it released.** The column `claims.held_for` stays,
empty on every row, so the release before reads each released claim as failed under
`provider_error` and holds none of them, and reads a start with no `decided` as one nobody decided.
A claim that release fails under `cyber_policy` after the rollback it holds again, and this release
reads that claim as failed under `provider_error` once it is back, since it reads no `held_for`.
That release also writes `decided` on each start someone decides, which this release refuses. The
migration's way back deletes its version row alone (`docs/rollbacks/20261205174728_release_cyber_policy_holds.md`),
so the roll-forward runs the migration again and takes the key off, and clears `held_for`, again.

**A turn that no prompt of the daemon's ran** — a phase reminder the plugin starts itself, an Envoy
message, a background job's result — has no prompt result, so the daemon judges it from the
plugin's turn-outcome report, which carries the HTTP status the provider answered, the code
`cyber_policy` where Oh My Pi's own classifier marks the refusal as one, and marks the turn
`unprompted`. The same rule holds: a status that cannot clear fails the claim at once, with `why`
reading `a provider error that cannot clear ended a turn this claim's agent ran with no prompt of
the daemon's: <cause>`, holds the issue under the cause word `provider_error`, and so ends the
plugin's reminders. Any other refusal fails nothing, the code `cyber_policy` whatever its status
among them, and one whose report carries no status and no code, and logs `supervise: a turn that
ran no prompt of the daemon's ended in a provider error`; the reminders keep their pace of one
every 5 minutes, and the turn counts in the claim's run of provider-error turns below. Nothing is
sent again for such a turn: it carried no task.

**After six turns of one claim in a row have ended in a provider error**, whether a prompt of the
daemon's ran them or not, the daemon tells once, as `provider-errors on <KEY>`, with the run, the
model where the prompt's result named one, and the cause
(`supervise: a run of turns that ended in a provider error; it is handed to ProviderErrorRunReached`).
A run of a phase worker's claim is told to the architect that owns the issue and to the project's
controller, a run of the tree root's architect's own claim to the controller alone, and a run of a
child's own architect's claim to the architect above that child and the controller. Nothing is held
and nothing is stopped by that count. A prompt's task is still kept and still sent again on the
ladder, and the notice says so; a turn that no prompt of the daemon's ran carried no task, so
nothing is sent again for it, the reminders keep their pace, and a notice whose sixth turn was such
a turn says that the daemon sends no task again for it. The run goes back to zero three ways: at a
turn of that claim that ends with no provider error, at a compaction of its session that ran
(`legion claims compact`, or the controller's `compact`; one Oh My Pi refused or skipped resets
nothing, since the session is as it was), and when the claim's recorded session is forgotten, by
`legion claims retry --fresh-session`, the controller's `fresh_session` or
`legion claims forget-session`.
Only after one of those can another notice go. The notice is the claim's own — the issue and the
role that names it — so two claims of one issue each get a notice of their own, and in a provider
outage every claim that reaches six is told.

**When the store refuses a write of a claim**, the daemon tells once, as
`claim-write-refused on <KEY>`, with the claim's role and generation, the store call, the state the
claim's row holds, the state the daemon tried to write, the SQLSTATE and the constraint. A refusal
the store made itself has no SQLSTATE and names the store's rule as the constraint: a value the
store refused before it sent a statement, or `other-delivery`, a retirement the store refused
because the claim's row holds another delivery than the one the retirement deletes. The daemon
keeps none of the refused decision: it reads the claim again from the store,
so its memory holds what the store holds, and it asks the agent for its state before it sends the
agent anything (`supervise: a claim write the store refused` and `supervise: the claim was read
again from the store after a refused write`, in [A pod does not come up](#a-pod-does-not-come-up)).
A refusal of a phase worker's claim is told to the architect that owns the issue and to the
project's controller, a refusal of the tree root's architect's own claim to the controller alone,
and a refusal of a child's own architect's claim to the architect above that child and the
controller. A refusal of the controller's own claim is told to nobody, and its log lines are the
whole record. A second refusal of the same claim at the same generation, with the same SQLSTATE and
constraint, tells nobody, after a restart too. The notice's reason says what each reader does. The
architect acts only when the role stays stuck for more than one probe interval
(`probe_interval_seconds`), and then sends the claim and the notice to the controller in a comment
that mentions the controller's role. The controller treats the refusal as a defect of the daemon:
it finds the two log lines of the claim and files the defect with the claim, the SQLSTATE and the
constraint, as it files a clear defect.

**When the memory guard of the controller's own pod ends one of the controller's programs**, the
controller is told of that kill, as `memory-guard-kill on <PROJECT>`, under the project key as a
`tick` is (`workflow: the controller whose program the memory guard ended is told why`). The
notice names the program by its executable, with none of its arguments, and its pid, the memory
it held, the pod's reading and the pod's limit. The controller's session and the pod's other
processes go on; nothing is held. Each kill is a notice of its own, and a report the launcher
sends twice is still one notice. The notice's own reason tells the controller what to do: not to
run the same program again unchanged, but to bound its output or send heavy work where the
deployment's instructions say. An `eval` cell of the controller that answered
`Kernel died during execution; completion is uncertain` at that moment is that kill.

When an agent's budget runs out (launches that failed, deaths with work outstanding, prompts it
never took a turn on) the daemon stops relaunching it and holds the issue. The daemon logs JSON
lines, and the one to look for is the error whose `msg` is `supervise: claim failed`, whose `why`
says which budget ran out (`launch failures ran out`, `deaths with work outstanding ran out`,
`prompt retirements ran out`):

```text
{"level":"ERROR","msg":"supervise: claim failed","why":"launch failures ran out","launchFailures":3,"deaths":0,…}
```

The log is no longer the only place that cause lives. The daemon keeps it on the claim itself, as
`failure`. Its `cause` is one word out of `launch_refused`, `died`, `never_registered`,
`stale_plugin`, `prompt_retires_exhausted`, `provider_error`, `cyber_policy` and `unrecorded`, the
last for a claim that failed before this release. Beside it stand `detail`, the sentence the log
line wrote, `at`, the moment it failed, and `attempts`, the four counts. A claim carries the record
from its failure until it is given another run. The issue's architect reads it with the `legion`
tool's `read_record`, the project's controller with `read_state`, and an operator with
`legion claims list`, which prints the cause word after the claim's state word and `-` for a claim
the daemon holds no cause and sentence for, or with `legion claims list --json` for the whole
record.

**A launch the shared public leak check refused** has a sentence of its own on the claim, as
`leakCheckCause`. Under the Kubernetes runtime the daemon reads that check at the tag the worker
image pins, from the repository the deployment names (`LEGION_LEAK_CHECK_REPOSITORY` and
`LEGION_LEAK_CHECK_MANIFEST_SHA256` in the daemon's environment, or `leak_check.repository` and
`leak_check.manifest_sha256` in `legion.yaml`), and pushes it to the pod's launcher, which installs
it before any role of the pod starts
([Worker image](https://github.com/sjawhar/legion/blob/main/docs/kubernetes.md#worker-image)). A
deployment that names no check runs none: the daemon logs `daemon: the deployment leak check is
not configured` once at boot, and no launch is refused for the check and no claim carries this
sentence.
A start whose check could not be installed is not sent, and it is charged as a launch failure, so
a claim that keeps meeting it fails with `launch failures ran out: <the refusal>` and the cause
word `launch_refused`, or `died` where the refused launches were the relaunch of a process that
died. The sentence is the reason:

```text
the shared public leak check could not be installed: <what happened>
```

Every launch try sets it: to that sentence when the check refused the try, and to nothing when
the try started or failed for another reason. It is not cleared while the claim waits between
tries. It shows in `legion state --json`, `read_state` and `read_record` for a workflow role's
claim, and in `legion claims list --json` and the last column of `legion claims list` for every
claim. The project's controller is on no claim view of the state, so its sentence shows in the
listing alone. What follows the colon says where to look. Each sentence names the repository the
deployment configured (`leak_check.repository`, or `LEGION_LEAK_CHECK_REPOSITORY` in the daemon's
environment), written `<owner>/<repository>` below, and its owner, `<owner>`:

- `the daemon runs with no GitHub App, so it cannot read <owner>/<repository>`, or `the daemon
  could not mint its read-only token for <owner>/<repository>: …`: the daemon's GitHub App
  configuration, and the implement App's installation on `<owner>`.
- `GitHub refused the daemon's implement App the reading permissions on <owner>, …`: what the
  account grants the implement App's installation on `<owner>`. The read lease needs contents,
  pull requests and metadata read. The daemon asks for no wider token in its place.
- `GitHub answered the read of <owner>/<repository> at <tag> with HTTP <status>…`, or `the
  tarball of <owner>/<repository> at <tag> …`: check that the tag the worker image pins exists
  in that repository and holds its `leak-check` directory.
- `the daemon could not read <owner>/<repository> at <tag>: …`, `the daemon's read of
  <owner>/<repository> at <tag> did not finish within <bound>`, `the daemon could not ask
  GitHub for …` or `the daemon could not slice the check it read at <tag>: …`: the daemon's own
  connection to GitHub, or what GitHub sent. The daemon keeps no failed read, so the next launch
  reads again.
- `the start stopped waiting for the daemon's read of <owner>/<repository> at <tag>: …`: the
  launch reached its own bound before the daemon's read ended. The read goes on, and the next
  launch takes what it read.
- `the pod asked for the tag "<tag>", which is not of the published shape leak-check-v<n>`: the
  worker image's `ARG LEAK_CHECK_TAG` holds another shape of tag.
- `the pod's launcher did not answer the install of <tag> within <bound>`: the launcher's install
  took longer than the push's bound. The install goes on, and the next launch is answered at once
  when it is in place. The pod's log then shows `launcher: installed the shared public leak check
  <tag> at /legion/scratch/leak-check, served by the daemon (sha256 …)`: in the `roles` container
  of an issue pod, behind the role's prefix, and in the `controller` container of the
  controller's pod.
- every other sentence the pod's launcher gives, such as `the pod's launcher could not unpack the
  check the daemon served: …`, `the served check did not answer: …`, `the staging directory could
  not be made: …` or `the staged install could not be moved to …`: the launcher could not unpack,
  verify or move the check into place on the pod's disk. The sentence on the claim is the whole
  record, because the launcher writes no log line for a refusal.

**A pod launch whose system prompt is too large for one start frame** is refused before anything
starts, and its claim fails at once, charged no launch failure, since every try would compose the
same text from the same files. The prompt reaches the pod's launcher in one frame, which holds at
most 1048576 bytes. The daemon logs the error `supervise: the role's system prompt is too large
to launch; failing the claim, charging no launch failure`; the claim's `failure` carries the cause
word `launch_refused` (`died` where the refused launch was the relaunch of a process that died)
and a `detail` reading `launch refused, charged no launch failure: …: the <role>'s system prompt is
<N> bytes, and the start frame that carries it to its pod's launcher would be <F> bytes, larger
than the 1048576 bytes a launcher reads in one frame`, the part before the sentence naming the
claim and the launch step that measured the frame, and its `lastStartFailure` carries the same
sentence, both read with `read_state`. Cut the prompt: the deployment's instructions, the role's
prompt, or an experiment arm's instructions.

Once the cause is fixed, `legion claims retry --claim <token>` starts a failed claim again. The
daemon launches a claim that has not failed yet again on its own, after the backoff below.

Before the `supervise: claim failed` line come `supervise: launch failed` or `supervise: process
died` warnings, one per attempt, each but the last followed by `supervise: waiting before the
next launch`: the tries are spaced by
a backoff (1–2 s, then 2–4 s), so a fault that lasts a moment cannot spend the whole budget. Under
the Kubernetes runtime, a launch whose requests the API server answers overloaded (a 429, or a 5xx
such as `etcdserver: throttle: too many requests`) waits the server out and is charged nothing;
its `sandbox runtime: the API server answered a launch's request overloaded` warning comes first,
and the launch fails only when the server is still overloaded at the launch's own deadline. The
state shows it too:

```sh
legion state --config legion.yaml --json | jq '.issues["<KEY>"] | {phase, holdReason, heldFrom, architect, workers}'
```

`phase` is `held`, `heldFrom` names the phase the hold took the issue out of, and the failed
claim's `state` is `failed` with its `failure` beside it. A phase worker held for its failure is
its architect's to retry or escalate, and `holdReason: "escalated"` means it went to the
controller. A hold whose `holdReason` is `task-stopped` (its owner stopped its task, or a step
failed with no earlier step of the type implementation to take its work back, which stops the
task) or `children` (a parent waits, after its last step passed, for the issues beneath it, the roots that
rest on its approval or its open Dispatch children, and the refusal names which) is no failure,
and a retry of it is refused with `TASK_STOPPED` or `HELD_FOR_CHILDREN`. A root's
architect that failed (`architect.state` is `failed` on the root) leaves nobody to act on the
notices that come to it, and the controller is woken. Unless the root's `phase` is `done`, it
restarts the tree when it finds no cause or the cause is gone, and asks a person whether to park
it when the cause stays. A child's own architect that failed holds nothing and wakes no controller:
the architect above it is told with a `worker-died` and takes the child's notices, and the child's
next phase start starts it again. What brings a root's architect back depends on where its tree
stands:

- **Its tree runs and does not linger:** `legion state`'s `claims nothing will wake` line
  names the architect under `failed, retry`. Retry it, as [A tree does not move after a
  restart](#a-tree-does-not-move-after-a-restart) shows: the daemon relaunches it on the session
  it kept, or on a new one once supervise's `forgetSession` has dropped that, with fresh budgets,
  and the tree carries on at the generation and phase it stands at.
- **Its root is parked or lingers, or the controller restarted the tree** (`backlog`, then `todo`
  once the root's claims have stopped, in that turn or at a later walk of the parked roots, as
  `skills/legion-controller/references/session.md`, "Restarting a root", says): leave the claim as
  it is. The tree's re-admission retries it at a new generation; a retry by hand would run it
  outside the admission cap, and it would be sent no catch-up. To restart the tree by hand, write
  the same pair, each at the `last_seq` of a reading made right before it: the `backlog` write
  moves the root's `last_seq`, and so do the tree's roles as they stop, so read it again before the
  `todo`, once `legion state` shows the root's claims stopped.

  ```sh
  dispatch api --path /api/v1/issues/<KEY> | jq .last_seq
  legion issue status <KEY> backlog --sequence <last_seq> --config legion.yaml --operator-token-file operator-token
  dispatch api --path /api/v1/issues/<KEY> | jq .last_seq
  legion issue status <KEY> todo    --sequence <last_seq> --config legion.yaml --operator-token-file operator-token
  ```

`legion claims retry --claim <token>` relaunches a failed architect on its session with fresh
budgets, or on a new one once supervise's `forgetSession` has dropped that, and retries a failed
phase worker whose issue is held for that worker's own role by applying the held phase's retry,
as its architect's `retry_or_escalate` would. It reaches a retired claim as well as a failed one,
whatever retired it (`legion claims stop` retires the claim it stops), and how it starts a stopped
phase worker is api's `retryStart` to decide (through the issue's phase by `restartWorkedPhase`
where that phase is the worker's). Every other state is refused and named: a queued claim is
spawned rather than
retried, a suspended claim is resumed, and the daemon's own controller is its keeper's to retry,
which the refusal says. A retry that leaves the issue held, as a lingering tree's does, is
refused naming the issue.
`legion claims retry --failed` asks the same of every failed claim the daemon holds, in turn,
prints each one it retried, and exits 1 naming each it refused: run it once the cause of a run of
failed launches is gone (a host moved onto tmux, a broken key replaced). It passes over a stopped
claim, which is retired rather than failed, so name that one with `--claim`.

A held issue has one more release, and it costs nothing.
`legion issue status <KEY> todo --sequence <last_seq>` on the tree's own root, with the root's
`last_seq` from `dispatch api --path /api/v1/issues/<KEY>` read right before it, releases the
hold: the issue returns to the phase `heldFrom` names, that phase's worker starts with its task,
and the generation, the review rounds, the pod and the issue's place in
the admission line stay as they were. A person's move of the root to `todo` in the Dispatch
dashboard and the controller's own `set_status` do the same, since all three write the one status
the daemon reads. It reaches a root alone: a held child set to `todo` comes back at a new generation
of its own, and a root whose tree lingers or stands at `phase: done` is re-admitted at a new
generation, which is what the restart above does.

`legion claims compact --claim <token>` is the first recovery for a claim whose session a
provider keeps refusing: the daemon has Oh My Pi write a handoff document of that session, with
Oh My Pi's `handoff` request and never its `compact` request, whose summary request Anthropic
refuses for a long Claude session, and then sends the claim whatever task it owed again, so the
session, its workspace and everything the worker knows of its issue stay, and only the
transcript the provider is asked to read gets shorter.
It reaches a claim whose agent is ready or idle, a root architect included, and refuses a
suspended, failed or retired claim naming what starts it again: `--fresh-session` for a workflow
role, and the daemon's controller keeper for the project's own controller claim, which only
`--claim` can name and which `--fresh-session` refuses in every state, a keeper whose resume an
operator's own suspension holds.
It also refuses a claim a suspension is held over, a claim whose launch is in flight, a claim
whose agent has registered and is not ready yet, which `--fresh-session` reaches, a claim left
working under a relaunch the wake pacing parked, and a claim whose role runs on Claude Code,
which has no Oh My Pi session.
For a claim the daemon records as working it reads that claim's process at the runtime, at the
moment of the request, rather than the daemon's memory of an older report, which a daemon restart
forgets, and that read records what it finds as the sweep's report of the process would: where
it finds the process running and clears a death charge, it writes the claim as the daemon holds
it, as that report's write does.
Where it finds the process alive over a compaction a false death dropped whose end already came,
the read also does what that compaction's end would have done — giving the claim back and sending
the task it owes, running what was held for that end (a stale-plugin relaunch, whose ready then
sends the task, or a suspension held after the door read the claim), or leaving the claim working
for a turn that started under the compaction; otherwise it stops, suspends, forgets, takes back
and starts nothing, and the refusal it answers does none of those either way.
A process that read finds running is refused
`CLAIM_IN_A_TURN`, because Oh My Pi refuses a handoff in a turn, and that turn may be the one
ending the run of refusals. A claim whose session is being compacted takes that code too.
A claim no longer stored working after that read, as one the read gave back can be, still takes
`CLAIM_IN_A_TURN`, with a sentence that says it is no longer stored working and names its state. A
claim whose process the runtime would not answer for, and a claim that records no process to
read, are refused `CLAIM_UNSETTLED` instead, each left exactly as the request found it, since
nobody read whether a turn of it runs. A claim stored working that no process stands behind is
refused
`CLAIM_NOT_RUNNING`, naming `--fresh-session` as what starts it again, because this command has
no agent to ask; for the project's own controller claim, which `--fresh-session` refuses and
whose keeper ends its turn only once that turn has stayed open longer than
`controller_turn_bound_minutes` (90 by default, `0` off), it names
`legion claims suspend --claim <token>` and then `legion claims resume --claim <token>`, which
wait for no bound.
A handoff Oh My Pi refused — one asked for in a turn, a session with nothing to hand off — or
answered with no document, or with a result that is not an object (`Oh My Pi gave a handoff
result that is not an object. The daemon cannot say if the session changed.`), is printed with
its reason, and whatever task the claim owed has gone again all the same.

`legion claims retry --claim <token> --fresh-session` is the recovery for a claim the compaction
left refused, and for a claim stored working that no process stands behind, which the compaction
refuses by name: it forgets the session that claim recorded and starts the claim
in a new session with its phase's task, so no `legion claims forget-session` comes before it. It
reaches a claim whose agent is registered, ready or idle, one that is suspended,
failed or retired, and one stored working that the same read of its process finds nothing behind,
which is the dead role a project's controller has no other way back from, with no suspension held
over it, so it is what starts a claim the compaction could not reach, and a new session loses
everything the old one held. It suspends the claim where the request arrives, a live agent and
the claim no process stands behind alike, and that last claim comes back with the task its dead
turn held: the suspension takes that task back, and the start sends it again. It
forgets that session before it starts the phase, because the start runs the moment the restart
commits and would otherwise resume the very session you are dropping. A retry the daemon then
refuses has forgotten the session all the same: the claim keeps its state and its task, the
daemon's log names the session it dropped, and the same command works once the refusal's cause
is gone. A forget or a start the daemon refuses after this command stopped the claim is answered
200 instead, with that refusal and the claim's state printed under the claim's line: a suspended
claim is started by running the same command again, and a claim the refusal left in another
state, such as `launching` with its launch tried again at the probe interval, starts by itself.
What a refusal does on its own, before any of this, is in the paragraphs above and in
[Starting fresh when a session is lost or wedged](https://github.com/sjawhar/legion/blob/main/docs/kubernetes.md#starting-fresh-when-a-session-is-lost-or-wedged).
When the workflow refused that phase's restart — a lingering tree, whose members stay where they
stood, is the usual cause — the command prints a second line under the claim's own, saying the
claim is back in a new session owing no task and why nothing restarted its phase, and the
controller's `fresh_session` answers that same sentence as `phaseNotRestarted` rather than an
empty answer: the claim is running with no work, so clear what the line names and run the
command again to hand the claim its phase's task. `phaseNotRestarted` carries at most one
sentence: that one; a start that waits for an admission slot its issue does not hold, naming the
issues the issue waits on, where the claim stays failed or retired, or runs with its task waiting,
until the slot comes; a start refused after the recorded session was already left behind, with
the state that leaves the claim in; or the forget or the start that was refused after the claim
was stopped. The plain `legion claims retry` prints the wait's sentence the same way, and the
controller's own `retry` answers it in the `phaseNotRestarted` of its answer.

When a failed architect's session was lost with its volume, clear the stopped claim's matching
record before retrying:

```sh
legion claims forget-session --config legion.yaml --operator-token-file operator-token --claim <token> --session <recorded session id>
```

The daemon does not read or change the session database, so the old session row remains. A root
that was parked should be re-admitted after this command, not retried by hand; its next workflow
start spawns a fresh session. To replace a session of a claim that is still live, suspend it first;
the command refuses every live claim and any `--session` that does not equal the recorded session.
The resumed claim starts fresh with its pending task.

To see why the launches failed, read the failed role's lines of the `roles` container's log in the
issue's pod. The launcher prefixes each role's lines with the role's name:

```sh
kubectl -n legion get pods -l legion.dev/issue=<KEY>
kubectl -n legion logs <pod> -c roles | grep '^<role>: '   # e.g. '^implementer: '
kubectl -n legion describe pod <pod>     # scheduling, image pulls, mounts
```

## A tree does not move after a restart

A restart's wakes go out at the pace the operator set (`worker_wakes_per_minute`, 8 a minute by
default, with `worker_wake_burst` 1), so a tree whose process has not come back yet may simply be
waiting its turn. One wake has its session read its whole context again, which the provider charges
as uncached input — a mean of 576,083 tokens, a median of 493,636 and a ninetieth percentile of
1,327,888 — and the pacing is what spreads that over the minutes after a restart. A wave sustains
about two thirds of the rate, about 5 a minute at the default, so a hundred claims take about
twenty minutes. A wake for a role that has an Envoy message waiting, the relaunch of a role whose
own process died, and the merger's start after an architect signs off an issue wait in a first
queue that the pacing lets out ahead of the rest, which keep one turn in four
([legion.yaml](/legion/legion/running-legion/#legionyaml)); the line `supervise: wake ran` of a
wake that queue let out names why in `reason` (`message`, `death` or `sign-off`). A restart
forgets each waiting wake's place. The launches it finds unfinished, a
claim launching with no process, and the relaunches of processes the previous daemon found dead go
back into the pacing's two queues, each queue in one order, the order their tasks were queued, the
oldest first, so among those a claim that waited before the restart goes ahead of work owed after
it; the stale-plugin pass takes its places as it reaches the gate, and while the project is paused
the unfinished launches wait for the resume instead. A relaunch that reaches its gate an interval
or more after the pacing let out the place the boot took for it — its admission waits behind every
other launch's — joins its queue afresh, at the back unless the pacing has drained, and the daemon
logs `supervise: this launch reached the wake gate an interval or more after the pacing let out the
place its caller took` with the moment it is now `due`. Read what the pacing still holds before you
act on anything below:

```sh
legion state --config legion.yaml --json | jq '.wakesWaiting'
```

`legion state` prints the same as a `wakes waiting:` line, and prints no such line when nothing
waits.
Each entry names the `claim`, its `issue` and `role`, the `kind` of wake (`launch`, a role
process about to start; `plugin-refresh`, the relaunch of a session whose plugin speaks an
earlier daemon contract, which the daemon replaces at that one wake and asks nothing of first;
`catch-up`, the notice a start writes to an architect that is already running)
and `dueAt`, the pacing's estimate, at the read, of the moment it lets that wake out, as the
queues stand. The pacing's estimate counts each turn ahead at the pace the daemon really keeps, the
interval plus the mean of the jitter, so a wake that nothing passes runs close to its `dueAt`; the
jitter spreads a
single wake around it, by about 4 intervals at 200 turns ahead. A change to the queues can move
that moment earlier or later, so two reads can name two moments: for example, a wake ahead of it
in its own queue that leaves moves it earlier, and a wake that joins the first queue while it
waits in the second moves it later. The daemon logs both: the wake's own line when it runs,
`supervise: wake ran`, names the `dueAtJoin` it was first given, how much `laterThanDue` its work
started, read as the work starts rather than at the pacing's let-out, and the wakes that went
ahead of it (`passedBy`) or left ahead of it (`leftAhead`) meanwhile; a `turnLate` there is a turn,
or the daemon's decision after it, that came more than one interval late. A `catch-up` names the
same fields, its work starting when the outbox publishes it.
To see why one claim waits, read its lines in the daemon's log: `supervise: this launch waits for
its turn in the wake pacing` when it joined, with the turns and both queues ahead of it, and
`supervise: the launch waiting for its turn in the wake pacing was dropped` with the `cause`, where
a decision took it off the pacing rather than run it.
An empty array says the wave has
gone out; the latest `dueAt` in it is the pacing's estimate of when the last of the wave goes.
A claim on that list needs
nothing from you: its wake holds a place and it runs when the pacing lets that place out.
To run one now: `legion claims retry --claim <token>` runs the launch of a claim that runs no
process, `legion claims resume` that of a suspended one, and a task you send runs the launch over
a process the claim still records. Each takes the waiting wake out of its queue, and the wakes
behind it move up.
A claim whose launch the daemon holds out of the pacing is not on that list, and it does need you:
its role failed to start `launch_failure_limit` times within the hour, and the workflow's own
retries do not launch it inside the hour. Its `wake` (the claim's entry under `.issues` of the
same `legion state --json` body) reads `launch-held`, with `dueAt` the moment the hold ends.
Read the `cause` on its line,
`supervise: this claim's launches failed launch_failure_limit times within the hour; …`, fix it,
and retry the claim (`legion claims retry --claim <token>`): a retry by a person or the
controller, or a person's re-admission of its issue (a move of it or of its tree's root back to
`todo`), clears the count and launches the claim at once.

A claim whose process the daemon found dead before the restart is on that list as well.
Its record says the death was charged, and the boot raises the relaunch that death raised again, in
the restart's own wave and in the pacing's first queue, ahead of the launches the previous daemon
did not finish, without waiting for the runtime to report the death a second time.
A merger started after an architect's sign-off whose launch had not run before the restart is on
that list too, in the first queue: the daemon keeps that sign-off's mark on the merger's claim
until the merger's session is ready or takes a turn, a later start of the merger runs, or the
marked launch fails, its issue leaves the start or the claim retires, so a restart and a pause
keep it there, while a later start of the merger in `merging`, for a merge forward, a CI
settlement or a held merge's retry, waits in the second queue.
A merger whose sign-off an earlier release made, which the store's records could not prove owed,
gets no sign-off priority, though a waiting message or a charged death still puts it first, and
the daemon names its start at Warn with the reason (`workflow: the merger's start has no proved
sign-off priority: ...`); each boot logs how many such sign-offs still stand.
A claim whose pod something outside it ended is on that list too: its record says that end was
charged nothing, so it is relaunched charged nothing, in its own session, whichever of the boot's
relaunch and the runtime's report of the ended pod reaches it first.
That relaunch charges no death, so it waits in the pacing's second queue with the restart's
backlog, which the pacing still lets out one turn in four.
Where that end cut off its role's work, the role is told that its pod was ended from outside it;
an end that cut off no work tells the role nothing, on purpose.
Until its turn, such a claim reads the state it was in when its process ended, most often `working`
or `shim_connected`, and its `wake` (the claim's entry under `.issues` of the same
`legion state --json` body) names the launch it waits for.
For a death, `lastDeathCause` names it (after an issue pod's `roles` container was killed for
memory and restarted, `launcher reports no child; container roles restarted`); an end from outside
the pod writes no `lastDeathCause`, so the field keeps whatever an earlier death left there.
The controller's `fresh_session` refuses such a claim with `CLAIM_UNSETTLED` while it reads
`working`, `launching` or `shim_connected`: its launch is already in flight, and runs when the
pacing lets it out.
The `dueAt` the list names is the pacing's estimate of that moment at the read, and it can move:
a later read can name an earlier or a later one.
A claim that reads `registered`, `ready` or `idle` it suspends and starts again in a fresh session
at once.
A project pause's stop of such a claim records the relaunch as owed for the pause's end, even when
it reaches the claim before the boot raises the relaunch.

After a boot onto a new plugin contract, the wakes alone understate the wave: the stale-plugin
lane holds at most one minute of the pacing at a time, so what it has reserved is a minute's
worth and what it has left is `.claimsToRefresh` of the same body.

```sh
legion state --config legion.yaml --json | jq '.claimsToRefresh'
```

That is how many sessions are still on an earlier plugin and waiting for the lane to relaunch
them, one paced wake each.
It falls to 0 as the wave drains.
A number that stands still over several minutes while no `plugin-refresh` wake waits is most often
a stale claim whose relaunch waits for a turn to end: the lane cuts no turn, so such a claim keeps
its place in the count and takes its one wake at the turn's end.
Read the claim the count still names (`legion state --json | jq '.issues'`): a claim in `working`
is that wait, and nothing is owed of you.
Only a count that stands still while every claim it names is idle is the reading worth acting on:
the daemon can relaunch no session onto a plugin at all, and its log says so once per claim at boot
(`this daemon knows no plugin versions to relaunch it onto`), which under Kubernetes means
`runtime.kubernetes.plugins` names no plugin pair.

That reading has a second cause, and the daemon keeps no record of it.
The lane's relaunch of a claim is refused for as long as the launch path refuses it — a tree
lifecycle cleanup already reserved for the claim's tree, an epoch the claim has moved past, or a
store that did not answer — and the sweep raises the relaunch again at each tick that has a credit
of the refresh gate free for it, until the refusal clears.
The claim keeps its place in the count through all of it, and it is handed no task either: a claim
whose `legion` calls this daemon refuses is given its task only once the process its relaunch
starts registers on this daemon's contract and reports ready, so the issue's phase waits for the
whole of the refusal.

Nothing the daemon keeps says that of one claim: the state carries no per-claim record of a
refresh that is not finishing, and the `update-stalled` notice the project's controller gets is of
a pod update round, never of a refresh.
What is left is the count and three log lines.
`claimsToRefresh` is the count for the class: it stands at what the lane has left to do, is 0 when
it has nothing left, and names no claim.
The lines name a claim, and each says less than the whole:

- **`supervise: the process speaks another plugin contract; relaunching it onto the current
  plugin`** at Warn, with `claim=`, is written once for each relaunch the lane starts, so a claim
  whose relaunch is refused has no such line at all.

- **`api: refused a call from a process on another plugin contract`** at Warn, with `claim=` and
  `route=`, is what the stale process's own `legion` calls are answered with, so a process that is
  idle writes none, and the line says the claim is stale rather than that it is stuck.

- **`supervise: an event failed`** at Error, with `claim=`, `event=supervise.StalePlugin` and the
  refusal under `error=`, is what each refused attempt leaves behind.
  It is the nearest thing to a per-claim signal: it is written once per attempt rather than once
  per claim, and only while something is refusing the relaunch.

So read the two together: a `claimsToRefresh` that does not fall while every claim it names is
idle, and, in the log, either the boot's one line per claim for the degraded daemon above or
`supervise: an event failed` naming the claim whose relaunch keeps being refused.

A restart re-adopts every process still running, but a claim with no process runs again only when
something starts it. A worker is started by the workflow when its phase begins, a tree's architect
by its admission, and a child's own architect by the child's first phase start, and again after a
failure by the child's next phase start. A notice starts no architect, except one whose idle pod
the daemon released, which it wakes: a notice for a root's architect waits for it, or ends
undelivered once that claim has failed or retired, and a notice for a child whose own architect
does not hold its role goes to the architect above. A suspended worker of its issue's current
phase that the daemon suspended is resumed by the daemon at boot. One the operator or the
project's controller suspended (the operator's `legion claims suspend`, one agent at a time or a
whole fleet before a restart, or the controller's suspension through its `legion` tool), or whose
suspension predates the release that records who suspended it (`suspendedBy: unknown`), is not;
neither is a tree architect that the operator or the controller suspended or that failed, nor a
claim whose launches ran out, nor an agent a close or a stop retired while its tree runs,
whatever its role. Each of those but a
child's own architect stops its tree: nothing wakes it, the daemon looks healthy and the state
shows the tree active, but the tree stops for good at the worker's phase, or at the first decision
that needs its architect. A child's own architect stops no tree, since its child's notices go to
the architect above, and the list below never names it: the paragraph under the list says what
brings one back. Once a boot has re-adopted its claims, the daemon names every such claim in one
error line, under the move that brings it back:

```text
{"level":"ERROR","msg":"legion daemon started with claims nothing will wake","project":"WIDGETS","count":4,"resume":["WIDGETS-12 architect"],"suspendedWorkers":["WIDGETS-12 implementer"],"retry":["WIDGETS-14 architect"],"needsWorkflowStart":["WIDGETS-15 reviewer"]}
```

The state names the same claims on every read, after a restart or not, each with its `state`, and
`legion state` prints them on its `claims nothing will wake` line:

```sh
legion state --config legion.yaml --json | jq '.strandedClaims'
```

Act only on the claims this list names, and leave out any you suspended on purpose. A claim of an
issue has the token `legion-<project>-<issue, lowercased>-<role>`, as `legion claims list` shows.

- **`resume`** (a suspended architect): resume it. Once it is ready the daemon sends it a catch-up
  of what changed while it was away:

  ```sh
  legion claims resume --config legion.yaml --operator-token-file operator-token --claim legion-widgets-widgets-12-architect
  ```

- **`suspendedWorkers`** (a suspended phase worker): the move depends on who suspended it, which
  `legion claims list --json` shows as `suspendedBy`, and `legion state` points there too.
  Only an architect is sent a catch-up; a worker resumed behind the entry its role's phases row
  names is sent that entry's work, which the daemon does on every admission pass and on a sweep
  each minute, and one already at that entry relaunches with nothing to do. Once it runs the list
  stops naming it.

  - **`suspendedBy: unknown`** (suspended before this release recorded who did): let the
    workflow start it. Stop the project's daemon, mark the claim as the daemon's, and start the
    daemon again. At boot it queues the workflow's own start for the worker's phase, with the
    right run and phase:

    ```sql
    update claims set suspended_by = 'daemon' where token = 'legion-widgets-widgets-12-implementer' and state = 'suspended';
    ```

    A task you deliver yourself belongs to no run of the workflow, so such a worker's completion
    can be refused (`HANDOFF_NO_RUN`, or a stale generation) when it never confirmed a task of the
    current run. The boot starts the worker only while its issue is in that phase: when
    `legion state` shows the issue `held`, leave the claim as it is, and its architect's retry of
    the phase starts it ([An issue is held](#an-issue-is-held)).
  - **`suspendedBy: operator`, with a task or a waiting start:** resume it. A worker suspended
    mid-task keeps that task (`legion claims list --json` shows it as the claim's `pending`, and
    the daemon refuses a second delivery), and its task is sent again once it is ready. A worker
    whose phase start reached it while it was suspended has that start waiting for your resume
    (the daemon logged `outbox row waits` for `start <role> of <issue>`, naming the operator's
    suspension); the start gives it the phase's task once it runs, so a delivery would hand it the
    phase twice.
  - **`suspendedBy: operator`, otherwise:** deliver its phase's resume task. An operator's
    delivery resumes the claim and hands it the task. The task is the one the workflow gives a
    worker resuming its phase, with the issue's title, key and phase as `legion state` shows them,
    and it opens with its working copy line, which ends with a line break before the continue
    line. An operator's delivery names no phase, so the daemon writes no working copy line into
    it: write the line yourself. `<dir>` is the issue's workspace, where `<owner>/<repo>` is the
    issue's repository: under tmux `<state_dir>/workspaces/<owner>/<repo>/<issue in lower case>`,
    and under Kubernetes the pod's `/legion/workspaces/<owner>/<repo>/<issue in lower case>`. The
    shell's `$'…'` quoting turns the `\n` into that line break; inside it, write each `'` of the
    title or of `<dir>` as `\'`, and each `\` as `\\`:

    ```sh
    legion claims deliver --config legion.yaml --operator-token-file operator-token --claim legion-widgets-widgets-12-implementer \
      --task $'Working copy: branch legion/WIDGETS-12, directory <dir>.\nContinue <title>. Issue: WIDGETS-12. Phase: implementing. Resume the existing phase work.'
    ```
  - **`suspendedBy: controller`** (the project's controller suspended it through its `legion`
    tool): it is the controller's move, and it waits for the controller's `resume_agent`. Ask the
    controller on its role topic before you act; your own resume or delivery lifts that suspension
    too, since the operator's outranks it.

- **`retry`** (a failed architect): retry it. The daemon relaunches it on the session it kept, or on
  a new one once supervise's `forgetSession` has dropped that, with fresh budgets, and sends it a
  catch-up of its tree once it is ready, so the tree carries on at the generation and phase it
  stands at. The daemon drops every notice it could
  not deliver to the failed architect, the one that moved an issue into `accepting` among them (in
  the default steps, the reviewer's approval), so the catch-up's reason names each issue of the tree
  waiting in `accepting` for the architect's acceptance. No worker holds that phase, and nothing
  else would wake the architect for it:

  ```sh
  legion claims retry --config legion.yaml --operator-token-file operator-token --claim legion-widgets-widgets-14-architect
  ```

  When a tree's architect and its workers failed together, retry the architect first: the held
  workers are its to retry once it runs.

- **`needsWorkflowStart`** (a failed phase worker, or a claim a close or a stop retired
  while its tree runs, whatever its role): a failed worker's issue is held ([An issue is
  held](#an-issue-is-held)), and the architect that owns the issue retries the phase or escalates
  it to the controller; `legion claims retry` applies the same retry when the architect cannot, and
  a `todo` on a held root releases the hold without either of them. A failed claim ignores `legion
  claims resume` and `legion claims deliver`. A retired claim ignores those two as well. `legion
  claims retry --claim <token>` reaches it as it reaches a failed one, and `legion claims retry
  --failed` passes over it. A workflow start also relaunches it, for example a start of the phase
  it owns — its architect's `retry_or_escalate` of a held phase, a transition into that phase, or a
  tree close and re-admission — or, for an architect, a start of its issue's run: its tree's
  admission for a root's, its child's first phase start for a child's own. Each relaunches the
  session it kept, or a new one once supervise's `forgetSession` has dropped that.

The list names only claims of trees that run — the trees `admission.trees` names, whether or not
an issue of them holds a slot — and leaves out claims that
something will still start: a worker whose phase is not its own is started again when its phase
comes, a parked tree's claims wait for its re-admission, and an issue whose start waits for a free
slot has that start queued already. A root in
`awaiting_person` is different: its architect stays live while it waits for the person's answer,
and the answer's task is delivered on the pass that reads the answer, which takes no slot for it. Never resume or retry by hand a
claim of a lingering tree or of an issue parked out of the workflow; re-admission or the issue's
return to `todo` starts it.
The list never names a child's own architect: while that architect does not hold its role, the
architect above it takes the child's notices, and a later start of the role brings it back, as the
daemon's supervise table decides for the state the claim stands in. The workflow's own starts of
it, an operator's retry and the controller's `fresh_session` are among such starts. A child's own
architect that the operator or the controller suspended waits for that holder's resume, or the
operator's, which lifts the controller's too (`legion claims list` shows the holder as its
`suspendedBy`). Any other claim whose agent either of them suspended is listed even when a
workflow start is queued for it: that start waits for the same resume. One whose `suspendedBy` is
`unknown` is listed only while no start is queued for it, since the next phase start or
re-admission resumes it as before.

## A worker that stopped taking turns

The issue stands in its phase, its worker does nothing, and the daemon's record of it reads like a healthy one.
The claim is up and the state shows the tree at work.
The daemon finds such a worker by itself and writes one `worker-silent` notice to the architect that owns the issue.
The project's controller reads the same issue in the `silent` list of its periodic tick.

The rule is this: the claim's process is up and between turns, it holds no task, and its agent's last recorded step is older than `worker_silence_minutes`.
That bound is 30 minutes by default, and the configuration refuses a value under 16 minutes when it loads.

An issue the daemon records as waiting on another issue — one that gave its admission slot back for a Dispatch blocker that is not `done`, or for an open child its first phase waits for — is judged against `WaitSilenceBound`, 24 hours, in place of `worker_silence_minutes`.
While that record stands, the daemon writes no start row for its worker, since the start would wait for the slot and hold the pod meanwhile.
Past the 24 hours it writes one `worker-silent` notice that names that bound and says it sent nothing, and the controller's tick names the worker silent from then on.
At the first pass after the issue takes a slot again the normal bound applies, so a worker quiet past `worker_silence_minutes` then gets its task at once.
The idle backstop of that issue's released pod waits the same 24 hours from the release that armed it, in place of `backstop_minutes`.

The daemon sends the worker its work again, chosen by the phase entry the issue's phase row names for the role: the work of that entry where the worker's claim was never given it, and the phase's task again where the claim is on that entry already.
The notice says what the daemon wrote, which is that start row, so the worker is coming back and there is nothing to do.
A suspension the operator or the controller holds over the agent is the one thing that refuses the start when the outbox runs it, and the notice says so as well.
Resume the agent, or have the architect message the role and the controller start its session again with `fresh_session`.
Under your own suspension, the daemon refuses the controller's `fresh_session` with `409 SUSPENDED_BY_OPERATOR`, so lift that hold first with your own `legion claims resume`.

The daemon writes the same record to its own log, as `workflow: a phase worker nothing will prompt was found silent; its architect is told`, so an operator finds every silence without a Dispatch notice.

The rule measures silence from the claim's last recorded step alone.
A daemon that was itself down for longer than the bound comes back and reads every live worker as silent.
Each of those gets one prompt and one notice, nothing is stopped, and the floor under `worker_silence_minutes` is what keeps an ordinary restart out of it.

A merged issue's merger is never named silent.
The merge ends the merger's work, and the issue then stands in `verifying`, which no role works, until its checks pass, which can take days, so the daemon reads the issue's pull request and leaves alone a merger whose pull request the record holds as merged, as its own resume paths do.

A worker whose own session — the process the claim runs now — reports background work of its own running, an async job, a subagent or a background task, is left alone, however long it has been quiet.
No bound can tell a forty-minute job from a worker that stopped, so the daemon prompts no such worker at all.
When that report has stood past `worker_background_hours`, four hours by default, the daemon writes one `worker-background-stalled` notice to the architect that owns the issue, naming the kinds the session reported and how long they have stood, and sends the worker nothing, because a background job can hang.
The architect reads what the session says it is waiting on and decides.
The report counts for the process the claim runs now and for no other.
A worker whose pod was replaced while a background task of its own ran left that report behind, and the work it names died with the pod, so the daemon reads such a worker as one that has reported nothing: it is prompted at the silence bound like any other, and it earns no `worker-background-stalled` notice.
That is why the daemon clears a worker's report when it launches the worker again, and why a worker on the Claude Code backend is repaired at all: that session reports at the end of a turn alone, and a worker nothing prompts has no turn to end.

## An acceptance waits and its architect says nothing

The issue stands in `accepting`, and its architect writes nothing on it.
The acceptance is the step of the issue's own architect, never of an architect above it: the record of the step names that architect, and the notice `owner-step` goes to it alone.
The move into `accepting` tells it the step once, beside the reviewer's `phase-finished`, and so does a parent's return from `awaiting_children` to its acceptance.

One notice can reach no turn: it can be dropped, refused by the listener, or reach an agent that died, or reach a pod the idle release then took.
So the daemon tells the step again, with one more `owner-step`, while the run of the acceptance is open and no `owner-step` of that run waits to go:

- after each catch-up the architect gets, where the last `owner-step` of the run did not reach the session the architect runs in: the catch-up after a launch, the launch after the operator's retry and the daemon's own restart of a failed architect among them, and the catch-up of a hand-over of a person's decision kept for the tree;
- at the periodic pass, where the architect is up and silent past `worker_silence_minutes` since the latest of its last step, the start of the run and the end of the run's last `owner-step` (the moment its row left the queue, told or not);
- when the backstop of the architect's released pod fires: the release of the pod while the acceptance waits arms that backstop, as it arms a phase worker's, and the fire tells the step and wakes the architect where it is silent by the same rule;
- at each boot, after the boot's fact, for an acceptance a release before left with no owner at work: a run it started under the architect above, or an owner it left failed. The daemon runs that repair at every boot, where it releases pods and where it does not (tmux, or `idle_minutes: 0`), and tries it again until it lands; a later boot finds nothing more to repair. Where the daemon releases pods, the first wake tick after the boot also arms the backstop of an owner that a release before released with none.

So a notice that reached no turn, or that the listener refused, opens a silence of its own, and the next pass after that silence tells the step once more.
An architect whose last report says it waits until a later moment — a `WAITING` answer that armed its reminder — is told nothing before that moment; a backstop that fires earlier is armed again for it.
Each telling again writes one line to the daemon's log, `workflow: the owner of an acceptance that no turn heard is told it again`, with the issue, the run and the path that told it.

An architect of a child that fails at the child's acceptance is started again at once, each time, and the architect above is told with a `worker-died`.
Where it fails at each start for a cause that stays, the architect above stops the child's task with `stop_task`; where the child's experiment's group runs the project's default steps, `stop_task` answers `PLAN_NOT_TAKEN`, and the architect above asks a person whether to park the child instead.
A root's architect that fails at its acceptance is started again the same way, and the controller is told with a `worker-died`; where it fails at each start for a cause that stays, the controller asks whether to park the root.

## Which role made a commit

Two trailers in a commit's message name the session and the role that made the commit: `Omp-Session: <session id>` and `Legion-Role: <role>`.
Each role process writes them from its own environment, so the workspace that the roles of an issue share does not mix them up.
A jj commit gets them from the role's jj overlay: the `omp-attribution-<session id>.toml` file that the role's harness plugin writes and puts at the end of `JJ_CONFIG`.
The overlay sets `templates.commit_trailers`, `templates.revert_description` and `templates.duplicate_description`, so a `jj revert` gets the two lines too.
So does a `jj duplicate` of a commit that already carries a `Legion-Role` line, or whose author is the role's own identity, the `JJ_EMAIL` of the role's process.
A `git commit` gets them from the git wrapper first on the role's `PATH`, which hands the commit to `legion git`: the image's `/opt/legion/bin/git` in a pod, and under tmux the `git` in the state directory's `bin/`, or the image's wrapper where that is the first git on the daemon's `PATH`.
`Omp-Session` holds the role's session id, and `Legion-Role` holds the role process's `LEGION_ROLE`.
Read the two lines of each commit on a branch with this template:

```sh
jj log --no-graph -r 'trunk()..<branch>@origin' -T '
  commit_id.short() ++ " " ++ description.first_line() ++ "\n"
  ++ trailers.filter(|t| t.key() == "Omp-Session" || t.key() == "Legion-Role")
    .map(|t| "  " ++ t.key() ++ ": " ++ t.value() ++ "\n").join("")'
```

Nothing adds the two lines to these commits:

- A commit that a process with no overlay made outside a role's shell.

- A `jj duplicate` of a commit that carries no `Legion-Role` line and whose author is not the role's own identity, such as a contributor's pull request commit or a person's commit from `main`.
  That commit may carry an `Omp-Session` line alone, as a commit from a person's own session does.
  The duplicate keeps the description and the author of the commit it copies, and with no `Legion-Role` trailer it keeps that author through the push.

- A commit that a git command other than `git commit` made: a merge, a revert, a cherry-pick or a rebase.

- A `git commit` when the git whose version `legion git` reads is older than 2.32, the first git with `git commit --trailer`: the real git in a pod, and under tmux the first git on `PATH` after `bin/` that is a compiled program.
  A host's git wrapper script that runs another git older than 2.32 makes the commit fail on the two `--trailer` options instead (`docs/deployment.md`, "What a pane's `gh`, `git` and `jj` are").

- A `git commit` whose caller asks git for an isolated configuration, as hermetic tests do: `GIT_CONFIG_NOSYSTEM` set to a value git reads as true, such as `1`, or `GIT_CONFIG_GLOBAL=/dev/null`.
  `legion git` then hands the commit to git as written, so its message and commit id are what git alone makes.

- Under Claude Code, a jj commit from a subagent's shell that lacks the session's environment file (Claude Code issue 46696).
  That subagent's `git commit` still gets the `Legion-Role` line.

**Inside the shared working copy, the git author and committer can name another role.**
jj sets a commit's git author and committer by its own rules in the shared workspace.
They depend on which role's jj command made or last rewrote the shared working-copy commit `@`, and not on which role committed.
So inside the shared working copy, a commit can still show the GitHub App of another role as its author, and its trailers still name the role that made it.

**Each push sets the author from the `Legion-Role` trailer.**
Before each `jj git push`, the push step of `legion jj` gives each commit that the push sends the author of the role that its first `Legion-Role` trailer names, with the exceptions below.
It takes that role's identity from `LEGION_ROLE_IDENTITIES`, which the daemon writes into every workflow role's process.
It prints one line for each commit it rewrote: `legion jj: <role>: <old commit id> -> <new commit id>`.
A commit with no `Legion-Role` trailer keeps the author that jj gave it.
So do a commit whose role has no identity in the table, a commit that a remote bookmark holds, and an immutable commit.
So does a commit that only a git tag or another ref of git's other than `HEAD` and a local branch names, and every commit of a push where the step prints that it could not read what the push sends or could not set the author, but one with an empty author that the step filled first (`docs/deployment.md`).
A role process with no table runs no step, such as a pane of a release without daemon API contract entry `20261125161436`.
In a pod the image's jj wrapper hands each push to the step.
Under tmux the `jj` in the state directory's `bin/` does, or the image's wrapper where that is the first jj on the daemon's `PATH` (`docs/deployment.md`, "What a pane's `gh`, `git` and `jj` are").

**The adoption sets the author of `@`.**
Before the daemon sends a role a phase task, it asks that role's shim to adopt the working copy under the role's App identity.
The shim runs `jj log` on `@`, which snapshots the working copy.
Then it runs `jj metaedit --update-author` on an `@` that has no description, or `jj new` on an `@` that has one.
The metaedit fills an author that is empty: an `@` that jj makes with no identity has an empty author.
`jj git push` refuses such a commit, unless the push step first gives it the author of the role that its `Legion-Role` trailer names.
An adoption can also make one role the author of edits that another role left in `@`.

**Which tasks adopt the working copy.**
The daemon adopts only for a task that names a phase, and only for the role that owns that phase:

- the phase start that a move into the phase sends to its role;

- the resume task of the phase owner.
  The daemon sends it in these cases:

  - the owner comes back ready with no task;

  - a boot resumes an owner that the daemon suspended;

  - a tree is re-admitted in the middle of a phase;

  - the daemon repairs a slot whose worker has no task, or a worker that went silent.

These tasks adopt nothing:

- the ask of a pod update round or a plugin update round;

- a wake for a CI settlement, a role message, an agent message or the backstop;

- an operator's task through `POST /legion/v1/operator/claims/<token>/deliver`;

- a look of a production check;

- the root architect's start, and an architect's catch-up;

- the controller's start.

Notices, hooks, merge-forward messages and phase reminders reach the agent through Envoy or through its plugin, not as a task, so they adopt nothing either.

**A phase task waits for the turns of the other roles, for background work, and for a turn of its own agent.**
The daemon does not send a phase task while another claim of the same issue is in a turn, or while a prompt is on its way to one.
It sends the task when that turn ends, and the adoption runs then.
It holds adoption while a live claim of the issue, including the waiting claim, reports background work running.
A running report counts for the current launch until the session reports that its work ended or the runtime reports that its process stopped.
After a turn ends, the daemon waits up to 13 seconds for an activity report read near the end of that turn.
If the report does not arrive, the daemon checks the task again at the grace deadline.
This wait does not protect against work the session never reports.
For example, Claude Code may send no report after `StopFailure` or a `Stop` report timeout.
When a running report reaches `worker_background_hours`, the daemon queues a `worker-background-stalled` notice for the issue's architect.
It uses the stored report time, including after a daemon restart.
The notice does not release the hold.
End the job in the reporting session, or ask the controller to stop or retry that claim.
Before the adoption, the daemon asks the agent whether it is in a turn, such as one that an Envoy message started.
An agent that answers yes is recorded in a turn, and the end of that turn sends the task.

**The daemon's log shows what each adoption did.**
Each line carries the `claim` attribute, whose value is `legion-<project>-<key in lower case>-<role>`, for example `legion-widgets-widgets-12-implementer`.
So search the daemon's own log for the key and the `-` after it, without regard to case: the `-` keeps out the lines of a longer key, such as `WIDGETS-120` for `WIDGETS-12`.
Read the log of the daemon's pod under Kubernetes, or the output of `legion start` under tmux:

```sh
kubectl -n <namespace> logs <the daemon's pod> > daemon.log
grep -i '<KEY>-' daemon.log | grep -e 'adopted for the phase task' \
  -e 'rather than adopt the working copy' -e 'refused to adopt the working copy' \
  -e 'lost to the transport' -e 'for an earlier prompt of this phase task'
```

`kubectl logs` gives only the log file that the node keeps now, for the daemon's pod that runs now.
On a busy daemon, that file can hold only the last minutes, and a new daemon pod starts with an empty log.
Read the time of the first line.
If the commit is older than that line, read the daemon's lines from the log store of your cluster.
A search that finds no line for a time before the first line does not show that no adoption occurred.

- `supervise: the working copy was adopted for the phase task` is one adoption that the shim answered `ok`.
  It names the `claim`, the `delivery`, the `phase`, the App's git name as `identity`, and, as `took` in nanoseconds, how long the daemon's call to adopt took: the daemon's own check of where the claim's process runs, then the round trip to the shim and back, with the shim's own work inside it.
  The release that carries cybermonklabs/legion#3971 is the first to write this line.

- `supervise: a claim of this issue is in a turn; the phase task waits rather than adopt the working copy they share` is a phase task that waits.
  `inTurn` names the claim whose turn holds it.

- `supervise: a claim of this issue holds on background activity; the phase task waits rather than adopt the working copy they share` records the start of a background hold for a delivery and holder.
  `background` names the holding claim, and `kinds` names the work the session reported, if any.
  `reason` distinguishes reported running work from a missing report near turn end.
  `supervise: background activity still holds the phase task past worker_background_hours; it still waits rather than adopt the working copy` records the hold at its notice limit.
  `notice` says whether the daemon queued a notice for the architect.

- `supervise: the agent is in a turn the daemon has not seen start; its phase task waits for that turn's end rather than adopt the working copy under it` is a phase task that waits for a turn of its own agent.
- `supervise: the agent is in a turn the daemon has not seen start, for an earlier prompt of this phase task; nothing is adopted or sent, and that prompt's result settles the task` names a turn that belongs to the task.
  Before retrying a held prompt, the daemon asks whether the agent is in that prompt's turn.
  If not, the task stays unconfirmed and retries under its original ID.

- `supervise: the shim refused to adopt the working copy; the prompt was never sent` is an adoption that failed, with the shim's own words.
  The task stays queued, and the refusal counts against the prompt budget of the claim.

- `supervise: the prompt was lost to the transport; the delivery waits` is a send that got no answer.
  When its `error` starts `adopt <claim>'s working copy for <identity>`, the daemon asked over the claim's connection, and the call did not succeed.
  That does not show that the adoption reached the shim: the frame can fail its own check, the write can fail, or the connection can close before the frame goes out, and the shim can also answer with a frame of another type.
  When the frame went out and its answer did not come back, because the connection closed or the daemon stopped its wait, the shim runs jj on a time limit of its own, so jj can have run all the same, and the author can have moved.
  The task stays queued.

Compare the time of the commit with these lines.
An adoption line for another role of the issue just before the commit shows that the adoption moved the author.
On a daemon that carries the rule, every adoption line names a phase, and its `claim` is the claim of the role that owns that phase.

A daemon from a release before `legion-v20.5.0` (cybermonklabs/legion#2539) adopts the working copy before every task that it sends, and it holds no task for the turn of another role.
On such a daemon, an update round or a message wake can take the author of the commit that the implementer works on.

**Other paths change an author, and no adoption line shows them.**

- A role's own jj command in the shared workspace snapshots the working copy under that role's identity.
  An architect's `jj git fetch` and a jj command in the shell of a subagent are two such commands.

- `jj split` keeps the author of the commit that it splits, so a role that splits a commit that another role made keeps that other role's App on both halves.

**Where jj reads the identity and the trailers.**

- jj keeps one configuration file for each repository, `${XDG_CONFIG_HOME:-$HOME/.config}/jj/repos/<id>/config.toml`, and every workspace of that repository reads it.
  In an issue pod it holds `trunk()` and `git.abandon-unreachable-commits`, and no identity and no trailer.
  Print it with no jj command, from the `.jj` directory of the issue's workspace: `cd "$LEGION_WORKSPACE/.jj" && cat "${XDG_CONFIG_HOME:-$HOME/.config}/jj/repos/$(cat "$(cat repo)/config-id")/config.toml"`.

- A `templates.commit_trailers` in that file replaces the overlay's trailers: a commit then carries the trailers of that file, and neither line of the overlay.

- `JJ_USER` and `JJ_EMAIL` rank above every jj configuration file, and only `--config` and `--config-file` on the command line rank above them.

So a role sets no `user.name`, no `user.email`, none of the overlay's three templates and no `trailer.*` key in any jj or git scope.

## A pod does not come up

- **`Pending`.** Usually scheduling: a pod reserves its roles' cpu and memory (2 CPU and 8 GiB for
  an issue pod at the defaults) and lands wherever the pool has room, so a pool at its limits leaves
  the next pod unscheduled until the daemon reads it dead past `worker_boot_timeout_seconds` and,
  once its launch failures run out, fails the claim. `kubectl -n legion describe pod <pod>` names the
  reason. `admission_cap` counts the issues the daemon has started rather than the pods, and an
  issue can keep its pod where it holds no slot — in `accepting`, `retro` or `merging` before the
  reviewer approved its current head, in `verifying` from its merge to its close, or while it waits
  on another issue — so keep the pods a
  deployment's open trees run within what the pool's limits
  can place ([The cluster](/legion/legion/running-legion/#the-cluster)). A pod replaced on another
  node waits for no volume to detach: an issue's disk is its own pod's, created with it and
  deleted with it, so a replacement brings a disk of its own. The image probe pod,
  `legion-probe-<project>-<digest prefix>`,
  Pending Unschedulable at boot is the one pod the daemon waits on instead: it logs `boot probe is
  waiting on capacity; running it again` with the scheduler's reason and creates the pod again every
  5 minutes, serving nothing until one is placed and passes, and then reports the `pool-capacity`
  capability open with the count and the reason. Make room in the pool, or raise its limits; the
  probe pod itself needs only 500m and 1Gi.
- **The `workspace-init` container fails.** It provisions the issue's workspace on the pod's disk
  (the pod's own, or a kept volume, below), and its refusals name what to do, sometimes a `jj`
  command to run against the issue's clone (a local bookmark deleted and never pushed, or a
  conflicted one). Read it with

  ```sh
  kubectl -n legion logs <pod> -c workspace-init
  ```

  Nothing is registered before a refusal, so every later attempt in that pod refuses the same way.
  A pod whose `workspace-init` refuses runs no `roles` container, so there is no shell in which to
  run the commands it names; the remedy is letting the pod be replaced, and the issue's next launch
  provisions a fresh clone and workspace from its pushed branch on a disk of its own, except on a
  kept volume (below). Run no `jj`, `git` or `omp` in a running issue pod either: any role can
  plant configuration in its clone or workspace that starts a program with every role's
  credentials in reach (`docs/kubernetes.md` in the repository, "A shell on an issue's disk").

  On a kept volume (`runtime.kubernetes.sandbox.microvm.keep_volume`), a failure of an init
  container can come from the volume itself. So the issue's next launch gives the issue a new,
  empty volume, except in these cases, which keep the volume:

  - The container exited with code 2 or 3.
  - The container ended as `OOMKilled`, or as `ContainerStatusUnknown`, which the kubelet writes
    when the node or its container runtime restarts.
  - The pod is being deleted.
  - The kubelet ended the pod itself, for example in an eviction for node pressure or for a
    storage limit, or in a graceful node shutdown.

  The full rule is in `docs/kubernetes.md` in the repository ("A kept volume on a microVM pod",
  "The reset").
- **An issue's work is gone after its pod was replaced.** That is the shape of the runtime, not a
  failure: an issue's disk is its pod's own and is deleted with the pod, so a stop, a close, a
  node loss or a launch that replaces the pod takes the workspace with it. What survives is what
  was pushed to `legion/<issue>` and each role's conversation, which lives in the session
  database; the next pod provisions the workspace from that branch, and the agent is told its
  workspace is newer than its conversation before its next turn.
  A microVM issue pod under `runtime.kubernetes.sandbox.microvm.keep_volume` is the exception: its
  volume stays through a node loss and a replacement of the pod, and the next pod finds the
  workspace as the last pod left it. That volume goes when the issue leaves the workflow, when its
  disk's shape changes, or when the daemon resets it after a failed init container
  (`docs/kubernetes.md` in the repository, "A kept volume on a microVM pod").
- **`worker-stream: rejected hello (stale worker generation)`** in the daemon's log is the fence
  working: a pod from an older generation of a claim tried to connect after a newer one replaced it.
  Nothing to do.
- **`worker-stream: could not resolve a hello's boot token; the shim redials`** means the daemon's
  Postgres did not answer while a pod's shim said hello. The hello is not refused: the shim
  redials, and the hello is accepted once the store answers. If the line keeps coming, look at the
  database, not the pod.
- **`supervise: the agent registered and never said it was ready; retired its process`** means an
  agent registered and its ready never came within the registration deadline
  (`worker_boot_timeout_seconds × worker_boot_registration_deadline_intervals`, 6 minutes at the
  defaults), often because the registration's answer never reached it. The daemon resumes the same
  session one generation later and counts a launch failure; after `launch_failure_limit` of them
  the claim fails. The line carries `claim`, and `launchFailure` with `limit`, the launch failure
  this retirement counts and the limit it counts toward. A daemon-launched controller whose Envoy
  role claim the listener keeps answering `503` at its start lands here, and its waits are in the
  Oh My Pi log of its session; a controller whose Oh My Pi session changed is refused when it
  registers the new session (`SameAgentRefusal`, `409`), exits, and is relaunched on its recorded
  session.
  While the tree's cleanup is reserved (the tree is closing), the retirement waits: the process is
  kept, nothing is counted, and the deadline is tried again at the probe interval
  (`probe_interval_seconds`, 30 seconds at the default). Each try logs **`supervise: timer`** at
  Error with `timer=registration` and `error="retire <claim>, whose agent registered and never said
  it was ready: launch claim <claim>: bind work of tree <tree>: tree cleanup is reserved"` (`whose
  agent never registered` for an agent that never registered). A prompt retirement waits the same
  way, its error `retire <claim> after <n> prompt failures: launch claim <claim>: bind work of tree
  <tree>: tree cleanup is reserved`, on the Error line of the prompt failure that reached the limit:
  `supervise: timer` with `timer=turn` for a prompt that started no turn, `supervise: prompt
  outcome` for a prompt the agent refused, and `supervise: an event failed` with
  `event=supervise.StreamLateRefusal` for a late refusal. Nothing to do: the lines stop once the
  tree has closed.
- **`supervise: this claim's launches failed launch_failure_limit times within the hour; it takes
  no turn of the wake pacing and is launched again when the oldest of those failures is an hour
  old`** (WARN) means a claim's role failed to start `launch_failure_limit` times within the last
  hour, and a launch of it, most often the workflow's retry of the failed claim, was held. The line
  carries `claim`, `failedLaunches`, `limit`, `until`, the moment the daemon launches the claim
  again, and `cause`, the latest failure in the daemon's words. The claim waits `launching` with
  no process and takes no turn of the wake pacing; `legion state --json` names the held launch on
  the claim's `wake` as `launch-held`, due at `until`, and not under `wakesWaiting`. The
  workflow's own retries start the launch budget over but do not clear the hour; the agent's
  ready, a retry by a person or the controller, or a person's re-admission of the issue (a move
  of it or its root back to `todo`) does, once. Fix the `cause`, then
  `legion claims retry --claim <token>` launches the claim at once.
- **`supervise: the tree's cleanup is reserved and the retired process is stopped; suspending the
  claim for the tree's close`** means the tree's cleanup was reserved while a retirement was
  stopping the process. The claim is suspended by the daemon with no process, and the tree's close
  retires it.
- **`supervise: the lifecycle check of the retired process's relaunch failed; trying it again at
  the probe interval`** means the daemon's Postgres did not answer the relaunch's lifecycle check
  after a retirement stopped the process. The claim waits `launching` with no process and keeps
  its task; the same relaunch is tried again every `probe_interval_seconds` until the store
  answers, and the agent is handed its task once it is ready. A daemon restart meanwhile launches
  the claim again as an unfinished launch. If the line keeps coming, look at the database.
- **`supervise: the launch could not be written; trying it again at the probe interval`** means
  the daemon's Postgres did not take a launch's write, after the launch had let the claim's process
  go. The process is stopped and nothing is started; the claim waits `launching` with no process,
  keeps its task, and the same launch is tried again every `probe_interval_seconds` until the write
  lands. If the line keeps coming, look at the database.
- **`supervise: a claim write the database did not take`** at Warn, with `store=` (the store
  method whose call failed) and `owed=true`, means the daemon decided something about a claim and
  its Postgres did not take the write. The cause is one that can end with the row unchanged: no
  connection, a deadline, the SQLSTATE classes 08, 40, 53, 55, 57 and 58 (a lost connection, a
  rolled-back transaction, a server out of resources, a lock it could not take, an operator's or a
  shutdown's cancel, a server's own system error), or `25006`, `42703` and `42P01` (a server a
  failover left read-only, a binary that runs ahead of its migration). The write is kept and made
  again at that claim's next write that lands, which is the repair at the head of its next
  decision or a later write that decision makes of the claim as the daemon holds it: the daemon's
  memory is ahead of the row. The mark is held in memory only, so a daemon that stops while a
  write is owed loses that write and the reports it carried, as a stop between a decision and its
  write always has. A write the daemon's own stop cut short writes the same line at Info, with a
  `context canceled` error: the database refused nothing, and the next boot takes the claim up
  from its row, as it does every decision the stop ends. A write that ran out its own deadline
  while the daemon stopped did wait on the database, and stays at Warn. In the probe interval
  after a refused write (below), the line carries the error `supervise: the claim's writes wait
  out the probe interval after a refused write`: the daemon held the write back and sent nothing.
  The line comes again at each decision whose repair fails again for such a cause. Such a repair
  drops nothing, and the decision goes on. A decision's own write that fails for such a cause
  drops the event that decision was handling, as it always has, and this line stands beside the
  `supervise: an event failed` error.
- **`supervise: the store holds no such delivery; the refusal is of a retirement it has already
  made`** at Warn, with `delivery=`, means the daemon retired a task and the store answered that
  the claim's row holds no delivery at all: the retirement this daemon already made, whose answer
  an earlier broken connection lost. The line is written for that refusal and for no other. Memory
  drops the delivery to match the row and the claim goes on deciding, and the line is followed by
  the one above with `store=RetireDelivery` and `owed=true`, since that transaction rolled the
  claim write back with the delete and it is made again at the claim's next decision. The store's
  other refusal of the same delete — `the claim's row holds another delivery`, naming both the
  delivery asked for and the one the row holds — is not this one and writes no line of its own. It
  means a write that rotated the delivery's id, an interruption or a take-back, committed after
  its answer was cut off, so the store holds one delivery where the daemon's memory holds another.
  That refusal fails the decision as any other store failure does, reaching the log as `supervise:
  an event failed` with the store's message, and owes no write: read as a retirement already made
  it would drop the delivery memory holds and leave the stored one pending and retired by nobody.
  The decision that met it is the one event lost. The daemon marks the delivery its memory holds
  unwritten, so it writes that delivery over the row the rotation left, at the latest at the
  claim's next decision, and the retirement that follows it, once the task's turn is over, finds
  it under the id memory holds; the claim decides every event after the one the refusal cost, and
  no restart is needed to bring the row and memory together. A person's decision the rotated row
  held is not lost: the tree's next start or catch-up names it again, at worst a second time.
- **`supervise: a claim write the database did not take was made`** at Info, with `store=` (the
  store method that landed), is the close of that story: the owed write landed, and the row says
  what the daemon holds again. The reports that write carried — a turn that started, a claim that
  went ready or failed — are made right behind it, oldest first and before the report of the
  decision whose write landed, except one of a generation the claim has left (`supervise: an owed
  report is dropped; the claim has left the generation it was owed at`, at Info with its `state=`
  and `generation=`). A claim whose last `owed=true` line has no such line after it is still
  behind: while that daemon runs, the claim's next decision tries the write again, and a daemon
  that stopped since lost the mark, so its next boot takes the claim up from its row. One whose
  last line is `supervise: a claim write the store refused` (below) has dropped the write, and the
  daemon holds the claim as its row does.
- **`supervise: a claim write the store refused`** at Error, with `store=`, `stored=` (the state
  the claim's row holds), `refused=` (the state the daemon tried to write), `generation=`,
  `sqlstate=` and `constraint=`, means the store judged the row the daemon held and would refuse
  the same write again. The refusal is a check the row breaks (`23514`), a unique index another
  row holds (`23505`), any other SQLSTATE outside the owed ones above, or a refusal the store made
  itself. That last one has no `sqlstate`, and it names the store's rule as the constraint: a value
  the store refused before it sent a statement (`bigint-fit`, `int4-fit`, `json-encode`,
  `pause-stop`), or a retirement it refused because the claim's row holds another delivery than the
  one the retirement deletes (`other-delivery`). The daemon keeps none of that decision.
  It makes no other claim write of it and does nothing the decision was to do once its write
  landed: it revokes no capability, stops no registration and stops no process it had not stopped
  already. It reads the claim again from the store (the next line), so its memory holds what the
  store holds. A suspension of a running process, a stop, a close, and a prompt retirement or
  registration deadline that relaunches its process ask the runtime to stop or release the process
  before their write, so after their refusal that process is gone. The daemon's next look at the
  claim finds it gone and recovers the claim as a daemon start over the same row would. A refused
  repair also carries `droppedReports=` and `droppedStops=`, the reports
  and the project pause's stops that the owed write held, and the line is the only record that they
  were lost. The decision's event is dropped, with the `supervise: an event failed` error beside
  this line. The issue's architect and the project's controller are told once, in a
  `claim-write-refused` notice ([An issue is held](#an-issue-is-held)). The line is a defect of the
  daemon or of its schema to file, not an outage.
- **`supervise: the claim was read again from the store after a refused write`** at Info, with
  `store=` (the refused call), `state=`, `generation=`, `delivery=` (the row's pending task, empty
  for none) and `writesWaitUntil=`, means the daemon built its memory of the claim again over the
  row it read, as a daemon start builds it. Until `writesWaitUntil`, one probe interval on, no write
  of that claim reaches the store. Each such write is owed, and the first decision after that time
  makes it, so a claim whose every write is refused tries one write in each probe interval and
  starts no process. The daemon asks the claim's agent for its state before it sends it anything.
  An end the operator or the controller asks for inside that window is the one write it does not
  hold back: `legion claims stop`, `legion claims suspend`, and the operator's close of a tree,
  whose stops of the tree's other claims are part of it. Such a request is not what the pacing is
  for: each makes one claim write and one read of the row, however often it is asked, while the
  pacing is there to stop a claim retrying a write the store keeps refusing. Holding one back told
  the asker to wait while the end stayed owed in memory alone — a daemon that stopped inside the
  window lost it, and the row kept the claim as it was, its session still listed in Dispatch with
  no process behind it. Each such request still passes its own refusals first: a stop still
  cannot end a tree's root, and a close is still put to the tree's own rule. A write the store
  refuses again fails the request with that refusal. The daemon's own decisions are paced as
  before, those that name the operator included (a boot's session conflict, the boot's stop of a
  controller an earlier boot launched).
  A read that fails or finds no row writes `supervise: the claim could not be read again from the
  store after a refused write` at Warn instead, with `store=`, `found=`, `error=` and `retry=`.
  The claim then decides nothing until a read lands, and the read is tried again every
  `probe_interval_seconds`. A request to the claim is answered with a wait. Every other event is
  dropped and counted, and the line of the read that lands names them (`dropped=`,
  `droppedEvents=`). If the Warn line keeps coming, look at the database.
- **`supervise: the task's confirmation rests on no result of its prompt; it waits for that
  result, and the task goes out again if none comes`** at Info, with `delivery=` (the pending task)
  and `event=` (`refused claim write`, `daemon restart` or `restart question`), means the daemon
  built the claim from the store after a refused write or at its start and found that task
  confirmed with no result of its prompt recorded, or confirmed it at a restart on the agent's word
  that it is in a turn. That turn may have been another input's, so the task is not retired at the
  turn's end: it waits for its own result. The result comes live after `agent_end` for a turn
  still running at the restart and for any turn after a refused write, whose connection stays; for
  a turn that ended while the daemon was down, the shim replays it after its hello. With the result
  the task is retired once and nothing more is logged. Nothing to do; the next line says when no
  result came.
- **`supervise: no result came for a task whose confirmation was in doubt; it is taken back and
  goes out again`** at Info, with `delivery=` (the delivery in doubt), `sentAs=` (the id the task
  holds once the take-back returns: the new id, or the id it kept where the take-back's write
  failed) and `event=` (as above), means no result of that task came within
  `worker_rpc_timeout_seconds` after the turn's end as the daemon sees it (the hello, for a claim
  whose turn ended while the daemon was down), or by the end of the write window after a refused
  write if that is later, so the daemon took the task back and sends it again. The line records
  that decision: a pause, a held suspension or an answered update round holds the send, a busy
  answer or a rewrite at the send gives the task another id, and a refused write of the take-back
  logs the line again for the same delivery. The agent may get the task twice; it never loses it.
  Nothing to do unless the line repeats for the same `delivery=`, the second time with
  `event=refused claim write`, which points at a refused write.
- **`supervise: a turn started`** and **`supervise: a turn ended`** at Info, each with the claim
  and its `generation`, and with `delivery=` where the turn is a task's, are how a reader tells a
  turn that started from one the daemon never saw, and a turn that ended from one still running.
  A start with no end means the turn is running, or that it ended another way: look for
  `supervise: process died`, `supervise: the agent's turn has not ended; suspending it mid-turn`,
  `supervise: claim failed`, `supervise: the agent reported its exit`, `supervise: the process
  speaks another plugin contract; relaunching it onto the current plugin`, or `supervise: the
  update round is over for this claim`, each of which says what became of the turn instead.
- **`supervise: the agent's busy answer records the claim working; its task waits for the end of
  the turn the agent is in`** at Info, with the `delivery` and the prompts still `outstanding`, is
  Oh My Pi answering a prompt with `Agent is already processing`: at the send, after its
  acknowledgement, or in the prompt's result. That answer means the session is in a prompt, so a
  ready or idle claim is recorded `working`, with a `supervise: a turn started` line that names no
  delivery, and its task is held for that turn's end rather than sent again at every sweep and
  hello. When the turn's start arrives, **`supervise: the turn the agent reported has begun`**
  records the delivery it confirms, if any. The daemon logs no second start.
  When no start or end arrives, the next sweep asks the agent.
  **`supervise: the agent is in no prompt; the turn it reported is over`** ends the turn.
  **`supervise: the agent did not say whether the turn it reported is over; the claim stays working and the next sweep asks again`** keeps it open.
- **`supervise: the agent refused the prompt; it is busy with the turn of an earlier prompt of
  this task, whose result settles the task`** (and the same line for an acknowledged prompt, and
  for `Oh My Pi ran no turn for the prompt`) is a re-send of a task whose first prompt Oh My Pi
  acknowledged and is still preparing: its pre-turn work, such as a memory recall, outlasted the
  daemon's five-second wait for the turn. The first prompt stays outstanding, its late turn
  confirms the task, and its result retires it, so a completion made in that turn is accepted and
  the task is not sent again after it. Nothing to do.
- **`supervise: the relaunch ended work the agent had running`** at Warn, with the `cause`,
  whether a `turn` and the task's turn (`taskTurn`) were cut off, the `background` work and its
  `kinds` the process last reported, and whether a report covers its last turn (`reported`), is
  a relaunch, a suspension, a failure or a stop that ended the process while work of its agent
  ran. A stop is `legion claims stop`, the operator's close of a tree stopping its other claims,
  or the daemon stopping a controller it launched, and its cause is `its claim was stopped`:
  every retry that keeps the session resumes the stopped claim's session, which is told what the
  stop ended. That is `legion claims retry` without `--fresh-session`, the daemon's own retry of
  a retired controller it keeps, the daemon's start of a retired worker's phase, and a child's next
  first phase start, which starts that child's own architect when an operator stopped it.
  A suspension that lands over a process the daemon had already found gone, as a fresh session
  over a dead role does, records the death in the runtime's words, not the suspension. The claim
  records it (the `ended_work` column of its row), and the first prompt the next process is sent
  carries a sentence naming it: in front of the task the claim holds, or, for a claim that holds
  none, alone
  in a delivery of the daemon's own (`supervise: the claim holds no task; a delivery of the
  daemon's own tells its agent what the relaunch ended`, whose id starts `relaunch:` and which a
  newer task replaces while no prompt of it is outstanding). That delivery is also given when the
  claim's held task is dropped at its send: the issue left the task's phase, the task is an ask
  an older daemon queued for an update round, or a root architect's held task names nothing any
  more. A root
  architect's catch-up opens with the same sentence, and the daemon-launched controller reads it
  in front of its start message. Every turn cut off is told that its subagents and background
  jobs are gone. A process whose newest activity report is older than the start of its last
  turn is told the background work that report named, and that the daemon has no report of what
  that turn started. A process in no turn that has no report of its last turn (it left no report,
  or only one older than that turn) is told that the daemon has no report of the background work
  of its last turn, and so that every subagent and background job it started is gone. Nothing to
  do; the agent checks what that work did before it repeats it.
- **`supervise: a turn took the prompt that told the agent what its relaunch ended`** and
  **`supervise: a turn took the prompt that told the agent of the session its claim abandoned`**
  at Info, each with the `delivery`, mark the claim's record told. A record is told when a turn
  confirms a prompt that carried its sentence, and never when Oh My Pi only acknowledges the
  prompt, since it can acknowledge and then answer busy. Nothing to do.

- **`supervise: the confirmation of the prompt that told the agent what became of its earlier
  work was taken back; the next prompt tells it again`** at Info, with the `delivery`, is the
  turn that confirmed the task no longer counted as the agent reading that prompt: the turn was
  another input's (an Envoy notice's, say), the prompt came to nothing (a refusal, a busy answer,
  or no turn), a provider error failed a model call of the turn, or the process ended in a turn
  that confirmed the task before the prompt's result came (while its send was in flight or it
  waited on its result), since only that result says the turn was
  the prompt's.
  The record is untold again, and the next prompt carries the sentence.
  Nothing to do.

- **`supervise: the claim abandons its session, so the record of what the old session's process
  ended is not told to the fresh agent; the abandoned session's sentence says that work is
  gone`** at Info is a fresh session: the claim's first task names the session it left behind,
  and the record of the old process's end is marked told with no prompt.
  A record written later, of the fresh session's own process, is told after the abandoned session's
  sentence, in the same prompt.
  Nothing to do.

- **`supervise: the daemon's own delivery of a relaunch's record has nothing to say, since that
  record no longer tells; it is dropped rather than sent`** at Info is a `relaunch:` delivery
  that the claim still held when its record was told by other means, as a fresh session's
  start tells it.
  Nothing to do.

- **`supervise: restoring a launch the previous daemon did not finish as launch_uncertain; no
  process is recorded for it`** at boot names a claim the store held live with no process, with the
  state it was stored in (`stored=`): a launch the previous daemon began and never recorded.
  The daemon relaunches its session once its orphan reconciliation has run.
  Nothing to do.

- **`supervise: refused a registration: the launch at its generation records no process`** and
  **`supervise: dropped a stale event`** with `event=StreamHello fence=process` mean a process
  registered or said hello for a launch the claim records no process for: a launch the daemon's
  stop cut short, or a retired process whose relaunch is waiting.
  The registration is refused with 409 and the claim stays `launching`; the next boot, or the
  relaunch, starts the claim's process.
  Nothing to do.

## The work loops or stops

These arrive as messages on the Dispatch issue:

- **`Issue reached review_round_cap=3: 3 rounds counted, 0 conflict rounds not counted. Legion prompted the implementer, the tester and the reviewer to agree on one list of every finding still open, which the implementer records on the issue and closes with one final patch.`** The
  task's counted rounds reached three (on the implementer's phases row where the issue has no plan
  rows)
  ([what counts a round](/legion/legion/concepts/#review-signalling)): only a review that requests
  changes raises the count, and one made while the daemon's request to merge the base forward onto
  the current head is open and not withdrawn is a conflict round, which the cap leaves out and the
  message's second number names. A request for changes at a head that only conflicts with its base
  counts. The daemon posts it,
  tells the architect and sends each agent of the task's implementation, testing and review steps
  a prompt on its role topic: talk to each other on Envoy, agree on one list of every finding still
  open, each with its file, its line and what closes it, and have the agent of the implementation
  step close it with one final patch. The prompt is kept for its agent as a hook's words are: it
  wakes a role whose pod an idle release took and waits for the woken session, and it is dropped
  once an hour has passed since the round or that role's last ready, whichever is later, with no
  session holding its topic. The daemon does all this once for each value the cap holds, so the rounds after it say nothing
  again until you change `review_round_cap` or the issue runs again as a new generation. The work goes
  on, and the architect decides in the same turn whether to narrow the next rounds, split work off (a sibling child, or, on a root, an ask whether the rest needs an issue), or
  let rounds that are converging run, and posts that decision on the issue; it asks you only for a
  decision that needs your authority. For an issue with a plan, the rounds are one task's: the
  line names that task among the agents it prompted and ends with it:
  `… the reviewer of task a to agree … one final patch. Task: a.`
- **`Legion hook work-back fired at 5 moves back: testing to implementing. Prompted: implementer, tester, reviewer.`**
  A hook of your `legion.yaml` ([hooks](/legion/legion/running-legion/#legionyaml)) counted that
  move back and fired: the daemon wrote the hook's words to each role the line names, on that
  role's own topic, and posted this record of it. Nothing is held: the phase the move opened
  started its worker, and each role answers in its own turn. No hook writes to an architect: the
  daemon's own wake to an architect is a notice. For an issue with a plan, the moves back are one
  task's, and the line ends with that task: `… Prompted: implementer, tester, reviewer. Task: a.`
- **A red check.** Nothing moves for it. The daemon names every check GitHub reported, with the
  conclusion GitHub gave it, in one message each to the architect that owns the issue, the worker
  of the issue's current phase and the implementer, and judges none of them. Re-run a check that
  failed on itself, have the implementer fix code that is at fault, or leave it to GitHub, which
  holds the merge under the base branch's own required checks.
- **A review round that no review decides.** Legion's reviewer must approve the head or request
  changes; a plain comment leaves the issue in `needs_review`, and the architect asks the reviewer
  for the decision. Only the review App or an account with write access to the repository decides a
  round, so an approval or request for changes from anyone else leaves it undecided too. A review
  from the review App decides a round only when it comes from the reviewer's own session: the
  daemon reads the review's Legion footer
  (`<!-- legion: {"session":"…","phase":"review","head":"…","entry":"…"} -->`) and requires the
  session it names to match the session recorded on the reviewer's claim. That footer also names
  the head the
  review read, and a review the review App submitted decides the round only when that head is the
  pull request's current head, compared exactly, whether the daemon heard of the review from its
  webhook or read it from GitHub's list. GitHub rewrites a review's `commit_id` to the current
  head, so its record of a review can name a head the review never saw, and no clock tells a force
  push that puts an earlier head back from the arrival of that head the first time; the footer is
  the review's own word for the code it read. A review-App review whose footer names another head,
  or none, is set aside and decides nothing, logged at warn as `workflow: a review decides nothing:
  footer names <sha>, not the head <sha>` or `… footer names no head`, with `footer_head` and
  `head`; the reason is kept on the reviewer's row and named in the stuck notice the architect
  gets, and the remedy is the reviewer submitting again at the head it read, which it takes from
  `gh pr view <n> --json headRefOid`. A person's review decides by its webhook on the `commit_id`
  that event carried; read from GitHub's list, where that id has moved, it decides nothing, logged
  as `workflow: a review decides nothing: a person's review read from the list`. A person's
  approval leaves the issue in `needs_review` until the reviewer completes its round, since an
  agent can approve on a person's account: a review the reviewer submits after it decides the
  round instead, and the reviewer's completion at the approved head with no review of its own ends
  the round on the person's approval. A completion at another head, or at none, leaves the round
  stuck, and the stuck notice names both heads: the reviewer has not read the approved code, and
  its review of the head ends the round. A review-App
  review with no footer at all, whose footer is not valid JSON (an unquoted placeholder left in
  it, say), or whose
  footer names another session (the controller's, an architect's), is set aside and decides
  nothing, logged at warn as `workflow: a review decides nothing: the review App submitted it from
  a session that is not the reviewer's`, with `footer_session`, `reviewer_session` and
  `body_truncated`. The reviewer's session is the one the claims record holds for the claim the
  daemon starts the reviewer under, in its first round as in every later one: recorded when the
  reviewer's agent registers, it stays on the claim through later rounds, releases and relaunches.
  While that claim records no session, or has no row - from the creation of the reviewer's claim
  until its agent registers, and again after its session is forgotten until the next one
  registers - a review-App review decides nothing and moves no commit, whoever submitted it,
  logged at warn as `workflow: a review of the review App waits: the reviewer's claim records
  no session, so the next read of the pull request's reviews judges it again`. That read, which
  the daemon makes when a role of the issue hands off and when it starts, judges the review again
  by the session recorded then.
  Envoy caps review bodies at 2048 runes, so the daemon restores a truncated review-App body from
  GitHub before reading its footer; a review it cannot restore (no review id) stays set aside with
  `body_truncated=true`. The remedy for this stall: the reviewer re-submits its review with the
  footer naming its own session. The daemon reads the author's permission from GitHub before it
  applies the review: an account GitHub answers `404` for, or a `403` that is not its rate limit,
  has no write access, and stands so for five minutes; write access is read again for every review.
  Any other failed read is retried, a rate limit once the wait GitHub names has passed, and while
  that wait stands the daemon reads nothing from GitHub. The daemon logs each review that decides
  nothing for permission reasons as `workflow: a review decides nothing: its author is neither the
  review App nor an account with write access to the repository`, with the author's login, and logs
  a permission it read as no write access with GitHub's own answer. A `403` that is not a rate limit
  is logged at error as `workflow: GitHub refuses the review App's installation a review author's
  repository permission`, naming the installation's owner: the review App's installation cannot
  read the repository's collaborators, so until it can, no review but the review App's decides a
  round.
- **A review round stuck on an approval of an earlier head.** The architect is told `the reviewer
  approved <sha> on pull request #<n>, which does not approve head <sha>: a push since may have
  changed code, so only an APPROVE of <head> or a REQUEST_CHANGES ends the round`. The approval
  counts for the head it names and no other, since any push may change code, and a push on its way
  from that head leaves it undecided until the new head arrives. The remedy is the reviewer's
  approval of the head itself, which ends the round once the record reaches that head and GitHub
  reports that head one the issue may advance on.
- **A later review round reads the whole change, or from an older commit.** The reviewer's task of
  a later round names `Last reviewed commit: <sha>`, and the reviewer reads the difference from that
  commit to the head. A review moves that commit only when it is the reviewer's own (its Legion
  footer names the session the reviewer's claim records), the reviewer's phase row holds the task of
  an entry, and the footer's `entry` is the entry on that row. Each task the reviewer gets in its
  round ends with that entry, `Review entry: <n>.`, the task of a wake that brought its pod back
  included, and the reviewer writes the number of the newest such sentence of its session into the
  footer in quotes, `"entry":"<n>"`. The daemon reads a positive whole number written as a JSON
  number (`"entry":7`) or as a string of digits (`"entry":"7"`); any other value, such as an
  unfilled `"<entry>"`, an empty string, zero or `null`, reads as no entry and costs nothing else,
  since the footer's session and head are still read. A review whose footer names no entry, or
  another one, such as a review of a round before a new generation or a carried hand-over's
  promotion entered the reviewer again, decides its round as any other and leaves the commit where
  it stands; so does a person's review. The next round then reads from an older commit, or the
  whole change where none stands, and a new generation clears the commit, so its first round reads
  the whole change. The footer of the reviewer's newest deciding review on GitHub shows which case
  holds.
- **The merger merges nothing.** It merges nothing while the head conflicts with its base, which
  GitHub can neither merge nor start pull-request CI for: the merger merges the base forward itself
  while the issue stays in `merging`, and it merges the new head once the checks the repository
  requires pass, with no new review. On a merge-queue base it enqueues whatever the repository's
  `squash_merge_commit_message` reads, and asks no person. A merge GitHub refuses is the merger's to decide
  on, quoting GitHub's own answer: wait for what GitHub waits for, merge again at the head it
  re-reads, fix in its merge of the base what the base's newer code breaks, send the issue back
  for a change to the change's own logic, or tell the architect what only a person can change. A pull
  request a person already merged needs nothing: the daemon reads that merge and closes the
  issue — or, for a root whose tree still runs, once the last other issue of that tree is done or
  parked.
- **An implementer's completion refused `HANDOFF_NO_PULL_REQUEST`.** The implementer's completion
  of implementing reads GitHub, as the implement App, for the open pull request on the issue's
  branch, `legion/<KEY>`. The issue moves on only on a pull request open at the completion's
  commit, or one the daemon recorded merged. One the daemon has not recorded yet (its opened
  webhook lost or still waiting) is recorded there and the issue moves on. A pull request merged
  while the issue was in `implementing` already told the architect (`pr-merged`), and the
  completion is applied and moves the issue on. With none, the completion is refused and nothing
  is recorded: `no open pull request on <owner>/<repo> legion/<KEY>; nothing was recorded. Open
  the pull request and complete again.` The implementer opens it and completes again at the same
  commit. With the open pull request at another head, the completion is refused too, and nothing
  is recorded: `the open pull request #<n> on <owner>/<repo> legion/<KEY> is at head <head>, not
  at this completion's commit <commit>; nothing was recorded. If <head> holds <commit>, stand on
  it (…), write the handoff record with head set to <head>, and complete again. If <commit> is
  newer, GitHub did not move the pull request onto your push: carry it with an empty commit of
  your own (…), push it, write the handoff record with head set to that new @-, and complete
  there.` The `legion` tool holds an implementing round's record `head` to `@-`, which
  `legion/<KEY>@origin` carries, so the completion's commit is on the branch already. When the
  pull request's head holds it, a newer commit is on the branch: the implementer stands on it
  (`jj git fetch`, then `jj new legion/<KEY>@origin`) and completes there with a handoff record
  that names it. When the completion's commit is newer, GitHub did not move the pull request onto
  the push: the implementer carries it with an empty commit
  (`jj new --no-edit --insert-after @- -m '<KEY>: carry the pull request to the pushed commit'`),
  pushes it and completes at that new `@-`. When the record holds the issue's pull request closed
  without merging, the refusal adds
  `pull request #<n> is closed; your architect was told and decides this issue's phase.`: the
  close already told the architect, and a pull request closed without merging never moves an
  issue on. When
  GitHub cannot be read (the token mint or the read fails), the completion is applied unread and
  the daemon logs a warning, `api: read the open pull request on a completing implementer's
  branch; …`; the issue moves on once a pull request is recorded open at the completion's commit,
  by its opened, a reopen or a push of that commit. A merge recorded after such a completion moves
  nothing: it tells the architect `pr-merged`, and the implementer's next completion moves the
  issue on it. A pull request recorded open at another head tells the architect, and when the
  daemon's next read of the issue finds none open on the branch the architect is told too
  ([An architect is told `pull-request-missing`](#an-architect-is-told-pull-request-missing)).
- **A worker's completion refused `HANDOFF_STALE_ENTRY`.** The phase the completing turn was
  working ended under that turn, and the role has since been handed the phase's work again: the
  issue left the phase and came back, as when a request for changes ended a review round the
  reviewer had not completed. The daemon ends no turn, so the turn reporting the completion is of
  an entry behind the one the role's phases row names, and nothing is recorded. The refusal
  names the issue, the role and the phase, the entry the completion is of and the entry the
  role's phases row is on, and then what decided it, which is one of four readings: the
  completion is at another commit than the head the record holds, or the record holds no pull
  request for the issue; it names no commit at all, so it says nothing about any head; the phase
  ends with no handoff record this role writes — retro and merging — so nothing the completion
  names says which entry's work it is, and no head it reports on answers for it; or the move
  that handed the phase out again moved the issue back, which asks for this phase's work to be
  done again whatever head the completion names. When the task of that entry already waits on
  the claim, the refusal says the turn began before it reached the session. It then tells the
  worker what to do in the same words the `legion` tool's description gives for the code
  (`packages/contracts/fixtures/daemon-api/stale-entry.json` holds the two equal): end the turn
  without completing; the task of the entry the phase is on is owed to the claim and the daemon
  sends it by itself, which it does on every admission pass and on a sweep each minute; and that
  task is work of its own, done at the head it names and completed with a handoff of its own,
  never the refused completion's record, commit or verdict. A testing entry after such a move is
  for the head the fix pushed, and the verdict on the head before it answers for nothing there.
  A completion at the head the record holds is taken rather than refused, where the phase ends
  with a handoff record this role writes and no move back raised the entry it is behind: the
  phase was handed out again at that same head, so the work the new entry's task asks for is the
  work that turn did. The same code on a completion of an entry above the one the phases row
  names is one the record never produces, since the daemon raises the row in the transaction
  that composes the entry's task; that refusal tells the worker to end the turn and tell the
  architect. Either refusal comes only while the role works the phase the issue stands in. A
  completion of another entry than the role's phases row names, from a role that no longer
  works the issue's phase — a taken completion sent again once it has moved the issue on, or one
  naming a newer record — is answered `HANDOFF_NOT_CURRENT_PHASE` instead, in the words the
  workflow answers that code with, `the <role> does not run phase <phase> of <KEY>; this
  completion changed nothing`, and nothing is recorded: the task of that role's entry was
  queued for the phase the issue has left, so the daemon drops it unsent and owes the claim
  none.

An issue that stays in `testing`, `reviewing`, `accepting`, `retro` or `merging` while its head
conflicts with its base is waiting on a merge forward or on nothing at all. The daemon
reads the pull request's mergeability twice, at least a minute apart, and acts only on a conflict
both reads report, and only when the next step needs a mergeable head. That is so in four cases.
The issue stands in `merging`. A check the base requires has no green result on the head once the
head's checks end: while a check of the head runs, the daemon waits for the head's CI settlement and
logs `workflow: a confirmed conflict needs no merge yet` with `headChecks` `running`. The base
requires a current branch. The daemon could not read the base's rules. In `testing` and
`reviewing` none of the last three asks a merge, so the round goes on at the conflicting head;
after a reviewer hands off its technical review without a decision, the daemon waits until
GitHub confirms that no check is running. Then it asks the implementer to merge if it cannot
read the base rules or a required check has no result at the head. If every step has run,
in `accepting` with no step after acceptance, or in `retro` on a run from before the retro moved
beside the merge, the
conflict waits for the merger. Its log says which: `workflow: a conflict
read waits for a second read` for a first read, `workflow: a second read did not confirm the
conflict` for a read GitHub took back or a second read whose attempts all answered no state (the
merge-state reads then follow the head), `workflow: a confirmed conflict needs no merge yet` with the
required contexts and the green ones, and `workflow: merge forward asked` with the reason. A read
GitHub answered before the newest read the record holds of the same head is dropped whole, with
`workflow: GitHub's merge state answered before the read the record holds; the read is dropped`,
so an answer that waited behind a newer one never releases a first read or clears a conflict. A merge
forward keeps the phase: the role asked — the implementer, or in `merging` the merger — merges in
the issue workspace and pushes with no handoff and no completion, the reviewer, where the merge
follows its technical review, is told to stop writing the workspace and not to complete its phase at
the old head, and is then told the new head, and `workflow: the merge forward landed`
names both heads. A completion of the phase the issue stands in that names a head a merge
forward replaced, the head an earlier merge forward replaced included, or that names no head once
a merge forward landed, is refused `HANDOFF_HEAD_MERGED_FORWARD` and moves nothing; the daemon
keeps the refusal, so the same call again is answered `HANDOFF_ALREADY_RECORDED`, and the
completion is made again at the new head. A completion of a phase the issue has already left is
recorded or refused as a completion behind its phase entry is
([Concepts](/legion/legion/concepts/#review-signalling)). A merge forward after the reviewer's
approval asks no new review. A red check sends nothing back from anywhere.

The pull request's state as the daemon sees it:

```sh
legion state --config legion.yaml --json | jq '.issues["<KEY>"].pullRequest'
```

The daemon reads the checks GitHub reports and judges none of them, so no state there holds work
back and no state there moves it. Read on GitHub what the base branch requires and what the head's
checks say: that pair is what decides whether the pull request can merge, and the merger waits on
GitHub for it.

## A repository change is not applied yet

The issue says `Legion did not move this issue off <owner/name>: <why>. <what to do> <when>`.
`<why>` names the GitHub App not installed on `<other>`, as `the implement App is not installed on
<other>` (or the review App's, or `the implement and review Apps are not installed on <other>`),
and `<what to do>` is `Install it on <other>, or set another repository (…).`
A repository GitHub does not have reads the same way, because GitHub answers its installation
read as it answers an App not installed.
A name that is no `owner/name` is said with what is wrong with the name in place of `<why>`, and,
since no App can be installed on such a name, `<what to do>` is `Set its repository (…).`
`<when>` is `Legion moves the issue at its next event or at Legion's next boot, once both Legion
Apps are installed on <other>.`, and for a name that is no `owner/name` `Legion moves the issue at
its next event or at Legion's next boot, once Dispatch resolves it to a repository both Legion Apps
are installed on.`

An issue's repository is the one Dispatch resolves for it: the issue's own, else its nearest
ancestor's in its own project, else the project's default.
The record follows that resolution.
A change of it moves the record onto the new repository in the next pass that reads the
resolution:
an event of the issue from Dispatch,
the hand-over that completes a child handed to Legion,
or the pass over every recorded issue that the daemon makes once a boot is over.
When GitHub does not answer that pass's reads of the repository (a failure, its rate limit, or no
answer in time), the issue is told nothing and nothing waits on the record:
the daemon reads the issue again from Dispatch's listing and GitHub until GitHub answers,
and then moves it, or says why not with the line above, with no event of the issue and no restart.
That read comes at once unless one already owed covers the issue (one owed for it, or the read of
every recorded issue a boot asks for);
otherwise, and after each read GitHub still does not answer, it comes at the latest at the next
run of one backoff all owed reads share, 30 s doubling to 10 min, which starts again at 30 s only
once no read is owed.
A pass that read the record before another pass moved it moves nothing either, since two reads of
Dispatch at one sequence cannot be ordered (a hand-over, or an event that arrives late, after a
pass over the listing):
the daemon owes that issue the same read of Dispatch's listing and GitHub, and the record ends on
what Dispatch resolves then.
The move sends nothing to the backlog, reruns nothing and starts no new generation, so the issue keeps its phase
and whatever runs for it.

A repository a role App is not installed on, or one GitHub does not have, is the one case the
daemon does not move the record onto.
The record keeps the repository it has, the daemon writes the line above on the issue once, and the
record carries the change that waits:

```sh
legion state --config legion.yaml --json | jq '.issues["<KEY>"] | {repo, repoChangePending, repoChangeReason}'
```

`repoChangePending` is the repository Dispatch resolves the issue to now, and `repoChangeReason` is
why the daemon has not applied it, the `<why>` of the line above.
Install both Apps on it, as for any repository the daemon leaves out
([The daemon will not start](/legion/legion/troubleshooting/#the-daemon-will-not-start)), or set
the issue's repository to one they are installed on.
When you install a missing App, nothing tells the daemon, and nothing it reads again on a timer
moves the issue.
The daemon uses no read kept from an earlier pass to write the correction: it reads both Apps, the
repository's name and its default branch from GitHub afresh at the issue's preparation, so the
issue moves at the issue's next event from Dispatch or at the daemon's next boot.
The boot's own listing writes nothing for the change; the boot asks for the pass over every
recorded issue instead, which reads GitHub once the boot is over.
Installing the App starts no pass by itself.
Before #4493 the daemon read Dispatch's repository mapping, and a read that served a mapped
repository again moved the issues waiting on it; the daemon reads no mapping now, so every waiting
change, on a mapped repository or not, waits for the issue's next event or the next boot.
To move the issue at once, restart the daemon.
Create no new issue for the work.

Dispatch resolving the issue to no repository is said the same way, as `Legion did not move this
issue off <owner/name>: its repository resolves to none. Set its repository (…).` followed by
`Legion moves the issue at its next event or at Legion's next boot, once Dispatch resolves it to a
repository both Legion Apps are installed on.`,
and leaves nothing waiting on the record:
there is no repository to move to until the issue, an ancestor or the project names one.

Under `runtime: kubernetes`, once the daemon has moved the record it replaces the issue's pod,
because that pod holds the clone, the gh directories and the token of the repository the issue has
left.
Every role in the pod is asked to push its work and to answer the update round, as for any other
pod replacement.
The issue's branch and its pull request are on the repository the issue left, and the
replacement makes no rescue: work a role has not pushed by the round's bound goes with the pod,
except on a kept volume (`runtime.kubernetes.sandbox.microvm.keep_volume`), where it stays in the
old repository's workspace on the volume, beside the workspace the next pod makes of the new
repository, until a reset or the issue's close deletes the volume.
A deployment on `runtime: tmux` reaches none of that: a pane is in no pod, so nothing is replaced
and no update round is opened, and each pane works the repository the issue left until its next
launch, which provisions it a workspace of the new repository on the daemon's host.
The next task of each worker of the issue names the new repository, the one the issue left and the
moment of the move, which `legion state --json` also shows on the issue as `repoBefore` and
`repoCorrectedAt`.

## A status change did not stick

The daemon owns a running tree's status. A status an agent session writes on a running root is set
back, and the tree's architect is told who wrote it. A person's move in the Dispatch dashboard, the
controller's `set_status`, or `legion issue status` from an operator's shell, is what takes a
tree out.

A person's move between the workflow's own statuses on a running issue does not stick either. The
daemon's status repair runs at each boot and then every `controller_wake_interval_seconds` (an
hour by default), and writes back the status of the phase the issue stands in. `backlog` or
`icebox` takes the tree out of the workflow, and the repair leaves it there.

When the daemon's own status writes to Dispatch are failing, `legion state` says so on its
`pending Dispatch status writes` line:

```text
pending Dispatch status writes: 2; the oldest, for WIDGETS-12, has failed 4 attempts, next at 2026-10-03T10:41:07Z: …
```

The writes are retried in order; the error at the end of the line is Dispatch's answer.

## An issue's stop or start waits behind its own launch

An issue's lifecycle rows — its starts, stops and suspensions, its branch, its workspace removal —
run one at a time, oldest due first, so a stop, suspension or later start of an issue waits while
the row it names runs. Most often that row is a start whose pod is still launching
([A pod does not come up](/legion/legion/troubleshooting/#a-pod-does-not-come-up)). Other issues
are not held, and the issue's own status writes, messages and notices run meanwhile.
`legion state` says so on its `held lifecycle rows` line, naming the row that has waited longest:

```text
held lifecycle rows: 1; the longest waiting, supervise row 802 of WIDGETS-12, has waited 2m30s behind row 801
```

`legion state --json` lists each under `heldOutboxRows`, with its `id`, `kind` and `issue`,
`waitedSeconds` counted from when the row came due, and `waitsOn`, the id of the running row. Once
such a wait passes two minutes the daemon logs a warning, `outbox row held behind its issue's
running lifecycle row`, with `row`, `kind`, `issue`, `waitsOn` and `waited`: search the log for
it, then look at what the row `waitsOn` names is doing.

## GitHub events wait

A pull request's opened, push, review or CI settlement, or a Dispatch status change, reaches the
daemon as a message on the `ENVOY_NOTIFICATIONS` stream and waits there until the daemon's durable
consumer for it gets to it. `legion state` shows how far behind each consumer is on
its `consumer` lines ([Running Legion](/legion/legion/running-legion/#observe)), and `--json`
under `consumers`:

```sh
legion state --config legion.yaml --json | jq '.consumers[] | {name, waiting, oldestAgeSeconds, lastHandledAt, stalled, unavailable}'
```

- **`waiting`** is how many messages the consumer has not handled: not yet delivered, or delivered
  and not yet acknowledged. It counts the events the daemon acknowledges without acting on too: a
  pull request on a branch that is not an issue's `legion/<KEY>`, a review or CI settlement of a
  pull request the daemon does not record, and a run of a workflow that is no configured deploy.
  Those take no database transaction, so a backlog of them drains quickly. `0 waiting` is a
  consumer that is caught up.
- **`oldest`** (`oldestAt`, `oldestAgeSeconds`) is how long ago the oldest waiting message was
  stored: how long the event at the back of the line has waited. Seconds are normal. Minutes that
  keep growing are a consumer behind its stream, and once it handles a message stored more than
  five minutes before, the daemon logs `intake: a durable consumer is behind its stream; …`
  ([GitHub, NATS and the Secrets Broker](#github-nats-and-the-secrets-broker)).
- **`STALLED`** (`stalled`) is messages waiting and none of that consumer's handled for 60
  seconds, since the last one (`lastHandledAt`) or, before the first, since the daemon started.
  The daemon is handling none of them: each delivery fails and is put back to retry (the database
  out of reach, say), or the message in hand does not finish. A message put back waits longer after
  each failure, from one second up to five minutes, and once JetStream has delivered it 21 times and
  an hour has passed since its first failure, the daemon gives it up and it waits no more
  ([A message the intake gave up](#a-message-the-intake-gave-up)). Search the daemon's log for
  the warnings that carry `retry_in` and `delivered` and name a `subject` of that consumer. The
  daemon writes one for each failed delivery: its message is the step that failed (each is
  listed under [A message the intake gave up](#a-message-the-intake-gave-up)), `error` says what
  fails, `delivered` how many times JetStream has delivered the message and `retry_in` how long
  the daemon waits for its next delivery. A handler that does not
  finish writes none of those lines while it holds
  ([a handling that outlives its window](#a-handling-that-outlives-its-window)).
  The stall is all that shows until the handler passes the intake handler limit and the daemon
  writes `an intake handler outran its limit and was cut`, so search for that line too
  ([GitHub, NATS and the Secrets Broker](#github-nats-and-the-secrets-broker)), whose entry
  says the limit this deployment runs with and where the daemon prints it. A consumer that
  stops is not a stall: it stops the daemon (`workflow intake stopped: …`).
- **A wake held for a release.** An Envoy listener's wake report that comes while an idle release
  of its pod runs waits on the wake consumer (`legion-go-<project>-wake`) until the release ends,
  for at most 15 minutes after the report. It counts in that consumer's `waiting`. Every 30 s the
  daemon applies it again and logs `an intake fact waits and is applied again after its delay` at
  INFO, with `retry_in` and an `error` that names the issue, the role, when the release was marked
  and the deadline. A report sent back to wait is not handled, so the consumer shows `stalled` after
  60 s when no other wake report is handled in that time. Past 5 minutes it also shows in the
  warning `intake: a durable consumer is behind its stream; …` with `delivered` above 1. Nothing
  to do: it ends when the release ends. A report the release does not end for within 15 minutes is
  dropped with the warning `wake: a wake that came during a release was dropped: the release did not
  end within 15 minutes of the report`.
- **`unavailable`** names what NATS did not answer in time, or refused; the rest of the state is
  served all the same. Every consumer is read at the same time, each within two seconds,
  so one consumer's read that does not answer leaves the others' as they are. `read the consumer's
  info: …` leaves `waiting` 0 and `stalled` false, since neither is known: check that the daemon
  reaches NATS and that the consumer exists (`nats consumer info ENVOY_NOTIFICATIONS <name>`).
  `read the oldest waiting message: …` leaves `waiting` and `stalled` standing and the oldest
  unknown (`oldest unknown` on the text line); that read has one second of its own. NATS refuses a
  request the daemon's user has no grant for without answering it, so a missing grant shows as
  `context deadline exceeded`, with the daemon's error line `NATS refused the daemon a permission:
  its NATS user lacks that grant` naming the subject. With subject
  `$JS.API.STREAM.MSG.GET.ENVOY_NOTIFICATIONS` it is the stored-message get
  ([Envoy](/legion/dispatch/envoy/#the-nats-grant-a-legion-daemon-needs)). A deployment gets that
  grant with the envoy-infra plugin release that carries it: until that release is applied, the
  oldest message is `unavailable` on each consumer while messages wait on it. The same get
  confirms the Dispatch consumer idle; when it does not answer within its bound, from a missing
  grant or a loaded NATS server, a reconcile reads the consumer as not idle and holds the roots its
  listing shows behind their log, and the hold poller releases them on the consumer's own count
  (WARN lines `the Dispatch consumer's next stored message could not be read` say which, naming
  both causes). That count can miss a message the server has stored and not yet counted, so a held
  root can be released a moment early.

While a GitHub event waits, or was lost on its way, nothing comes round to make up for it on a
timer. The daemon's read of an issue's pull request
([Running Legion](/legion/legion/running-legion/#the-github-apps)) is the backstop, and it runs
at the daemon's start and after every handoff: it records the open pull request GitHub lists on
the issue's branch, and applies a head, a review or an approval-carrying push GitHub shows. An
event that waits for a phase no handoff is coming for waits for the consumer to catch up. An event
the daemon gave up waits for a replay ([A message the intake gave up](#a-message-the-intake-gave-up)).

## A message the intake gave up

The daemon takes each GitHub event, each Dispatch event and each wake report of the Envoy listener
as a message of one of its three durable consumers ([GitHub events wait](#github-events-wait)).
When the handling of a message fails, the daemon puts the message back, and JetStream delivers it
again: one second after the first failure, and twice as long after each later failure, up to five
minutes. When GitHub's rate limit names a longer wait, the daemon waits that long. Each failure
writes one warning, which carries the failure's `error`, the wait (`retry_in`), JetStream's count
of the message's deliveries (`delivered`), and the message's `subject` and `stream_seq`. Search for
`retry_in` and `delivered` together to find every one of them, because the warning's message is
the step that failed. Six name a step of the handling: the first five are the reads and
preparations the daemon makes before the event's database transaction, and the last is that
transaction:

- `read whether the pull request is recorded`
- `prepare the issue's repository`
- `prepare the review's issue`
- `restore the review's truncated body`
- `read the reviewer's repository permission`
- `retryable intake processing failure`

Three more name a write of the record itself, which failed, so the message waits for its next
delivery rather than being given up: `record the give-up of a message that does not decode`,
`a message that does not decode has no metadata to record it under` and `give up a message whose
delivery did not end`. A record write that fails after a failed handling writes the warning
`intake: the give-up record of a delivery was not written; the delivery goes on without it`, then
that handling's own line from the six above.

From the first failure the daemon keeps the whole message in its database, with the error of the
last failure.

The daemon gives the message up, and stops taking it, for one of five reasons, which the record
keeps:

- **`bound`**: JetStream has delivered the message 21 times, and its first failure is at least an
  hour old. With the waits above, both are true at the 21st delivery, about 64 minutes after the
  first.
- **`did not end`**: one delivery ended in no recorded failure, because the daemon stopped or
  crashed while it ran or because the record of its failure was not written, and the bound is
  reached. The next delivery gives the message up before its handler runs again.
- **`retention`**: the stream would delete the message before its next delivery.
- **`undecodable`**: the message does not decode. The daemon gives it up at its first delivery.
- **`consumer moved past`**: the consumer moved past the message without delivering it again,
  because the consumer was made again past it or the stream deleted it. A sweep finds such a
  message within a few minutes. Its record keeps the error `the consumer moved past it without
  delivering it again`, so the error of its handling is in the earlier failure warnings (those
  that carry `retry_in` and `delivered`) with the same `stream_seq`.

A message given up is terminated: JetStream does not deliver it again, and its consumer counts it
as handled and moves past it. The daemon writes one error line, `intake: a message was given up`,
with `consumer`, `subject`, `stream_seq`, `delivered`, `reason`, `record` (the record's id) and the
start of the `error`. Where the record cuts the error, the lines `intake: a given-up message's error
in full; …` with the same `record` carry the whole of it. The record stays open until a replay or a
discard closes it. While a controller is registered, the daemon also tells it: one
`intake-gave-up` notice goes a minute after the first give-up, counts each give-up of that minute
(`count`), and names up to 100 of them by record id, consumer and subject (`giveUps`).

An operator acts on the records with `legion intake replay` and `legion intake discard`
([Running Legion](/legion/legion/running-legion/#replay-or-discard-a-message-the-intake-gave-up)),
and the controller with its `legion` tool's `replay_give_up` and `discard_give_up`. Each takes one
record by its id (`--give-up`, or `giveUp`), or every open record of one consumer at or below a
stream sequence (`--consumer` with `--through-seq`, or `consumer` with `throughSeq`).

1. **Read the give-ups.** `legion state` prints one line for each consumer with open give-ups,
   with how many and the newest stream sequence among them, and one line for each of the ten
   newest:

   ```text
   intake give-ups legion-go-WIDGETS-dispatch: 1 open, newest seq 48213
   intake give-up 412 legion-go-WIDGETS-dispatch notifications.dispatch.issue.WIDGETS-14.issue.updated seq 48213 gave up 2026-10-03T08:55:02Z after 1 deliveries (undecodable): Envoy envelope payload is not JSON
   ```

   `legion state --config legion.yaml --json | jq .intakeGiveUps` lists the 50 newest, each with
   the first 300 characters of its `lastError` ([Running Legion](/legion/legion/running-legion/#observe)).
   The controller reads the counts in `read_state`'s summary, as
   `intake give-ups <consumer> open <n> newest seq <seq>`, and the record ids in the notice.
2. **Find the cause in the last error.** The subject names the event:
   `notifications.dispatch.issue.<KEY>.…` is an event of that issue, and
   `notifications.github.<owner>.<repo>.…` an event of that repository. Search the daemon's log
   for the give-up line with `record=<id>`. The controller's tools show no record's error: a replay
   of one record by its id answers `failed` with the error, and leaves the record as it was.
3. **Have the cause removed.** A cause outside the daemon, such as the database out of reach, a
   Dispatch or GitHub outage, or GitHub's rate limit, needs no change to Legion: go on once it has
   cleared. A defect in the daemon needs a fix that runs in the daemon:
   hand the defect over as an issue for Legion. The controller
   hands over a clear defect as its skill says.
4. **Replay once the fix runs in the daemon.** A replay applies the stored message through the
   handling a live delivery takes, and publishes nothing to the stream. It judges the fact against
   the records as they stand now: however late the replay comes, a fact older than what an issue
   or a pull request holds moves no record back, and it wakes no worker for a head the pull
   request has left. Replay one record by its id, an open one or a discarded one, or every open
   record of one consumer at or below a stream sequence. The newest sequence on the consumer's
   line takes all of them:

   ```sh
   legion intake replay --config legion.yaml --operator-token-file operator-token --give-up 412
   legion intake replay --config legion.yaml --operator-token-file operator-token --consumer legion-go-WIDGETS-dispatch --through-seq 48213
   ```

   Read the outcome of each record. `applied` (its fact applied now), `already applied` (the
   daemon had applied the same fact before, so nothing changed) and `no fact` (the message holds
   nothing the daemon acts on now, such as an event of a repository it no longer hears) each close
   the record. `failed`, with its error, leaves the record as it was. One call takes at most 100
   records, the lowest stream sequences first, and `remaining` counts the open records of the
   selection left after it: make the same call again. A record that fails stays open and comes
   first again at the next call, so once 100 records keep failing, no bulk call reaches the
   records after them. Discard those that can never apply, or replay a record after them by its
   id.
5. **Discard a message that can never apply**, with the reason: most often a payload that does
   not decode, which its producer should not have published. A discard applies nothing. Its record
   stays, with the time, who discarded it (`operator`, or `controller session <id>`) and the
   reason, so a replay by its id undoes a wrong discard. A discard of a consumer's records passes
   over a record that a running replay holds.

   ```sh
   legion intake discard --config legion.yaml --operator-token-file operator-token --give-up 412 --reason 'the payload is not JSON, so no release can apply it'
   ```

The daemon refuses a discard whose reason is blank or longer than 2,048 characters
(`400 GIVE_UP_REQUEST_INVALID`), an id of no give-up of this project (`404 GIVE_UP_NOT_FOUND`), a
replay of a record a replay closed and a discard of a closed record (`409 GIVE_UP_CLOSED`, naming
how and when it closed), an id that a running replay holds (`409 GIVE_UP_BEING_REPLAYED`), and
every call to a daemon that runs no intake (`503 NO_INTAKE`).

## An issue whose Dispatch event log cannot be read

The daemon logs the error line `workflow: the listing leaves out of admission an issue whose
Dispatch event log cannot be read` with four fields:

- `issue`: the issue's key.
- `event`: the place of the event that the daemon cannot read in the issue's Dispatch event
  log, counted from 1.
- `seq`: the Dispatch sequence of that event where the event itself decoded, and 0 where it did
  not.
- `error`: the error, which names the issue and the cause.

The boot's listing of Dispatch's issues, or the listing of a repository recovery
([Running Legion](/legion/legion/running-legion/#the-projects-repositories)), found a root in
`triage` that carries the `legion` label and that the daemon does not record. For such a root,
the daemon reads the issue's whole Dispatch event log to learn who set the label: the daemon moves
the root to `todo` itself only for a label a person set. The daemon could not read this log, for
one of two causes:

- The log holds an event that the daemon cannot decode. It is an event that does not decode as a
  Dispatch event, or an `issue.created`, `issue.updated` or `issue.closed` event whose payload is
  no JSON object, whose `status` is not a string or whose `labels` is not a list of strings (a
  `null` reads as absent).
- A page of the log holds an event that the daemon cannot read: the event does not decode as an
  object with a whole-number `seq`, or its `seq` is not above the `seq` before it (0 before the
  first event). Its `error` holds `page issue events for <KEY>:`.

So the daemon cannot tell who set the label. It leaves the root out of admission: it records
nothing, queues nothing and writes nothing to Dispatch. The rest of the listing applies. The line
comes back at every boot and at every recovery of the root's repository, because the daemon reads
the whole log from its start and Dispatch never rewrites a log.

While the daemon does not record the root, a live event that still shows the root labelled and in
`triage` reads the log too. Its preparation fails the same way, with the warning `prepare the
issue's repository`, and the intake gives the message up at its bound
([A message the intake gave up](#a-message-the-intake-gave-up)). A replay of that give-up fails
the same way while the daemon does not record the root, so discard a give-up whose root stays
unrecorded, with the reason.

A person ends the line, whatever its cause. Either the person moves the issue to `todo`, which
admission takes without reading the log, or the person takes the `legion` label off. Any other
move out of `triage` ends the line too.

Any other failed read of the log, every refusal of it included, is not this line: it fails the
whole listing and leaves no root out. A recovery reads the listing again later. The boot does one
of two things:

- It waits and reads the listing again when Dispatch is out of reach: no answer, a 5xx, a `401`,
  `403`, `408` or `429`, or a 4xx without a Dispatch error code.
- It stops and names the error on every other failed read: the `400 INVALID_QUERY` of a query
  out of the route's bounds, the `404` with the message `no route for …` from a Dispatch that
  does not have the events route yet, any other 4xx with a Dispatch error code, a refusal of the
  transport (for example a TLS alert), or an answer whose body is not a page of events.

Dispatch's events route answers `200` for an issue that it does not hold, and it makes its
refusals (the credential answers, the `400 INVALID_QUERY`, the `no route` 404) for every request
alike, so those refusals are not about one issue. A 5xx can be about one issue: an ask event in
its log whose stored payload Dispatch cannot read answers `500` for that log alone. The boot then
waits on that issue, and the error it logs at each attempt names it (`prepare who set the label of
<KEY> for admission: …`). To let the boot complete, move that issue out of `triage`, to `todo`,
or take its `legion` label off: the next attempt reads no log for it, and the listing applies.

### A recorded issue whose next change's `todo` the listing shows

The same line also comes from a recorded issue whose next change's own `todo` write the daemon has not yet seen come back.
For such an issue, when the listing shows another status than the record, the daemon reads the issue's Dispatch event log after the record's sequence and up to the listing's, to learn whether the status the listing shows is that write's (its event carries the write's `write_id`).
When that read cannot decode an event, the line above names the event, and the daemon leaves that one issue out of the listing's admission.

When Dispatch answers that read with a 5xx, the daemon logs the error line `workflow: the listing leaves out of admission an issue whose Dispatch event log read Dispatch answered with a server error; the retry after the boot reads it again`, with the fields `issue`, `status`, `code` and `error`, and leaves that one issue out too.
Every other failure of that read (no answer at all, or any 4xx) fails the whole listing, as for the label's read above.

An issue left out either way is not lost: after the boot, once the daemon has prepared the repositories its records name, it reads the project's listing and that issue's log again, first after 30 seconds and then at a doubling interval up to 10 minutes.
Each failed attempt is logged.
Once both reads succeed, the listing's status applies as the boot's listing would have applied it.
The retry ends there, or earlier once the issue leaves the workflow or the daemon has applied a fact of the issue at or past the listing's sequence.

A 5xx clears by itself: once Dispatch answers the read, the next attempt applies the listing's status, and nobody needs to act.

An event the daemon cannot decode fails every attempt the same way, because Dispatch never rewrites a log.
The line comes back at each attempt, every 10 minutes once the interval has reached its cap, and the listing's status never applies.
The retry ends only once the daemon applies the issue's next event or the issue leaves the workflow.
A person ends the line: any change to the issue in Dispatch, such as a new title or a move to another status, writes the issue's next event, and once the daemon has applied that event the retry no longer reads the issue.

## An architect is told `pull-request-missing`

The notice's reason names the issue, the repository, the branch and the handoff commit: `<KEY>'s
implementer completed at <commit>, and GitHub shows no open pull request on <owner>/<repo>
legion/<KEY>, so <KEY> stays in implementing.` The daemon's read of that issue — made at its own start and after
every handoff — found an issue in `implementing` whose implementer recorded its handoff, with no
open or merged pull request recorded and none GitHub lists open on its branch. That happens
when the implementer's completion was applied without GitHub's answer (the read failed), or when
the pull request was closed without merging since. A pull request merged since tells the architect
`pr-merged` instead, and the implementer's completion moves the issue on it. The issue stays in
`implementing` until a pull request is open on the branch at the handoff commit. The implementer
opens it, and the daemon records it from its webhook or its next read of the issue. The daemon
then moves the issue to its task's next step, or to its merge and its retro where implementing is
the last step. When the work should not go on, the architect decides the issue's phase as for a pull
request closed without merging. The notice comes once per handoff commit, from whichever read
finds it first.

The same notice tells of a completion that waits on a pull request open at another head:
`<KEY>'s implementer completed at <commit>, and its pull request #<n> on <owner>/<repo>
legion/<KEY> is open at <head> as the daemon records it, so <KEY> stays in implementing: …`. The
daemon moves an issue on only on a pull request at the commit its implementer's completion
reports, so a pull request that opens, reopens or is pushed at another head after that completion
leaves the issue waiting, and so does one recorded at another head when the completion was
applied without GitHub's answer. The reason gives the way on for the two heads it names: where the
pull request's head holds the completion's commit, the implementer stands on that head
(`jj git fetch`, then `jj new legion/<KEY>@origin`) and completes there with a handoff record that
names it; where the completion's commit is newer, GitHub did not move the pull request onto the
push, and the implementer carries it with an empty commit of its own, pushes it and completes at
that new commit. The daemon then moves the issue on. This notice comes each time the pull request
opens or reopens, or its head moves, at a head other than the completion's commit, a head already
told among them, and once when the daemon holds a completion applied without GitHub's answer on
such a pull request. A pull request the daemon records from a completion's own read of GitHub
tells nothing: that completion decides the issue.

## GitHub, NATS and the Secrets Broker

- **`github_app_not_installed: <role> not installed on <owner>`.** Install that GitHub App (the
  implement or the review App) on the repository's owner.
- **`NATS refused the daemon a permission: its NATS user lacks that grant`** (an error line with
  the `operation` and `subject`). The daemon's NATS user is missing a grant;
  [Envoy](/legion/dispatch/envoy/) lists the subjects it needs. A daemon can boot healthy and
  consume events with one grant missing, so search the log for this line after a NATS change.
- **`intake: an earlier release's durable consumer's delete was not answered in time, …`** (a
  warning with `consumer`, `subject`, `bound` and `error`). Once its consumers are open, each
  start deletes the consumers the daemon's earlier releases made for its project, today
  `legion-go-<project>-dispatch-server`, and waits `bound` for each answer. When the
  `NATS refused the daemon a permission` line names the same `subject`, the daemon's NATS user
  lacks the grant for that delete, and the consumer stays on the stream; with no such line, NATS
  was only slow, and may still delete it. The daemon starts either way. Give the user that delete
  ([Envoy](/legion/dispatch/envoy/#the-nats-grant-a-legion-daemon-needs)), and the next start
  deletes the consumer. A daemon that connects with a service token through the NATS auth service
  gets the auth service's daemon grant (`natsgrant.Daemon()`) whole, which holds no consumer
  delete: on such a daemon both lines are expected at every start, and no grant an operator sets
  can remove them until that grant holds the delete for each project. Search its log for refusals
  of other subjects. `intake: an earlier release's durable consumer could not be deleted, …`
  is a delete that failed with another error, which the line's `error` names.
- **`intake: a durable consumer is behind its stream; every event it has not reached yet waits for
  it`** (a warning with `consumer`, `behindSeconds`, `pending` and `delivered`). The daemon is
  handling events JetStream stored more than five minutes before; it says so at most once a minute
  per consumer. `pending` near zero with `delivered` above one is most often one event retried
  after failures, not a backlog: a retried event keeps the time it was first stored. It can also
  be a second delivery of one event, which raises `delivered` with no failure of its own ([a
  handling that outlives its window](#a-handling-that-outlives-its-window)); the line `an intake
  fact was delivered again and dropped as already applied` is what names one. On the wake
  consumer it can also be a wake report held for a release, which is expected
  ([GitHub events wait](#github-events-wait)).
  Every event that consumer has not reached waits: on the GitHub consumer a pull request's opened
  or push, on the Dispatch consumer a status change. `legion state`'s `consumer` lines
  (`consumers` in `--json`) show how many wait and how old the oldest is now, and whether the
  consumer has stalled ([GitHub events wait](#github-events-wait)). The daemon's read of an
  issue's pull request, at its start and after every handoff, still records the pull request
  GitHub lists, applies a lost head, review or approval-carrying push, and tells an architect
  `pull-request-missing`, so an issue whose next handoff lands does not wait for the backlog to
  drain.
- **A head got no `CI settled` message.** The Envoy listener and the daemon each write a line
  that says where the settlement stopped. Each line names the head and the generation, and the
  publish line and the drop lines also name the snapshot, so a drop line matches the publish line
  of the same settlement. Each line is written once for each record state or settlement while the
  listener or the daemon runs, and again after a restart of it, or once the daemon has kept 4,096
  dropped settlements since: each remembers in memory what it logged.
  - The listener writes `checks held a head` for a head's record that it has
    not settled after 10 minutes with no event. The line names what holds the record: `running`
    names each check run that has not finished, `suites` names each check suite that holds it,
    with its App: a suite not completed that is GitHub Actions' or whose App the record does not
    know, or a GitHub Actions suite of a workflow run waiting for a person to approve it (a fork's
    pull request from a first-time contributor), which GitHub reports completed with
    `conclusion=action_required` and no pull request listed, and which the record holds as
    `status=waiting conclusion=action_required` until the approved runs are read; the same suite
    listing its pull request, as a bot's review wait on a head in the pull request's own
    repository, holds nothing. `overflowed`, `no_run_id`, `legacy`
    and `claimed` name the other holds. It is a warning when every recorded check run has
    finished. The listener reads the record from the bucket's
    stream leader for this line; when that read fails, the line is a warning with
    `record_unread`, the read's error, and names the head and its holds without `running`,
    `suites` or `no_run_id`. A read that finds no record writes no line: the bucket has moved on
    from that record, and a later record that is still held gets its own line.
  - Where that record waits on a check run that has not finished or a suite that holds it, and a
    webhook wrote it (the record's `webhook` mark), the listener also asks Dispatch to read the
    head from GitHub, and writes `checks asked Dispatch to read a held head from GitHub` with
    `asks` and `next_ask_in`; `pending` is true where the request it wrote before is still
    waiting. It asks again after 20 minutes, then a wait that doubles up to 6 hours, while the
    record keeps the same snapshot. Dispatch writes `ci verify read a held head from GitHub` for
    each request it answers; a run GitHub finished then reaches the record and the head settles.
  - A record without the `webhook` mark asks nothing: a fork's head, whose webhooks name no pull
    request, held on a workflow run waiting for approval or not, and a head whose record a
    listener of a release before #6376 wrote, until a webhook of a listener that marks records
    marks it. Dispatch's CI reconcile reads such a head itself, while its pull request is open at
    that commit. Beside a listener that marks records it reads it 10 minutes after its first read
    and then on a wait that doubles up to 6 hours, and writes `ci reconcile reads a head again
    later: its record carries nothing on by itself` with `retry_in` at each read. Beside a listener
    of the release before, which marks no record, it reads every open head again in turn, stamped
    or not, those it has not read first, the newest event first, and then those it read longest
    ago, and its pass line reads `listener_marks=false`; so a head it stamped beside a listener
    that marks records is read again too, from an hour after the last mark a listener's webhook
    wrote, and a head it gave up is read again once in each round. It tells the two listeners apart
    by the newest webhook mark the CI bucket holds, which no write of Dispatch's moves, so a restart
    of Dispatch beside a listener that marks records reads no head an event left read. No pass
    clears the stamps of other heads. A pass whose read of those marks fails writes `ci reconcile
    did not read the webhook marks of the CI bucket`, its line reads `marks_read=false`, and it goes
    on with what the reads before it found; a process none of whose reads has succeeded, and one
    whose last read that succeeded is more than an hour old and that has not served every period
    of the last hour, as after a gap, reads every unread head in turn and no stamped head until a
    read succeeds or it has served a whole hour. Approved or rerun CI reaches the record at its
    next read.
  - The listener writes `checks settlement published` for each settlement it publishes.
  - The daemon writes one line for each checks settlement it drops before it applies it:
    `intake: a checks settlement was dropped: the decoder refused it` (a warning that names the
    field in `reason`, and the `sha`, `generation` and `snapshot` of the payload where each
    reads), `workflow: a checks settlement was dropped: no pull request is recorded
    for it`, `workflow: a checks settlement stands for no head the record holds` (with
    `recorded_head` and `head_run_open`), and `workflow: a checks settlement of the head was not
    applied` (with `classification`, `stale` or `conflict`). The daemon gives up a settlement
    envelope that it cannot decode at all, such as one whose source is not `github`, at its first
    delivery ([A message the intake gave up](#a-message-the-intake-gave-up)). It keeps the message
    in its database and writes the error line `intake: a message was given up`, with the reason
    `undecodable` and the `subject`. The state counts the message in `intakeGiveUps`. While a
    controller is registered, the `intake-gave-up` notice also counts it. A settlement delivered
    again after it applied writes no line.

  A published settlement with no new `CI settled` message, no drop line and no give-up line is one
  of four things:
  - The daemon applied it, and the line it would tell is the line it already told for that head,
    so it tells nobody again. The earlier `CI settled` message of that head stands for it.
  - The daemon applied it on a tree that lingers after its root left the workflow, where the
    daemon tells nobody.
  - The daemon applied it and woke the released worker of the issue's open phase, with a task that
    names the settlement: `wake: a released pod is coming back`, kind `checks`, whose `detail`
    starts with the head's first 12 characters. For an issue in `accepting` it woke instead the
    released architect that owns its acceptance, which can be an architect above the issue: that
    line's `issue` is then the owner's, not the issue's, and its `detail` starts
    `the head of pull request #<n> of <issue>:`, naming the pull request and the issue it settled,
    then the head's first 12 characters.
    That task is the woken role's `CI settled` message.
    Each other released role's message ends `outbox role message finished undelivered: its role's
    pod is released, and the message is not worth a wake`, unless a project pause holds it for the
    role, when it waits for the role's launch.
  - In every other case, it was lost between the listener and the daemon.

  No line at all for a finished head means that no event of that head reached the listener's
  record.
- **`an intake handler outran its limit and was cut`** (a warning with `consumer`, `event_id`,
  `fact` and `limit`). One message's handling ran past `limit`, the handler limit
  `worker_rpc_timeout_seconds` derives for this deployment, so the daemon cancelled the
  handling's context and naked the message: nothing of that event was applied. Intake reports
  the message in progress only until the limit, and the handler returns once the step that is
  running honours the cancelled context, which every step does at once today; only then is
  this warning written and the message naked. The event is sent again, and its `delivered` count
  goes up by one, no sooner than that return: one nak delay after the nak (a second after the first
  failure, twice as long after each later one, up to five minutes), or at the consumer's next pull
  where the step held the handler past about one acknowledgement window
  after the limit ([a handling that outlives its window](#a-handling-that-outlives-its-window)).
  The reports stop at the limit, so a handler cut there has had no report for whatever it ran
  past the limit. A step that ignored the cancelled context would hold the message, and this
  warning, for the whole of its own run. Between this
  warning and the nak the daemon writes one more line under the same `event_id`, naming the
  step that was running, with the error `context deadline exceeded`; this warning is the one
  that names the cut. Every step is a `pgx` call or a Dispatch or GitHub read that gives up on
  a cancelled context, so the wait for the return is short, and each read is cut on its own at
  the acknowledgement window, so a handling that reaches the limit is most often waiting on the
  database. One Postgres advisory lock is what
  it most often waits on,
  `pg_advisory_xact_lock(hashtext('legion.apply_fact'))`, which every fact takes for the length of
  its transaction and the daemon's other lifecycle writes take too, so the holder is as often one
  of those as another fact. Ask the daemon's database who holds it rather than guessing:

  ```sql
  select a.pid, a.state, a.xact_start, a.query
    from pg_locks l
    join pg_stat_activity a on a.pid = l.pid
   where l.locktype = 'advisory'
     and l.classid = (hashtext('legion.apply_fact')::bigint >> 32 & 4294967295)::oid
     and l.objid = (hashtext('legion.apply_fact')::bigint & 4294967295)::oid
     and l.objsubid = 1
   order by l.granted desc, a.xact_start;
  ```

  The first row is the holder, the rest are waiting on it, and `xact_start` says how long it has
  held. The next delivery of the same event takes the same path and is cut the same way, until the
  daemon gives the event up at its bound ([A message the intake gave up](#a-message-the-intake-gave-up)).

  The limit this deployment runs with is in the daemon's log at every boot, in a line beginning
  `intake: one fact's handling is cut after <n>s`, at warn when the limit is above an hour,
  where the cut comes too late to return a wedged handler's message while an operator is still
  looking. At the ten-minute floor that line names the floor as what decided the limit; above
  it, `legion config check` prints the same sentence, which an operator can read before
  a rollout. The limit is one acknowledgement window for each of a review's three bounded reads
  and one more for the fact's transaction and its wait on the apply lock, never below ten
  minutes, so `worker_rpc_timeout_seconds` is the key that changes it.
- **`intake: fact stage timing`** is a temporary, bounded diagnostic of the three live intake
  consumers, including facts that finish inside their acknowledgement window.
  Each consumer gets its first 1,000 decoded fact handlings during the first ten minutes of intake.
  Separate allowances prevent a busy consumer from taking another consumer's sample.
  There are at most 3,000 fact lines, three start lines and three end lines per daemon intake.
  Replays, API and supervision facts, undecodable messages, and messages with no fact are not sampled.
  Sampling changes no consumer filter, transaction, retry or lock rule.

  `intake: stage timing sample started` names each `consumer`, `facts_per_consumer` and `window`.
  Each fact line names its `consumer`, `subject_class`, concrete `fact` type, `event_key`,
  `delivered`, and, when metadata parsed, `stream_seq` and `delivery_seq`.
  `event_key` is the SHA-256 of the event ID after the store's text normalization.
  The raw ID, subject, payload and error text are not included.
  Classes are `push`, `pr`, `review`, `checks`, `wake`, or a concrete Dispatch fact type.
  `outcome` is `applied` (including committed refusals), `duplicate`, `no_transaction`, `waiting`,
  `retry`, or `commit_unknown`.
  An unknown commit remains unknown even if the store confirms it later.

  The six durations and `total` measure only the sampled `handleMessage` call.
  Work before that call is not timed: decoding, and the transaction that notes a repeated delivery.
  Work after it is not timed either: the acknowledgement, nak or termination,
  and any write or deletion of the message's failure record.
  All six duration fields are present, in this order:

  - `prepare`: the call's work before it asks for the pool's turn, including preparation and handler reads.
  - `turn_wait`: waiting for the in-process fact turn.
  - `lock_wait`: acquiring a connection, beginning the transaction and taking the advisory lock.
  - `handler`: the transaction body after the lock, including deduplication, handlers and settlers.
  - `commit`: the return from that body through the commit and first hook's turn release.
    On failure it includes rollback or commit-outcome settlement instead.
  - `after_commit`: the remaining commit hooks and return from the handling.

  `total` is their sum.
  Text logs show duration strings, and JSON logs show nanoseconds.
  `last_stage` names the last stage entered.
  If handling stops early, that stage includes the time until return, and later fields are zero.
  `commit_observed` says whether the first commit hook ran before the handling returned.
  For a known commit, the handling returns after all hooks.
  An unresolved commit line times only the return, not any hooks the outcome watcher runs later.
  Timestamps stay in memory, and the timing line is written once after the handling returns.
  No timing log or extra database statement runs under the fact lock.

  The window closes at ten minutes or when intake stops, whichever comes first.
  Its end lines wait for sampled handlings already in progress to return.
  `intake: stage timing sample ended` reports `sampled`, `excluded` and `reason` for each consumer.
  `excluded` counts decoded fact handlings left out by that consumer's count limit during the window.
  Facts after the window closes are neither timed nor counted.
  Quiet consumers can therefore end with fewer than 1,000 samples, including none.
  Read the stage durations rather than treating filtering or a shared lock as a measured cause.
  The pull request that corrects the measured cause also removes this diagnostic.

- <a id="a-handling-that-outlives-its-window"></a>**`an intake fact outlived its acknowledgement window and was held in progress while it ran`**
  (an info line with `consumer`, `event_id`, `delivered` and `took`). The handling took longer
  than the consumer's acknowledgement window (`worker_rpc_timeout_seconds`), and intake reported
  the delivery in progress for `took`. The fact was applied: this is a fact that is slow, not one
  that failed.
  One of them asks nothing of an operator.
  If `took` approaches the handler limit, or many slow facts occur, inspect their stage records when available.
  When metadata is available, match a slow fact to its stage record by `consumer`, `stream_seq` and `delivery_seq`.
  The sequence fields are present only when the delivery's metadata parsed.
  `delivery_seq` distinguishes separate deliveries of the same event.
  Only a selected handling has an `intake: fact stage timing` record.
  The sample selects each consumer's first 1,000 decoded fact handlings that start during its first ten minutes.
  A selected handling can finish after that window.
  Slow-fact logging continues after sampling stops.
  A delivery outside the sample has no stage timing record.

  The three entries above link here rather than say this again. Four things decide whether a
  second delivery of one event follows.

  - Nothing reaches this consumer while a handler runs. It asks for one message at a time and has
    no pull outstanding until that handler returns, except where the client reconnects and asks
    again.
  - The progress report keeps the message from falling due at all, while each report reaches the
    server before the window lapses: each report starts the window again.
  - A report that reaches the server late lets the message fall due while the handler still runs.
    An acknowledgement that is late, which goes out only after the handler returns, lets it fall
    due after that return.
  - An event that fell due is delivered again, and that delivery races the acknowledgement or nak
    the handler's return sends. Either side can win. Each measurement was made under one
    condition: with no progress report at all, the second delivery reached the consumer in 12 runs
    of 20; where a handler's step ran on after the cancelled context and held the message past the
    window, the second delivery won all 15 runs on an idle machine and lost to the nak only under
    load. Neither is the rate where the progress report reaches the server in time, nor where a
    cut handler stops on its cancelled context while its reports and its nak all reach the server
    inside the window: the event then never falls due, and the nak alone decides when it comes
    back. Where the nak is worked first, it takes the event out of the redelivery queue and resets
    its timer, so the event comes one nak delay later instead.

  What says a second delivery happened is a second line under the same `stream_seq`, `an intake
  fact was delivered again and dropped as already applied` with `delivered` one higher (the entry
  below). This line's own `delivered` is that delivery's count: the handling that outlived the
  window writes the line before its own acknowledgement.
- **`an intake fact was delivered again and dropped as already applied`** (an info line with
  `consumer`, `source`, `event_id`, `subject`, `stream_seq`, `delivery_seq` and `delivered`, or
  `replay` in place of `delivery_seq`). Intake was handed a fact it had already applied, so it ran
  no handler and wrote no record: it acknowledged the message or, on a replay, closed the give-up
  as `already applied`. `delivered`, `subject` and `replay` say where the second reading of the
  fact came from, and there are six. A line with `replay=<record id>` is a replay of a message the
  intake gave up ([A message the intake gave up](#a-message-the-intake-gave-up)), and its
  `delivered` is the count the record kept. A `delivered` above 1 on a line with no `replay` is a
  JetStream redelivery of the same message. A `delivered` of 1 is a second reading of one fact, in
  one of four ways: the listener publishes a review or comment that mentions the trigger on each of its mention
  topics beside its own, one fact under one dedupe key; a durable consumer created again at the
  last message it applied is delivered that message once more (the `intake: a missing durable
  consumer is created at the last message it applied` entry below); the listener publishes a
  GitHub delivery again, which the fact's dedupe key drops, where the stream's own duplicate
  window did not refuse it first, so either the redelivery was asked for more than 72 hours
  after the delivery it repeats or the envelope carried no message id; and where
  `repository_renames` has the daemon hear one repository under two names, the copy published
  under the other name reaches the same durable, with the same fact and a subject of its own.
  A `delivered` of 0 is no reading of a drop at all: the daemon's read of the message's
  metadata failed, so the line carries five fields, with an empty `consumer` and no sequences.
  The line asks nothing of an operator on its own. Two numbers are read from these lines. Their
  total is this consumer's share of what `ApplyFact`'s order costs: every copy dropped here
  took the fact lock before the deduplication found it applied, whichever reading it is, and
  `ApplyFact`'s other callers drop duplicates the same way and write no line, so the total is
  the intake consumer's part of what decides whether `processed_events` should be read before
  the lock. The lines whose `delivered` is above 1 and that carry no `replay` are the rate at which
  JetStream delivers again a fact this consumer had already applied. The daemon writes a line only
  for a copy it finds already applied, so that rate counts no redelivery of an event that carries
  no fact, and none of an event not yet applied. A recreated consumer's delivery of its last
  applied message reads 1 and stands outside the rate, although JetStream did hand the fact over
  twice.
- **`webhook App missing on <repo>: <reason>`** in `legion state` (its entry in
  `repositories.withoutWebhookApp` in `--json`). Dispatch's GitHub App, the Envoy App whose
  webhook carries GitHub's events, is not known to be installed on a repository a live record
  names. With `Dispatch's GitHub App is not installed on <repo>: …`, GitHub sends Legion none of
  that repository's events and nothing redelivers them. The repository is worked. The daemon's
  read of an issue's pull request, at the daemon's start and after every handoff
  ([GitHub events wait](#github-events-wait)), still brings in an opened pull request, a new head,
  the head's mergeability and merge state, and a deciding review. Nothing brings in a merge or a CI
  settlement, so an issue that waits on one of those does not move. An operator installs
  Dispatch's GitHub App on the repository ([The GitHub Apps](/legion/legion/running-legion/#the-github-apps));
  the daemon asks Dispatch again on its own, 30 s doubling to 10 min, and the line goes at the
  first answer that the App is installed.
  `the webhook App check failed: GITHUB_APP_UNCONFIGURED: …` is a Dispatch that holds no App key
  (`DISPATCH_APP_CLIENT_ID`, `DISPATCH_APP_PEM_B64`); `GITHUB_UNREADABLE` is Dispatch's read of
  GitHub failing; `this Dispatch does not answer the webhook App check` is a Dispatch older than
  the check: upgrade it. None of these leaves the repository out or stops the daemon.
- **`intake: a missing durable consumer is created at the last message it applied`** (an info line
  with `consumer` and `start`). One of the daemon's durable consumers was gone when the daemon
  opened it, at boot or when the project's repositories changed (deleted by hand, or its stream
  recreated), and the daemon created it again starting at the stream time of the last message it
  applied, so the messages published while it was missing are delivered; the one at `start`,
  applied already, is dropped as a duplicate. Nothing to do. A consumer the daemon has no applied
  message recorded for starts at the next message instead, with no line.
- **`intake: a missing durable consumer's last applied message is older than the stream's first
  message; …`** (a warning with `consumer`, `start` and `stream_first`). The stream keeps 72 hours
  of messages, and the last message the consumer applied is older than the oldest it still holds.
  Only an applied event, or one the daemon gave up, moves that position, not one the daemon
  acknowledged without acting on, so on a quiet project the consumer may have handled every event
  between `start` and `stream_first` before it went missing. Any it had not reached may have been
  missed: the daemon applied none of them, and nothing replays them, so an issue one of them would
  have moved waits for its next event, or for the daemon's own read of its pull request at that
  issue's next handoff.
- **`agent-secrets: the token login failed; retrying`** (an error line with the cause, the class
  it was sorted into and the retry schedule that class takes).
  With `runtime.kubernetes.agent_secrets` set, the daemon logs in to the
  [Secrets Broker](/legion/broker/) with its own ServiceAccount token, read from `token_file`, at
  every start and again before each credential expires; pods wait to be enrolled until a login
  succeeds. The answer says why: `ACCOUNT_NOT_LISTED` (the broker's `BROKER_SERVICE_LOGINS` does not
  name the daemon's ServiceAccount for `legion-daemon`: add it and redeploy the broker),
  `TOKEN_EXPIRED` or `TOKEN_INVALID` (the token file is stale, or not a token for the broker's
  issuer and audience: check the daemon's projected-token volume), `TOKEN_TOO_LONG_LIVED` (the
  token lives longer than an hour from its issue: set the projected token's `expirationSeconds`,
  or `kubectl create token`'s `--duration`, to at most an hour), `TOKEN_LOGIN_OFF` (the broker
  trusts no Kubernetes token issuer), `read the ServiceAccount token` (the file is missing), a
  `404` from a broker too old to have the token route, or a network fault. `.agentSecretsLogin`
  reads `"state": "failed"` until a login succeeds. Nothing needs restarting, and no person is ever
  asked. The line names the class the failure was sorted into (`class`), the retry schedule that
  class takes (`schedule`), the wait before the next login (`retry_in`) and the cause (`error`).
  When a login got no HTTP answer, or a 408, a 429 or a 5xx answer from the broker or its front
  door (the broker is down, out of reach, cannot reach its database, cannot read the key set of
  the cluster's token issuer, or will not take a login yet), the daemon retries 2 s later,
  doubling to at most 10 s, so it logs in within about 10 s of the broker serving again. After a
  429 it waits at least as long as the answer's `Retry-After` asks, at most 5 minutes, and after a
  503 at least as long as its `Retry-After` asks, at most a minute: the broker answers
  `503 ISSUER_UNAVAILABLE` with `Retry-After` while it cannot read that key set, and the daemon
  sends nothing to the route that answered so (its login, a pod's enrollment, a session's
  registration or a release) before the wait has passed. After any other failure it retries 30 s
  later, doubling to at most 5 minutes: a refusal the broker decided (any other 4xx), a token file
  it could not read, and a fault on the daemon's own side — a TLS handshake that failed, or a host
  name that does not resolve — which no wait of seconds fixes.

  ```sh
  legion state --config legion.yaml --json | jq .agentSecretsLogin
  ```
- **`runtime.kubernetes.agent_secrets.token_file is required`.** The daemon logs in with its own
  ServiceAccount token, so the block names where it is mounted.
- **`runtime.kubernetes.agent_secrets.operator was removed (LEGION-664)`.** No person approves the
  daemon's login, so the block names no approver. Delete the key.
- **`supervise: agent-secrets: the broker found the pod token expired; keeping the key for a fresh
  token`** (`403 POD_TOKEN_EXPIRED: the projected token has expired (oidc: token expired at
  <time>)`). The token the daemon presented for the pod expired before the broker checked it. The
  daemon reads a fresh token from the shim when the one it holds is about to expire, so from a
  current daemon this means the broker's clock runs more than a minute ahead of the daemon's. The
  daemon keeps the pod's key, asks the shim for the pod's current token at its next observation,
  and enrolls the key with it; check the two hosts' clocks.
- **`supervise: agent-secrets: enrollment refused; waiting for the shim's next hello`** with
  `403 POD_IDENTITY_MISMATCH: the projected token does not identify this pod`. The token is not
  this pod's: it names another pod UID, it is not signed by the cluster the broker trusts
  (`BROKER_K8S_OIDC_ISSUER`), or it is for another audience. An expired token is answered
  `POD_TOKEN_EXPIRED` instead, and a token the broker cannot check, because it cannot read that
  cluster's key set, `503 ISSUER_UNAVAILABLE`: the daemon logs `enrollment failed; retrying on the
  next observation`, keeps the pod's key and enrolls it again no sooner than the answer's
  `Retry-After` allows.

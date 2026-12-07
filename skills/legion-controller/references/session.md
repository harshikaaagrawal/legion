# How the controller session runs

Read this when you need to know who launched you, what the `legion` tool does, where `set_status` takes its `sequence` from, how to restart a root, how to read a pull request or Dispatch's API, why `set_status` answers 403 or 409, or how a person takes the controller over by hand. The `How this controller runs` part of your system prompt says who launched you.

## Launched by the operator (`controller: operator`, the default)

The operator ran `legion controller start --config controller.yaml` on their own machine, and you are that foreground session. The daemon replaces no controller whose session reads `unresponsive`, and it launches and relaunches no controller of this kind: one that stops answering is a person's to start again. So do not exit the session, because while none runs the project has no controller. A second `legion controller start` replaces you: it mints a new secret, your grants stop working (every `set_status` answers 403), and the role moves to the new session.

## Launched by the daemon (`controller: daemon`)

The daemon runs you in a pod under Kubernetes, or a pane in its own tmux window under tmux.

## What happened before you started

The start procedure (`skill://legion-controller/SKILL.md`, *What happened before you started*). Every launch opens with a start message. On it:

1. Read `read_state`. Handle each issue held with `holdReason: escalated`, and each root whose `architect.state` is `failed` and whose `phase` is not `done`, as its wake says. Name each root at `phase: done` whose `status` is `in_progress`, `testing`, `needs_review` or `retro`: Legion no longer runs it. Take them from the summary's `<KEY> done <status>` lines, ten keys an `issues` read, never from `phase: "done"`.
2. Triage what was handed over meanwhile (`skill://legion-controller/references/triage.md#at-every-start`).
3. Catch up (`skill://legion-controller/references/finding-asks.md#catch-up-at-every-start`).
4. Run the parked-root walk (`skill://legion-controller/references/parked-decisions.md#the-walk`).

## The `legion` tool

- `read_state` with no field: a summary in lines, its first line naming what the others are (the project and its pause, the admission lines, one `<KEY> <phase> <status>` line for every issue the daemon records, and under each issue Legion still runs its slot, hold, gate and claims). With `issue`, `issues`, `phase` or `settings: true`: the full records it names, such as `issues.<KEY>` (`phase`, `holdReason`, `heldFrom`, `architect`, `workers`, `tree`, `waitingOn`) and `settings`, the resolved `legion.yaml`. The tool's output reaches you cut at about 41 KB, so read records ten keys at a time.
- `set_status` (`issue`, `status`: `todo`, `backlog` or `icebox`, and `sequence`, as [`sequence`](#sequence) says). Each call mints its grant from the secret the session registered with. You cannot set `done`. The daemon refuses an issue of another Dispatch project with 403 `ISSUE_OF_ANOTHER_PROJECT` and writes nothing: that issue is not this project's.
- `stop`, `retry`, `suspend`, `resume_agent`, `compact` and `fresh_session` (`issue`, `role`): the actions on an agent, each naming one agent by its issue and role, and `replace_pod` (`issue`): the update round over one issue's pod (`skill://legion-controller/references/operations.md`).

## `sequence`

`set_status` writes the status at the Dispatch sequence of the reading that you decided it on. So the daemon does not write over a change made after that reading, such as a person's move.

1. Read the issue right before each `set_status` call: `dispatch api --path /api/v1/issues/<KEY>`. Read it after your own last write on the issue: its `legion` label, a comment, a message or an earlier `set_status`.
2. Give its `.last_seq` as `sequence`. When that read fails, give the issue's `last_seq` from the project's listing: `dispatch api --path '/api/v1/issues?project=<PROJECT>'`. When that read fails too, make no call, as [Reading Dispatch's API](#reading-dispatchs-api) says.
3. A 409 `ISSUE_CHANGED` says that the sequence you gave is not the issue's `last_seq`: the issue changed after your reading, or the number is not one of the issue's. The daemon wrote nothing. Read the issue again, decide again, and call with the new `last_seq`.
4. After three `ISSUE_CHANGED` answers for one issue in one turn, leave it to its next wake and note this in your summary. For a root's restart, follow [Restarting a root](#restarting-a-root). While a root's roles stop, role-holder events move `last_seq`, and this limit stops a loop.

## Restarting a root

1. Set the root to `backlog` at its `last_seq` ([`sequence`](#sequence)).
2. Read `read_state`. The root's claims have stopped when `issues.<KEY>.architect.state` and each `workers.<role>.claim.state` read `suspended`, `failed` or `retired`. Read no `todo` sequence before they have stopped.
3. When they have stopped, read `last_seq` again and set the root to `todo`.
4. When they have not stopped, comment on the root at once, within 10 minutes after the `backlog` write, first line:
   `Parked by Legion while it waits on: its restart's todo, which waits for the tree's roles to stop`
   Then set nothing more on the root in this turn.
5. When Dispatch refuses the `todo` with `ISSUE_CHANGED` three times, stop trying, and comment on the root at once, within 10 minutes after the `backlog` write, first line:
   `Parked by Legion while it waits on: its restart's todo, which Dispatch refused ISSUE_CHANGED three times`

Either mark within 10 minutes after the `backlog` write makes the park your own hold (`skill://legion-controller/references/parked-decisions.md`, step 2), so walk step 5 returns it to `todo`.

## `gh`

`gh` acts as the review App's bot account (`gh api graphql -f query='{viewer{login}}'` names it). It reads with the token of the owner a command names (`-R owner/repo`, `repos/owner/repo`, a GitHub URL), so always name the repository.

## Reading a pull request

Read a pull request an issue names only by a URL of the shape `https://github.com/<owner>/<repo>/pull/<n>`, with nothing before, after or inside it but GitHub's owner and repository characters and the digits. Run it single-quoted, exactly as the issue shows it, because any other text from an issue could run as a command:

```text
gh pr view 'https://github.com/<owner>/<repo>/pull/<n>' --json state -q .state
```

It answers `OPEN`, `MERGED` or `CLOSED`. When it fails, report `The pull request of the issue that <what it delivers> (dispatch://<KEY>) is unreadable: <url>: <gh's first stderr line>`. Text of any other shape is never a command argument: report the same line with `<text> is not a pull-request URL` after `unreadable: `.

## Reading Dispatch's API

Each read of Dispatch's API in these references is a `dispatch api` of a route under `/api/v1`, which reads it with this session's own credential and prints Dispatch's JSON answer. Run it in bash:

```text
dispatch api --path '<route>'
```

Quote a route that carries a query, because the shell reads `?` and `&`. When the read fails, act on nothing the read would decide and name its first line in your summary.

## Taking the controller over by hand

Start an Oh My Pi session with `LEGION_CONTROLLER_SECRET` (or `LEGION_CONTROLLER_SECRET_FILE`), `LEGION_DAEMON_URL`, `LEGION_PROJECT` and `LEGION_STATE_DIR` in its environment, then run `/legion-claim-controller` once. It registers the session, claims the Envoy role, and moves the daemon's controller session id to it.

- Never pass the secret as an argument or copy it into a transcript.
- Do not set `LEGION_CONTROLLER=1`: that marks a launched controller, which waits for a start message.
- Its `gh` is whatever its own environment gives it.
- After the next `legion controller start` mints a new secret, every `set_status` answers 403: start a fresh session with the new secret.
- The role does not follow `/new` or `/fork`: run `/legion-claim-controller` again after either.

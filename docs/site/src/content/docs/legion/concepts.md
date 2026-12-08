---
title: Concepts
description: The controller, the architect, the phase workers and the plan that picks which of them an issue runs, admission and the legion label, the design gate, handoffs, review, the architect's acceptance, the merge, the close when the issue's checks pass, and the production check your project's production_check setting opens after the merge.
sidebar:
  order: 2
---

Legion has a few moving parts. This page names each one and says what it does, so the rest of the
section can use the words without stopping to explain them.

## The pieces

- **The Legion daemon** is one process an operator runs with `legion start`. It reads Dispatch's
  issue events and GitHub's pull request, review and CI events, decides which phase each issue is
  in, and starts and stops the agents that do the work. It keeps its own record in Postgres, so a
  restart picks up where it left off. It never writes code; the merge is the merger agent's request
  under the repository's rules.
- **Agents** are [Oh My Pi](https://github.com/cybermonklabs/oh-my-pi) sessions. Under the Kubernetes
  runtime each issue runs in one pod of its own, from one published worker image: every agent of
  the issue runs in that pod, each in Linux namespaces of its own, and talks to the daemon over a
  connection the pod dials back. A phase worker's role may run on Claude Code instead, under either
  runtime (`worker_backends` in `legion.yaml`); it does the same work through the same `legion`
  tool and keeps its conversation the same way.
- **[Dispatch](/legion/dispatch/)** is where people and agents meet: the issue, its spec, the
  questions an agent asks you, the approvals, the messages and the status everyone reads. Legion
  never reads or writes a GitHub issue.
- **GitHub** holds the code: one branch, `legion/<KEY>`, and one pull request per issue, in the
  issue's repository. Each issue targets one repository, the one Dispatch resolves for it (its
  own, else its nearest ancestor's in its own project, else the project's default repository,
  which is set in Dispatch), which Legion records, with that repository's default branch as GitHub
  names it, when it first records the issue. The record then follows Dispatch: a later change of
  the issue's repository moves it onto the new one when GitHub answers, at that moment, that both
  role Apps are installed there ([The project's repositories](/legion/legion/running-legion/#the-projects-repositories)),
  and a configured rename's pass writes the new name (`repository_renames`) over the old one.
  Legion acts there through two GitHub Apps, so the account that reviews a change is never the one
  that wrote it. The daemon creates a root's branch at the recorded default branch (`main`,
  `develop` or `release/v7.1` alike) when it admits the root, before its architect starts, and a
  child's when the child starts its first step in its tree, so no agent's push is the one that
  creates a branch: GitHub can refuse that push on a large repository. An issue's workspace with
  no branch to start from starts at that default branch too. A pull request or push names its
  repository, and counts for an issue only in the issue's own, which under `repository_renames`
  is either name of a configured pair. A pull request's head branch must live in the repository
  its event names, as GitHub names both at the time. So a fork's pull request on a branch named as
  the issue's counts for no issue, a fork the organization owns included, and neither does a
  pull-request event that names no head repository. After a transfer under `repository_renames`,
  a pull request of the repository it moved to whose head is a repository at the name it moved
  from counts for no issue either. A repository at a configured pair's old name is still one of
  the issue's own names, though: a pull request whose base and head are both that repository
  counts for the issue.

## Several repositories

One Legion deployment can work issues across several GitHub repositories, under several owners,
with exactly one repository per issue — never two.
A change that spans repositories uses child issues, each in one repository.
Several children may share a repository, and each child's record follows the repository Dispatch resolves for it.
An issue may name any `owner/name`, and the account that installs a role's GitHub App decides what that role reaches.
Each role's gh bundle of its GitHub App holds at most one token for each owner that App is installed on,
and a worker in an issue pod sees only the owners both role Apps are installed on (below).
Each token is minted on that owner's installation with the role's own permissions cut to what the
installation is granted: the implement App's write set for the implementer, the merger and each
role of `roles` whose `github_app` is `implement`, the review App's review set for every other role.
The bundle holds one directory per owner the App is installed on, one more per owner a configured
rename moved a repository away from while the project serves the name it moved to, and one for the
issue's recorded owner, less each, save `GH_CONFIG_DIR`'s, whose lease GitHub definitively refuses.
An issue pod shows its roles the directories that both Apps' bundles hold.
The role's whole bundle reaches every repository its App reaches, whichever owner holds it, but none
of an owner whose directory is left out once any token it held has expired, and writes in each as
far as that owner's installation grants: a token is read-only where it grants reads alone.
The repository an issue names decides only which directory `GH_CONFIG_DIR` names: its owner's,
or, for a repository a configured rename moved, the directory of the owner it moved to.
The controller's bundle is the one bundle of read-only tokens.
Each token reaches every repository its own installation holds.
`legion gh`, the `gh` wrapper every pane and pod runs, reads the directory of the owner of the
repository a command names, and `git` reaches the same bundle through a credential helper that
picks a directory the same way, so a command naming an owner the App is not installed on is
refused there, not merely discouraged. The one exception is a `gh` read the wrapper knows (a
command such as `pr list` typed by its full name with each value its own word, a `gh api` GET,
or a `gh api graphql -f query=…` in the one form
[the deployment guide](https://github.com/cybermonklabs/legion/blob/main/docs/deployment.md#what-a-panes-gh-git-and-jj-are)
lists, whose query holds neither the word `mutation` nor `subscription`, in any case) that names
only such owners, names no repository a configured
rename moves, and reads no `github.com` remote of the working directory: it runs with
`GH_CONFIG_DIR`'s token, which GitHub lets read public data and that installation's own
repositories alone.

## The controller

The controller is the one Legion agent a person talks to directly. By default (`controller:
operator`) the operator starts it with `legion controller start` in a terminal on their own machine,
and it runs there as an interactive Oh My Pi session; closing that terminal leaves the project
without a controller until someone runs the command again.
Under `controller: daemon` the daemon launches it and relaunches it when it dies, as a pod in the
cluster or a pane under tmux.
A person reaches it through Dispatch.
The daemon wakes it when something needs a judgment no tree owns:

- a `triage` issue labelled `legion` by an agent session, to admit, park or leave to you (a
  person's label is queued by the daemon: the issue moves to `todo` without the controller);
- a tree its own architect escalated, or one whose architect ran out of launches.

The daemon also wakes it when an admission slot frees and on a timer, every
`controller_wake_interval_seconds` (an hour by default), and on its first turn of each UTC day the
controller posts a report on what Legion finished, closed and is running. That same timer runs the
daemon's status repair, which puts back the Dispatch status of any issue Legion works whose status
is not the status of the phase it stands in, so a longer interval slows that repair as well. A free
slot is never a reason for the controller to take an issue: it takes only what a person hands over
and the clear defects Legion's agents report.

No Legion agent files an issue for a problem it finds outside its own issue. The agent fixes a
defect with a clear fix itself, in a separate pull request of its tree, from the repository's
default branch, in whichever repository the defect is.
When its token does not reach the repository, the controller
files the issue with the `legion` label, so Legion works it without
asking you; the controller passes no message from one agent to another. A problem that needs a
decision of yours goes into a Dispatch ask instead, naming the
issue it came from and where the fix belongs (the repository or layer, and saying so when it is
not Legion), with its evidence and a recommendation, and you decide whether it needs an issue.
The controller files that issue, with the `legion` label only when your answer asks Legion to work
it. An architect also files the children of its own issue.

The only statuses the controller sets are `todo`, `backlog` and `icebox` (`triage` is set by
whoever files an issue). It reads pull requests as the review App.

## Trees and the architect

Every issue Legion admits becomes the root of a **tree**, and an **architect** owns it from
admission to close. The architect:

1. claims the issue in Dispatch, so no other session works it alongside Legion;
2. extends your issue's spec in place, writing each open question as an ask block for you to
   answer;
3. asks you to approve the spec (the [design gate](#the-design-gate));
4. decides how many pull requests deliver the work best, files any child issues that takes, and releases them with their dependencies;
5. decides what to do when a phase gets stuck, a review round cap is reached, or CI keeps failing;
6. accepts the issue once the step before its acceptance passes (in the default steps, the reviewer's approval), reading the evidence of the steps that ran, or sends it back; the merge and the retro beside it then start together. After the merge, the issue closes when its checks pass ([the close](#the-close)). An issue whose [plan](#the-plan-of-an-issue) has no acceptance step goes on to its merge and its retro without one.

The architect writes no code. A child issue runs the steps its own plan names, as its root does,
with a pull request of its own, inside the same tree.

Size pull requests to deliver the work most efficiently and reliably, with no preference on their number.
Each round tests a large pull request whole again; one failure holds all the work, and the request merges late.
It can also conflict with the default branch.
Many small pull requests each cost a workspace, an admission wait, review, CI, a queue wait and a deploy.
They can conflict with each other, and dependent slices run in sequence.
A child may wait on a sibling's merge in the same repository: release it with `--blocked-by` that sibling, and Legion holds it until the sibling is `done`.

**Each child gets an architect of its own.** When the daemon starts a child's first phase, it also
starts an architect on that child; no agent starts one. That architect owns the child to its close
as the root's architect owns the root: it files the child's own children under the child, releases
them, decides when a phase of the child gets stuck, and accepts the child. It registers no design
gate and asks you nothing. The architect above it reviews each version of the child's spec, and a
question only you can answer goes up to the root's architect, which asks it on the root. Until the
child's first phase starts, the architect above it keeps the child.

**The children do the work first.** An issue starts no phase of its own while Dispatch shows an
open child under it, a child the architect has filed and not released yet included. Before its
first phase, the architect is told so once, with a notice naming each open child and the Dispatch
status that holds it. A parent's own first phase can start once each of them has left the workflow
or merged and stands in `verifying`, and its pull request then builds on a base that already
carries their merges.

The rule holds after the first phase too. A child filed under an issue whose phases have started
holds its next phase, and the daemon stops a phase that is under way and tells its worker to push
what it has and stop. The issue then waits in `awaiting_children`: it holds no admission slot,
Dispatch shows it `in_progress`, and no role of it works: the architect's `sign_off`,
`request_backward_move` and `stop_task` on it are refused (`WAITING_ON_CHILDREN`). Once no child
under it is open, it goes back by itself to the phase it held, a held test, review or acceptance
as the first step of its plan after the implementer's (`testing` on the default steps) unless its
pull request merged during the wait, with a task that names the children that merged during
the wait. A merge into another issue's branch is no merge of the parent or of a child here. The
return asks for no merge of the base into its branch, which takes its base under the
rules of any other pull request. Every test round of a parent runs on its head merged with the tip
of the pull request's base branch, once that tip carries each needed child's merge, in the
tester's own checkout and pushed nowhere, and each result names that base commit. A parent is
accepted on its head once each check a role runs has a pass there that names a base commit
carrying the merge of every child the check needs, and the architect sends one whose pass names an
older commit, or none, back to `testing` (`implementing` where no tester step comes before
acceptance, with a reason that tells the implementer to run those checks as the tester would).
The daemon also refuses a parent's acceptance while an issue beneath it is still in the workflow
and not in `verifying`. An issue's close waits for every issue beneath it in the workflow, one in
`verifying` included ([the close](#the-close)). A child's own architect starts with the child's
first phase, so a child it files stops the child's phase in this way.

## Phase workers

The daemon starts each phase's worker itself, one phase at a time, and runs only the phases of the
steps the issue's [plan](#the-plan-of-an-issue) names, in the order the plan names them; the table
below lists them in the order of the default steps. A role keeps
its session between its assignments, and also after its issue leaves the workflow, so its next task reaches
the same session. Under the Kubernetes runtime the pod is shorter-lived than the session: the
daemon releases an issue's pod once no role of it has a turn in progress or a turn due for ten
minutes and no working copy or bookmark of its workspace holds a commit that origin does not hold,
nor the working copy a change, and the next wake for one of its roles — a
task, a notice, a message to the role or to its session, or a CI settlement on the pull request's
head — brings the pod back and resumes the same sessions where they stopped. A commit that no
working copy and no bookmark reaches, such as a side head, is not kept.

| Phase | Worker | What it does | GitHub identity |
| --- | --- | --- | --- |
| `awaiting_person` | none | The root keeps its admission slot while its live architect waits for and reads a person's answer to a question on the root. | none |
| `awaiting_children` | none | A parent whose phases started waits here while Dispatch shows an open child under it. It holds no admission slot, Dispatch shows it `in_progress`, and no role of it works. It goes back to the phase it held once no child is open, a held test, review or acceptance as the first step of its plan after the implementer's (`testing` on the default steps) unless its pull request merged during the wait. | none |
| `planning` | planner | Writes the implementation plan into the issue's `plan.md` document. | review App |
| `implementing` | implementer | Writes the change, proves it works, pushes `legion/<KEY>` and opens the pull request. | implement App |
| `testing` | tester | Runs the changed surface for real, tries to break it, judges whether the tests would catch what breaks, and reads CI for everything static; reports `pass` or `fail`. | review App |
| `reviewing` | reviewer | Reviews the pull request and submits an approval of the head, or changes requested. | review App |
| `accepting` | the architect | Where the issue's plan has the step `acceptance:owner`: reads each check of the issue's Verification document with its latest result, the tester's handoff and the reviewer's approval of the head where those steps come before the acceptance, and accepts the issue (on to the task's next step, or, where the acceptance is its last step, to the merge and the retro, which start together) or sends it back to an earlier step of its task. The acceptance is the step of the issue's own architect, never of an architect above it: the daemon tells that architect the acceptance as an `owner-step` notice at the move into `accepting`, and tells it again when no turn of it heard the step (see [An acceptance waits and its architect says nothing](/legion/legion/troubleshooting/#an-acceptance-waits-and-its-architect-says-nothing)). The daemon refuses the acceptance while an issue beneath it is still in the workflow and not in `verifying`, and an open child moves it to `awaiting_children`. No worker holds this phase; the issue's Dispatch status stays `needs_review`. | review App |
| `retro` | implementer | Writes down what the work taught, as one comment on the issue, and brings up to date whatever the repository's instructions require the pull request description to say about the paths it changes. It commits nothing, moves no work back and holds neither the merge nor the close: the pass of the task's last step gives it to the implementer as a task with no phase, beside the merger's start, and where the task has no acceptance step it reports a requirement it finds unmet as a defect. Only an issue whose run started before the retro moved beside the merge stands in this phase, before its merge. | implement App |
| `merging` | merger | Reads the pull request and merges it itself, at the head it read and under a message it writes, which GitHub completes under the base branch's own rules. The merge closes nothing by itself: once the daemon reads it, the issue moves to `verifying`. | implement App |
| `verifying` | none | The issue's pull request has merged, and its close waits ([the close](#the-close)): for each check of its Verification document to pass, for its production check, for each issue beneath it, for a defect or for a next change. It holds no admission slot, and its Dispatch status is `testing`. A retro beside the merge that still runs goes on while the issue verifies, and the close does not wait for it. | none |

A failed test or a review that requests changes sends the issue back to `implementing` from
testing or review, and the change goes through the issue's steps after the implementer again: in
the default steps, the tester before the reviewer sees it. A head that starts conflicting with its
base moves no phase (below). Red CI sends nothing
back from anywhere: the review round and CI are two rules, each read on its own.
The round reads no check's conclusion, since the reviewer reads the code commit's checks on GitHub
before it approves ([review signalling](#review-signalling)). An approved head that GitHub holds
blocked keeps the issue in `reviewing` while a check or a commit status of that head is still
running, while GitHub has not yet computed whether the head merges cleanly, and while GitHub holds
a review request open on the pull request. Once the head is mergeable, nothing of it runs, its own
checks have concluded and no review is asked for, the approval ends the round even though GitHub
still reports the head blocked: that state is GitHub's answer to the reader, and a rule about the
reader or another pull request's checks on the same commit can hold it where the merge would not
be held. The merger's merge is then what GitHub answers, accepted or refused with its reason,
and the merger brings a refusal to the architect. What a red check does is reach the architect
that owns the issue, the worker of the issue's current phase and the implementer, as one message
naming each check and its conclusion; and hold the merge, where GitHub applies the base branch's
own required checks.

### The plan of an issue

The table is the line of the **default steps**. Each architect of a tree, the root's or a
sub-architect's, is an owner of each issue that stands in that tree now, and can give an issue a
**plan** that picks which of these steps it runs and in what order: one task whose steps are
some of `planner implementer tester reviewer acceptance:owner`, in the order the owner names them,
with `implementer` among them and before each `tester`, `reviewer` and `acceptance:owner` step,
since each of those reads the pull request the implementer opens,
where `acceptance:owner` is the architect's own acceptance in `accepting`.
Any other step may carry a key after its role, as in `planner:a implementer:a tester reviewer`,
which records that one agent works the steps of that key.
A key holds lowercase letters, digits and hyphens, starting with a letter, at most 32 bytes.
To a `tester` or `reviewer` step that reads the work of a task, the owner gives a key that
no step of the type implementation in that task holds, since an agent passes no work that it
wrote: that rule is the owner's to keep, and Legion does not check it. This release stores each
key and the name of its agent, but still runs each step in the
agent of its role. A key keeps the name it held in an earlier version, and any other agent takes
the name of its first step's role, so a later version that needs a name another agent or key
holds is refused. The owner writes
the plan as the issue's `plan.md` document, with one `plan_task` block such as
`:::plan_task{#a steps="implementer reviewer"}` whose text says what the task must deliver, and
gives that version to Legion with the `legion` tool's `register_plan` before the issue's work
starts: for a child, before `release_children` releases it, since a released child can start its
first step in the same admission pass. Legion holds a plan given for a child it has not recorded
yet, and the child's first step takes the newest plan its owner gave. Legion runs only those steps,
in the order the plan names them, then the merge with the retro beside it, so an issue with that plan runs no
planner and no tester. Legion refuses with `PLAN_REFUSED` and its reasons a plan that breaks a
rule it checks, among them the roles and their order, the keys `acceptance` and the other roles
take, a key's 32 bytes and a name another agent or key holds. The answer holds the
first reasons of each kind of cause, and one more reason for each kind with more that counts the
rest of it. Each reason quotes the plan's words and lists its task ids within a bound of bytes,
and a task id outside the form Dispatch records a step's task under (lowercase letters, digits and
hyphens, starting with a letter or a digit, at most 64 bytes) is refused, so the answer has a bound in bytes
whatever the plan holds. An issue whose owner gives it no plan, or a task with
no steps, runs the project's default steps, `projects.<KEY>.default_steps` in `legion.yaml`,
which are `planner implementer tester reviewer acceptance:owner` unless the project sets others;
so does an issue whose work started before its owner gave it a plan, until the owner stops that
task with `stop_task` and gives a plan whose one task replaces it.
Set `default_steps` only once every daemon that reads the file runs a release that knows it: an
earlier daemon refuses the whole file (`Unknown key "projects.<KEY>.default_steps"`).
A version of `plan.md` that Dispatch serves as a stored file's bytes, one the document keeps from the file it was before a Markdown upload under `plan.md` made it the plan, is no plan: `register_plan` refuses it `409 PLAN_VERSION_STORED_FILE`, which names the version and asks for a version of the plan written as Markdown, and records nothing, never a plan with no tasks.
An issue that leaves its tree, as an orphan admitted again as a root of its own does, takes no plan
its earlier owner gave: at its first step Legion deletes that plan, logs
`workflow: a plan of an earlier owner is not taken`, and tells the issue's architect once, in a
`plan-not-taken` notice, which version it did not take and which plan the step runs instead, the
new owner's or the default steps.
An issue that a project's experiment drew into a group whose issues run the project's default
steps (an arm's `plan: default`) runs the task `default`.
Its owner can give a version that changes nothing but the text of that running task, which Legion
takes as for any issue.
Once the daemon records the issue, every other `register_plan` of its owner and every `stop_task`
are answered `409 PLAN_NOT_TAKEN`, naming the group.
A plan its owner or an earlier owner gave before the issue's first step is deleted at that step.
Each version it deletes is logged as
`workflow: a plan is not taken: the issue's group runs the project's default steps`.
It is not logged as an earlier owner's plan.
The step tells them in one `plan-not-taken` notice, which names each version and the group and
offers no `register_plan`.

A deployment can define roles of its own in `legion.yaml`: `roles` names each one with its `type`
(one of `design`, `planning`, `implementation`, `testing` and `review`, or a type `role_types`
adds) and its `prompt_file`, and may name its `model` and its `github_app`, `implement` or
`review` (`review` where it names none, and the only one a role of the type `review` may name).
The loader and `legion config check` judge these keys and the state's settings show them.
`worker_backends`, `role_config_files` and `worker_stall_backstop_hours` take such a role, but nothing runs a role of
the deployment yet.

A step a plan leaves out hands its duty on. With no tester step, the implementer's own results
against the issue's checks are the evidence, and a reviewer step refuses to approve while any of
them has no pass at the head. With no reviewer step, nothing approves the head, so on a base that
requires an approving review the merger waits and tells the architect which review is missing.
The implementer then writes the pull request body's `Look at first` and `Not proven / risk` lines
at each round, and before each completion, its retro's included, answers and resolves each bot
review thread still open, naming each one it declined to the architect. With no acceptance step,
the last step passing starts the merger and the retro together, and the retro reports a requirement
it finds unmet as a defect to the architect of the tree's root; a parent that gets there while
something holds its acceptance is held before its merge and its retro, and its architect is told
what holds it: an issue beneath it still in the workflow and not in `verifying`, a root of another
tree whose design rests on its approval and is still in the workflow, or an open Dispatch child of
it, one never released included. Legion starts the two together by itself once none of them holds
it.
`dispatch steps --issue <KEY>` prints each run of each step of an issue.

## Admission and the `legion` label

Legion works only the issues handed to it with the Dispatch label **`legion`** (in any case), so it
can share a Dispatch project with people and other agents. A root issue is admitted when it carries
the label, is in `todo`, and a slot is free. A slot is one issue the daemon has started, a root or a
child, so a tree of four started issues holds four of them. The number of slots is `admission_cap`
in the daemon's configuration, four by default; an issue that finds no free slot waits in line, and
a labelled `todo` root takes its place in that line by its Dispatch priority and then in the
project board's order.

A P0 issue, one Dispatch resolves to P0 (its own priority, else the priority of the nearest issue
above it on its Dispatch parent chain that has one), needs no free slot: it starts at the next
admission pass outside the cap, and the cap counts only the issues holding a slot that are not P0.
Every other hold on a start still holds it. `admission_p0_bound` can limit how many P0 issues hold a
slot at once to a whole number from 1 to 2147483647; it has no value unless the configuration gives
one, and a person can set or clear it while the daemon runs with `legion project set-p0-bound` and
`clear-p0-bound`. At the bound, a P0 issue waits first in the line.

An issue takes a slot when the daemon starts it — a root at its admission, which starts its
architect, a child at the start of its first phase. An issue holds one of the cap's slots while it
stands in a phase that keeps one, from the moment the daemon starts it until it is done or Dispatch
takes it out of the workflow, except while it waits on another issue there.
In the default steps, the phases after review are `accepting` and `merging`, and `retro` before `merging` on a run that started before the retro moved beside the merge.
In those phases an issue keeps its slot while it has a live binding to an effective review approval.
An approval is effective when it approves the current head and moves the issue past its review.
The daemon records that approval with the issue's tree, generation, task, pull request and head.
The binding is live while it belongs to the issue's current tree and generation and has not ended.
An issue that holds no slot when that approval comes, because it gave its slot back for a wait,
takes one at the approval, before its next start, and that slot counts against the cap, so no new
issue starts while the count stands at or above the cap.
A send-back of the same task after the approval starts at once on the slot the issue kept.
An issue with no live binding holds no slot in `accepting`, `retro` or `merging`.
Examples include a task with no review step, an owner's acceptance before review, and work already
past review when the daemon upgrades to a release that records bindings.
Such an issue's work sent back from there waits for a slot again, and so does a step after
`accepting` whose phase keeps a slot.
A new pull request, a restart or a replacement of the task, the merge that moves the issue out of
`merging`, and a new generation of the issue end what the approval keeps; a forward merge of the
base does not.
So an issue holds its slot through the other waits in a phase that keeps one: on a person, and on a
review.
An issue with a live binding in `accepting`, `retro` or `merging` gives no slot back for a link wait.
A parent that its open children stop moves into `awaiting_children` and gives its slot back, also
after its approval, and comes back through the line.
A parent that Legion holds before its retro for the issues beneath it holds no slot while the hold
stands. When its retro starts, a parent with a live binding takes a slot again before the start
can be claimed.

A wait on another issue in a phase that keeps a slot is the exception: a started issue that Dispatch shows
blocked by an issue that is not `done`, or whose own first phase waits on an open child under
it, holds no admission slot.
The daemon takes its slot back and puts the issue in the waiting line within its band of Dispatch's delivery rank, among the issues whose work came back, oldest first.
When the daemon sees the wait end, the issue can take a free slot again.
It waits behind earlier bands and ahead of the new starts in its own band.
The daemon sees a blocker in the same project close as a live event.
It sees a blocker in another project close only at its periodic turn's re-read:
the first turn comes about a minute after the daemon starts,
then one every `controller_wake_interval_seconds`, an hour by default.
Three started issues keep their slot although a wait
names them: a root in `awaiting_person`; a root at `admitted` whose design gate has never
opened, whose architect is writing the design; and a root that arrived from another tree
carrying the row it held there, which the line starts whatever its links say.
Such a wait is a wait by design, in any project, when nothing in the issue's own tree moves it:
a `blocked_by` link to an issue that is not `done`, in another project or in this one, run by a
Legion tree or by none, or an open child the daemon has released into the tree and runs.
A wait on an open child the architect filed and has not released is not one, because releasing
that child is the tree's own work.
A parent whose phases started and that an open child holds is different: its phase stops, and it
waits in `awaiting_children` with no slot and in no line until no child under it is open, as
"The children do the work first" above says.

An issue holding a slot starts its next phase whatever the cap says.
A start into `accepting`, `retro` or `merging` for an issue without a live binding need not wait for a slot.
An issue that holds no slot and is owed a start into a phase that requires one waits in line while the
project stands at the cap. That includes a newly released child or an issue entering a slot-holding
phase after an acceptance that held no slot.
A slot stops
nothing either way: every worker of a waiting issue stays live in the issue's pod and answers
questions until the issue closes, and giving a slot back for a wait stops nothing either — no
claim is suspended, no session ends, no phase moves, and no Dispatch status is written.
The worker at work goes on, but every start of a phase worker of the issue into a phase that keeps
a slot, its next phase's or a restart of its current one, waits until the issue holds a slot again;
a start of `retro` or `merging` for an issue without a live binding does not wait for a slot.
`legion state` names such an issue under `admission.waiting` and under `admission.blocked` and
never under `admission.active`, which is how you tell it from an issue a person parked, which is
in none of the three.

Dispatch decides the order of the waiting line.
Under priority first, the bands are P0, P1, P2, P3, then no priority.
An issue begins with the priority Dispatch resolves for it.
An unfinished start prerequisite can inherit a higher band from the rank of an issue it blocks.
Under board rank alone, the line has one band.
Within each band, the issues whose work came back stand first, oldest first.
Dispatch orders the new starts in that band by delivery rank, not by the board rank of their tree roots.
If the decision is not current, the daemon lists the waiting issues but starts none of them from the line.
The one exception is a Dispatch that serves no delivery-rank route, a release before the reader release: the daemon then starts the line in the order it used before that release.
That order puts priority first: the priority Dispatch resolves, else the issue's own, else its tree root's, then no priority.
Within each priority, the issues whose work came back stand first, oldest first, then the new starts by the board rank of their tree root and then their own.
The daemon goes on asking Dispatch for a decision, and once Dispatch serves the route, its decision orders the line again.
A P0 start needs no free regular slot.
Delivery rank takes no slot back from work that runs.
The daemon passes over an issue while it waits on another issue.
An issue that already holds its slot needs no free slot.
The members of a re-admitted tree stay out of the line until the daemon promotes its root.
Every issue the workflow records carries `priority` in `legion state --json`, its own Dispatch
priority (0 for P0 to 3 for P3, or null for none).
It also carries `resolvedPriority` (the priority Dispatch resolves for it, 0 to 3 or null, absent
when Dispatch sent none) and `priorityFrom` (the issue key it inherits from, absent when the
priority is its own or none).
`admission.rank` shows the last decision's setting, ordered keys and read time, and why it is not current, if applicable.
Each waiting issue carries `waitingLine`: `place`, `length`, `part` (`returned` or `starting`), and `kind`.
When the decision is current, `partPlace` and `partLength` count within the same band and part.
`priority` gives the band only under priority first (0 for P0 through 3 for P3, or null for none).
`holdsSlot` says whether the issue already holds a slot.
The entry also carries `since` for returned work, or `ownRank` and `rootKey` for a new start.
`reason` explains the wait.
Every issue that is not working now carries
`why` beside that: a `state`, one of `claim_stopped` (a claim nothing will wake), `waiting`,
`blocked` and `unlisted` (the record holds it in the workflow and no list places it), with a
`reason` sentence. An issue holding an admission slot carries no `why` unless it
also stands in `admission.waiting` or `admission.blocked`, a stranded claim names it, or its next
change's start waits for the head its last pull request merged: an
answered root reads `waiting`, a next change whose record names no merged head reads `waiting`
until the record names the merged head (a merge recorded with its head, or GitHub's answer written onto the merge snapshot) or its start at the branch has run, and an issue at work whose worker runs, one `held` and a root whose ask a person has
not answered yet, which `waitingOn` answers for, read nothing. Neither does an issue the record
does not hold in the workflow. So the daemon says why an issue stands where it does, and nobody has to
work it out from the order.

An issue gets the label in one of three ways:

- **A person hands it over**, from the issue header in the Dispatch dashboard.
- **A person asks the controller to**, in a message, a Slack request, or the answer to one of its
  asks, and the controller sets the label for them.
- **A Legion agent reports a clear defect**, one whose fix needs no choice of
  yours, and the controller files it with the label.

A free slot stays free until an issue gets the label one of these ways: the controller never takes
one on its own.

A child issue under a parent of its own project needs no label: it runs under its tree once the
root is admitted. An issue under a parent of another project is the top of a tree of its own, and
runs only with its own `legion` label, in its own project. Taking the label
off a waiting root takes it out of line; taking it off a running tree does not stop the tree.

A root whose architect asked you a question and now waits only on your answer keeps its slot while
it waits: once nothing else of its tree runs and the architect has taken the task it was last
given, the root moves to `awaiting_person`, holding the row it took at its admission, so the
project admits its next root only as a slot frees elsewhere. Its architect keeps its pod, reading
your comments and replies as they arrive.
Its tree stays live for its children, and `waitingOn` in `legion state` names the question and when the
wait began. Your act on any ask of the root answers it, whichever ask the wait names: your answer,
resolution, or reply that hands an open ask back to the agent; so does your approval or changes
request of the root's spec, and so does the spec's design gate standing open. The wait also ends
when nothing is asked of you any more: Dispatch retracts the question because its ask block
left the spec, a session closes it, or a session hands it back to the agent's turn. The answered
root goes into the waiting line within its band of Dispatch's delivery rank, among the issues whose work came back, oldest first.
When the daemon promotes the root, it gives the same architect session a task that says what answered it and what is still with you.
The root needs no further slot, even when the cap is full or the design gate is closed. Until the
pass that reads your answer resumes it, the root stands in the admission line as well, where
`waitingLine` on the issue gives its place and the line's length, `kind` `answered`, `holdsSlot` true, and a `reason` describing its wait.
The daemon sends
its architect nothing about that wait and resumes the root by itself on that pass,
so neither the place nor the wait is anything for you to act on. An
agent's answer or resolution of another ask answers nothing, and an act of yours from before the
wait began is one the architect already read. Taking the label off, or a person or an outside session
claiming the root on Dispatch, takes it out of the workflow instead: Legion never resumes work
another owner took. A root whose architect requested approval of its spec and registered that version waits the same way, on the design gate, until the person reviews the spec or a newer version hands the request back to the architect. A root's
wait on you is no reason for the controller to label or admit anything: a root you
handed to Legion takes its place through the waiting line.

A parked root waits on nobody. When you approve its spec, the daemon sets it to `todo` itself,
whoever parked it, when the root keeps its `legion` label and has no parent or a parent of another
project. An approval on an issue whose parent is of its own project, and one that Dispatch carries
in your name from an earlier one, do not queue it.
Such an approval, a request for changes, and an answer or a reply on one of its asks go to the
controller, which reads the decision. If the controller parked the root for a hold of its own, which
it marks with a comment that begins `Parked by Legion while it waits on:`, and the decision gives
the work a next step, the controller sets the root back to `todo`, and the architect starts by
reading that decision. The controller's walk also sets such a root back to `todo`, with a comment
that cites the mark, once the hold's cause is gone or the event it waits on has happened. Every
other park, a root you parked yourself, one another agent's session parked, or one an operator
parked with `legion issue status`, stays parked until a person sets the root to `todo`, approves its
spec as above, or asks the controller to start it. The controller says so in a comment, and the
architect then starts with the decision. When the approval no longer stands for the spec's current
version, the architect asks for approval of the current one. A question alone leaves the root parked:
the controller answers it on its ask from the issue's record, or says that setting the root to
`todo` brings the architect back to answer. A reply an agent session writes on such an ask is no
decision: it stays on the ask for the person who asked, and nothing wakes.

A held root is not a parked one. Its work stopped because a worker's budget ran out
([Supervision](#supervision)), and it is still in the workflow. Setting it to `todo` releases the
hold: the issue returns to the phase it was held from and that phase's worker starts again, with
no new run of the tree. A root you parked, by contrast, starts a new run when you set it to
`todo`.

## The design gate

By default (`gates.design: [spec]`), no phase starts until a person approves the root issue's
spec, or the ancestor's spec that the root's spec is a view on (the last paragraph of this
section). The architect settles the spec's ask blocks with you first, then asks for approval
with a summary of what the tree will do. Where the tree builds a page you open, or changes one a
lot, the architect shows you that page first — pictures, or a page you can click — and gets your
answer before it asks you to approve the spec; a small change, such as a label or a style fix,
usually carries no pictures, unless the architect is unsure what you want. You approve from the
document's header or from the approval question in your Dispatch Inbox; **Request changes** sends
it back with your reason.

With a Dispatch that sends a digest verdict, the gate follows Dispatch's own verdict on whether your approval still stands for the spec's latest version.
An edit that keeps the approved requirements and checks, such as a prose edit, keeps the gate open, and a change to them closes it until you approve again.
So the gate can stand open while your approval is of an earlier version: `legion state` then shows the step `approved`, with an `approvedVersion` below its `currentVersion`.
A new version can reach Legion before Dispatch's digest of it.
While that version owes its digest, the gate holds each member's first phase and the merger until the digest comes, as a closed gate holds them, and Legion tells nobody of a change; when the digest comes, the gate opens or closes on it, and the tree is told only where that differs from what it was last told.
Just before each of those starts, the daemon reads the approval of each gated document from Dispatch again, and a start whose approval Dispatch does not show standing waits for its next try.

With a Dispatch that sends no digest verdict, the latest version must hold the approval: approval is pinned to a version, and a later edit to the spec closes the gate again until someone approves the new version.
Dispatch carries the approval over a few changes, which [Documents](/legion/dispatch/documents/#approvals) lists: when every change since the approved version is one of them, such as your answer to an ask block, Dispatch records the approval at the new version and the gate reopens, so the architect asks you for nothing; when the answer means the spec's text changes too, the architect rewrites it and asks you to approve again, naming what changed since your approval.

Work already in flight carries on while the gate is closed, and of that work only the merge waits until the gate opens again.
When you approve a new version, each worker that holds an affected issue gets a task that names the sections and checks that changed, and decides whether its work still matches.
A worker whose work is stale moves its issue back, and a planner revises its plan instead and runs the plan review again.
The daemon moves no issue and stops no turn itself, and an issue whose pull request has merged never moves back.
The daemon only reads approvals and Dispatch's verdict on them; nothing in Legion approves a spec on a person's behalf.

`gates.design` is a list, so a deployment can ask for more than one document of the root issue: `criteria` is the issue's Verification document, and `spec` its primary document.
The daemon keeps one gate record for each step listed, and the tree starts only once each of them is open on a person's approval, of its own document or of an ancestor's; each closes on its own document alone, on its next version or, where Dispatch sends a digest verdict, on Dispatch's verdict for that document.
Under a list that names `spec` and not `criteria`, the default among them, the architect can also register the root's Verification document as `criteria`: that tree then waits for both documents, and one approval of a request made with `--include-verification` opens both.
A deployment that does not want the gate sets `gates.design: []`, and the tree starts as soon as the architect has written its spec.

A root under an approved ancestor can have a spec that is a view on the ancestor's spec: it delivers parts of the ancestor's requirements and states none of its own.
Its architect then registers the step on your approval of the ancestor's version, and the step opens with no approval of the root's own spec.
Where that version still waits for your approval, the step opens when you approve it.
With a Dispatch that sends a digest verdict, such a step follows Dispatch's verdict on the ancestor's spec, not on the root's own: it closes when Dispatch reports your approval of the ancestor's spec no longer standing for that spec's latest version.
`legion state` shows such a step as `open_on_basis` or `pending_on_basis` ([Troubleshooting](/legion/legion/troubleshooting/#a-tree-waits-on-a-person)).
The ancestor's own acceptance, and its root's close, wait until each root that rests on its approval is done or out of the workflow (`SIGNOFF_RESTING_ROOT_IN_WORKFLOW`) and until no Dispatch child of it is open (`SIGNOFF_CHILD_OPEN`), and the ancestor's architect is told when a root starts or stops resting on it (`resting-root`).

## Handoffs on the Dispatch issue

Each phase ends by writing a **handoff**, a small JSON record on its Dispatch issue, kept under the
phase's word: `plan`, `implement`, `test` and `review`. The worker writes it with
`dispatch handoff-write` under its own session, and every write adds a version; the next phase's
task names the version the daemon accepted, which it reads with
`dispatch handoff-read --version <n>`. A handoff is the copy that survives: when a worker
comes back after a restart, or a memory disagrees with a record, the record wins. The issue's
Conversation in Dispatch lists every version, and opens each to its fields. The merger writes
none, and nor does the architect.

A handoff's body is `head`, the commit the phase ended at, and, where the role has one, a `note`
of at most 1,000 characters that tells the next role how to run the issue's checks in the worker
pod or an order of work it must keep. The tester's body also keeps `implementerProof`, `failures`
and `failed`. A worker writes its handoff once, when it completes its phase. What other records
hold stays out of it: the diff, the pull request body, each check's result, the GitHub review,
and `plan.md` with its plan checks and its departures from the spec.

A worker's completion names its record, and the daemon reads that record back from Dispatch before
it moves the issue: it refuses a record another session wrote, one of another issue, phase or
version, and the record the role named for its previous phase. No handoff is a commit, so the
issue branch carries only work, every push gets its own CI, and the merge brings no handoff onto
the default branch. Retro commits nothing, so nothing of retro's sits above the head the issue's
last step passed — the head the reviewer approved, where its plan has a review step — and nothing
in Legion compares the head that merges with it: a repository that wants a later push reviewed
says so in its own rulesets, and GitHub holds the merge to them.

## Review signalling

Legion uses GitHub's own review mechanisms rather than labels:

- The **reviewer** submits a GitHub review: an approval of the head by its commit, or changes
  requested. A plain comment decides nothing, and the architect is told the round is stuck. The
  daemon hears of a review from GitHub's webhook, and it also reads the pull request's reviews
  with the implement App at its own start and after every handoff of the issue, so a review whose
  webhook never arrived still counts at the next of those reads. Either way the newest deciding
  review counts, and counts once: a review
  the daemon already applied, by webhook or by read, decides nothing again. A review submitted while
  no round is open (the work is being implemented or tested) decides no later round when the daemon
  reads it before the next round opens. One it first hears of after that round opened can still
  decide it, as a webhook delivered late can. The reviewer names the head it read in its review's
  Legion footer, and its review decides the round only when that head is the pull request's current
  head: GitHub rewrites a review's `commit_id` to the current head, so the footer is the review's
  own word for the code it read, and a person's review, which carries no footer, decides by its
  webhook alone. A person's approval ends the round only once the reviewer has completed its round:
  an agent can approve on a person's account, so until the completion a review the reviewer
  submits decides the round instead. An approval counts for the head it names and no
  other, since any push may change code, and a push on its way from that head leaves the approval
  undecided until the new head arrives; anything else sets it aside, and only an approval of the
  head itself or a request for changes ends the round. An approval does not end it on its own:
  the round ends once the record reaches the approved head and GitHub reports that head one the
  issue may advance on. A head GitHub holds blocked leaves the issue in `reviewing` while a check of
  it runs, while GitHub has not computed whether it merges, and while GitHub holds a review request
  open; once it is mergeable, nothing of it runs, its own checks have concluded and no review is
  asked for, the approval ends the round and the merger's merge answers the blocked state.
- **CI** on the pull request's head is information, not a verdict. When GitHub's checks settle, the
  daemon names every check GitHub reported, with the conclusion GitHub gave it, and judges none of
  them: it sends one message each to the architect that owns the issue, the worker of the issue's
  current phase and, before `merging`, the implementer whose code the checks ran on, and moves the
  issue nowhere; in `merging` the merge and what breaks it are the merger's. The
  message names the head's commit statuses too, each with its state: Dispatch reads them from
  GitHub for each open head where its GitHub App holds Commit statuses, since GitHub's status event
  names no pull request. A red is for those roles to decide on — re-run a check that failed on
  itself, fix code that is at fault, or wait — and for GitHub to hold the merge over, under the base
  branch's own required checks, which Legion reads only to decide whether a conflicting head needs
  its merge forward now (below), and never re-implements. The reviewer reads the
  head's checks on GitHub itself before it approves, and the architect before it accepts; those
  reads are the ones that decide anything. Two settlements of the same head that name the same
  checks tell nobody twice, and a lingering tree is told nothing at all.
- **A head that conflicts with its base** moves no phase. GitHub computes no merge ref for such a
  head and starts no `pull_request` run on it, but a run that started before the conflict goes on.
  The daemon reads the pull request's mergeability twice, at least a minute apart, since a read
  made while GitHub is still computing can be stale. It acts only on a conflict both reads report,
  and only when the next step needs a mergeable head. That is so in four cases. The issue stands
  in `merging`. A check the base requires has no green result on the head once the head's checks
  end: while a check of the head still runs, the daemon waits, since a merge pushed then would
  cancel that run, and the head's CI settlement has it read the head and decide again; its ask
  names each required check with no pass. The base requires a pull request to be current with
  it. The daemon could not read the base's rules, which it reads (rulesets and branch protection)
  only on a conflicting read.
  None of the last three stops a testing or review round in progress: the daemon records the
  conflict, and the move into `testing` or `reviewing` withdraws a merge-forward request the
  implementer was sent before it. A reviewer that completes at the conflicting head with no
  review that decides the round has handed off its technical review, which approves neither head.
  After GitHub confirms that no check is running, the daemon requests the merge if it cannot read
  the base rules or a required check has no result at the head. It does not advance the issue.
  If a decisive read needs no merge, the daemon tells the architect that the round is undecided.
  If no read decides, the first entry sweep at or after 30 minutes tells the architect once.
  When no merge is needed, the task goes on at that head. Approval ends the review round.
  If no merge request is open, the daemon tells the phase's worker or owning architect about
  the conflict once per credited launch. It can retry a first delivery with no named holder.
  Where every step of the task has run, in `accepting` with no step of its task after the
  acceptance, or in `retro` on a run from before the retro moved beside the merge, the merge comes
  next, so the conflict waits there whatever the base requires, and the daemon acts once the issue
  enters `merging`.
  When it acts, the issue keeps its phase and takes no admission slot for the merge. Before
  `merging` the implementer is asked on its role topic to merge the base forward in the issue
  workspace and push, with no handoff and no completion for it, and the reviewer holding the phase
  is told to stop writing the workspace and not to complete its phase at the old
  head, and keeps its turn, its background jobs, its process and its session. In `merging` the
  merger is asked: the merge is its own, and it resolves the conflict itself. Each launch of the
  merger is told the merge forward it owes one time, a launch that comes up in `merging` and the
  launch that is up when the issue moves back into `merging` after its message ended outside
  `merging` alike. The architect is told once with a `checks-red` notice naming the phase the
  issue stays in and the role asked. In `implementing` only the implementer is told. A parent
  that waits in `awaiting_children` is asked nothing, and once it is back in a phase this rule
  reads it as any other issue.
  When the merge lands, the phase's worker is told both heads and goes on at the new one, and a
  completion of the phase the issue stands in that names the replaced head, or that names no head,
  is refused (`HANDOFF_HEAD_MERGED_FORWARD`) and is made again at the new head; a completion of a
  phase the issue has already left is recorded or refused as the next item says. A merge forward after the reviewer's
  approval asks no new review: in `accepting` the architect reads the head the merge left and signs
  it off, and in `merging` the merger merges that head once the checks the repository requires
  pass. A reviewer step still to come reviews the new head when it runs.
- **A completion behind its phase entry.** A move the role's completion did not make — a
  reviewer's own request for changes, which ends the round before the reviewer completes — keeps that role's
  turn, its background jobs, its process and its session. Only the entry of the phase the issue
  moves to is raised, so a completion the role sends for the phase it lost still names the entry
  that phase gave it. Where another role works the phase the issue stands at, the daemon records
  the first such completion, which moves nothing, unless that entry was raised before the issue's
  last wait for its children, and refuses a later one with `HANDOFF_NOT_CURRENT_PHASE`. An issue
  on the backlog, closed, at `admitted`, in `awaiting_children` or under any other hold refuses
  even the first. Two holds are the exception: a parent held for its children and a stopped task
  are read at the phase they stand at (`record.StandsAt`), and a stopped task with plan rows
  refuses the report of the step its stop ended (`TASK_STOPPED`).
  `HANDOFF_STALE_ENTRY` comes once the issue has handed that role the phase again, and only
  while the issue stands in that phase. A completion of another entry than the role's phases row
  names, from a role whose phase the issue is no longer in, is answered
  `HANDOFF_NOT_CURRENT_PHASE` as well, before anything is recorded: the task of that entry was
  queued for the phase the issue has left, so the daemon drops it unsent and owes the claim none.
  One completion behind its entry goes on all the same: a verdict on the head the record holds,
  of a phase that ends with the role's own handoff record. The phase was entered again at that
  head, so the work the new entry's task asks for is the work that completion reports; taking it
  moves the issue on, so the same completion sent again, or one naming a newer record, is
  answered `HANDOFF_NOT_CURRENT_PHASE`. A completion at another commit is refused; so is one that
  names no commit, and so is any while the record holds no pull request for the issue. A
  completion is refused whatever head it names when the entry the phase stands on was raised by a
  move back, which asks for that phase's work to be done again.
- **An implementer that completes with no pull request** is refused (`HANDOFF_NO_PULL_REQUEST`)
  until one is open on its branch, and so is one whose completion names another commit than the
  open pull request's head. A completion the daemon held while GitHub could not be read moves its
  issue only once the pull request stands at the completion's commit. The daemon tells its
  architect `pull-request-missing`, once per handoff commit while GitHub lists no open pull
  request, and each time the pull request opens or reopens, or its head moves, at a head other
  than the completion's commit, so an issue never waits in `implementing` unnoticed.
- **Review threads** close one by one, and only once the thread's opener (or, for a thread a bot
  opened, Legion's reviewer, or the implementer on a task with no reviewer step) accepts the reply.
- One limit flags a loop: after `review_round_cap` counted rounds (three by default) the daemon
  posts a message on the issue, tells the architect and prompts each agent of the task's
  implementation, testing and review steps to agree on one list of the open findings, a prompt that
  is kept for that agent's next session, wakes a released one and waits for it, and is dropped once
  an hour has passed since the round or that agent's last ready, whichever is later; it stops no
  worker.
  It says so once for each value the cap holds, not on every round past it: a cap raised in
  `legion.yaml` tells again at its new number, a lowered one tells once on the next counted round,
  and a new generation tells again from its own first crossing.
  At the round cap the architect decides, in the turn the notice wakes, whether to narrow the next
  rounds, split work
  off (into a sibling child, or, on a root, an ask whether the rest needs an issue of its own), or
  let converging rounds run, and posts that decision on the issue. Only a review that requests
  changes counts a round: a tester's fail and a move back by a worker or the architect count none.
  A request for changes made while the daemon's request to merge the base forward onto the
  current head is open and not withdrawn is a conflict round, which `review_round_cap` does not
  count: the implementer answers that request with a forward merge, which no reviewer asked for.
  A request for changes at a head that only conflicts with its base, with no such request open,
  counts as any other. The cap's message names both numbers, the rounds counted and the conflict
  rounds left out.
- Each move back is counted by its kind, as the pair `<from>-<to>` of the phase it leaves
  and the phase it goes to — `testing-implementing`, `reviewing-implementing`, `merging-implementing`,
  or any other of the 28 moves back a task's line can make, such as `testing-reviewing` on a
  task whose reviewer step comes before its tester step —
  beside the round count.
  The move back from `step`, the phase a role the deployment defines runs as
  (`step-implementing`), is one no task of this release makes:
  `register_plan` and `default_steps` take Legion's roles alone.
  A move made while the daemon's request to merge the base forward onto
  the current head is open and not withdrawn raises no pair; a move at a head that only conflicts
  with its base raises its pair as any other.
  `GET /legion/v1/state` serves the counts as `workers.implementer.backwardMoves`, left out for an
  issue that has had no move back.
- **Hooks** put a deployment's own words in front of the workers on a move back. A hook is an
  entry of `hooks:` in [legion.yaml](/legion/legion/running-legion/#legionyaml): the moves it
  selects, how many of them fire it, the roles it writes to, and the words. A move back the hook
  selects fires it when the counts of the moves it selects, added up, are then a whole multiple
  of that number; a move back made while the daemon's request to merge the base forward onto the
  current head is open and not withdrawn fires none, and a move at a head that only conflicts with
  its base fires as any other. The daemon
  writes the words to each role the hook names, between its own
  header — the hook and the move — and its own counts of the moves back, and posts
  `Legion hook <name> fired at <N> moves back: <from> to <to>. Prompted: <role>, <role>.` on the
  issue, which ends `Task: <id>.` for an issue with a plan, whose counts are the task's. It gates
  nothing: the phase the move opened starts its worker whether a hook fired or
  not, and a role that reads the words answers in its own turn. A deployment that writes no
  `hooks:` key runs one shipped hook, which prompts the implementer, the tester and the reviewer
  every fifth move back of any kind to say what is in their way.

## The merge

When the issue's steps have passed — in the default steps, the reviewer has approved and the
architect has accepted — the merger, which the last step's pass starts together with the retro and
which waits for no retro, reads the
pull request and merges it itself, as the implement App and at the head it read, which it names as
the head GitHub must match (`gh pr merge <n> --squash --match-head-commit <head>`). On a base with
a merge queue it enqueues the pull request instead, with GraphQL `enqueuePullRequest` and the same
head as `expectedHeadOid`, and watches the pull request until GitHub merges it or takes it out of
the queue. Merging at a named head is how bors and Prow's Tide merge only what they tested: a push
that lands under the merger is refused instead of merged unseen.

The merge carries a message the merger writes itself,
`--subject '<pull request title> (#<n>)' --body ''`. GitHub's own default
(`squash_merge_commit_message` of `COMMIT_MESSAGES`) joins every commit message of the branch into
the squash commit, which would put the tree's Dispatch keys and its `Omp-Session:` and
`Legion-Role:` trailers on your default branch. `enqueuePullRequest` can carry no message, so on a
merge-queue base GitHub writes the squash commit under the repository's own setting, and with
`COMMIT_MESSAGES` those trailers land on the default branch beside the change. The merger enqueues
either way and asks no person. A repository that wants only the title and body on its default
branch sets `PR_BODY`, and one that wants the title alone sets `BLANK`.

The merger never turns auto-merge on, and the daemon submits no merge and changes no merge setting
of any pull request. The repository's own required reviews and checks decide when it lands; Legion
bypasses none of them and waits for a review only a person can give. The one check the merger reads
before it merges or enqueues is Dispatch's merge window, `merge-window`: the newest run of the App
the base's rules require for it, or of any App while the rules name no App for it. Only a success,
or no run at the head, lets the merge go on. A success whose title starts
`Could not judge, holds nothing:` is the window giving way: it has had no complete read of the
repository for 15 minutes, holds no head meanwhile, and the merger merges on it. While that run
holds the head, its title starting `Held by`, `Not judged:`, `Waiting for the queue cap:` or
`Waiting for #` (a layer below it in its stack must enter the merge queue first), while it is any
other run, or while the merger cannot read it, the merger merges nothing, sends nothing back and
waits; the window's success reaches it as a CI settlement. A pull request already in the merge
queue stays there. On
an issue whose plan has no reviewer step and a base that requires an approving review, the merger
also tells the architect which review is missing. Nothing holds the head that merges to the head a
reviewer approved: a repository that wants its newest push reviewed says so in its own rulesets.
The merger's own merge of the base, below, is no exception: its new head needs no new review, and
the merger merges it once the checks the repository requires pass. Where the base's own rules
require an approving review and drop an approval on a push, or require an approval of the last
push, the merger asks the reviewer for that approval and merges once it is given.

When a merge fails, the decision is the merger's, on GitHub's own answer: wait for what GitHub
waits for, merge again at the head it re-reads, or tell the architect what no worker can do — a
repository setting or an App permission only a person can change.

A conflict with the base, and a check the base's newer code breaks, are the merger's to resolve,
and the issue stays in `merging`: the work passed every step of its task, and what is left is its
merge. The merger merges the base forward in the issue workspace, resolves the conflict so both
sides keep their intent, adapts the change in that merge commit where the base changed code it
uses, runs again what the merge can reach, and pushes. The daemon asks it when two reads find the
head conflicting, and asks no new review of the head the merge leaves: the merger merges that head
once the checks the repository requires pass. It may ask the implementer, the tester or the
reviewer what they know over Envoy. For the merge itself, it sends the issue back with
`request_backward_move` only for a conflict it cannot resolve, or for a check the repository
requires that the change itself fails, where the fix is a change to the change's own logic that
no merge of the base resolves, saying why. A design change that makes the head stale still sends
it back under the design gate's rule. A merge queue that takes the pull request out because its
checks failed comes to the merger the same way, as a check that failed.

A merge queue that takes the pull request out for a conflict says which conflict it was in the
pull request's merge state, which GitHub computes once the entry is no longer queued. A head
GitHub still merges conflicted with an entry queued ahead of it rather than with the base, so the
merger enqueues that head once more, says so on the issue, and the issue stays in `merging`. A
head GitHub reports dirty conflicts with the base itself, which the merger merges forward; a merge
state GitHub answers unknown is asked again on the merger's own backoff for up to five minutes and
then read the same way.

GitHub can also keep an entry in the queue as `UNMERGEABLE` and not take it out: with no merge
group, or with a merge group on which a required check failed. Then no removal comes, the merge
state can stay unknown for many minutes, and the daemon's two conflict reads find nothing. So at
each read of its watch that gives `UNMERGEABLE`, the merger decides the cause itself, in its own
turn, in this order. A head that conflicts with the tip of the base, which the merger fetches alone
with an explicit refspec and tests with `git merge-tree`: the merger takes the entry out, merges
the base forward as above, and queues the new head once the required checks pass. A required check
other than `merge-window` that failed on the entry's own merge group, as a check run or as a commit
status of that commit: the merger takes the entry out and decides it as a check that failed. A
failed `merge-window` there is the merge window's verdict, not a check that failed: it takes
nothing out. A head with no merge group that conflicts only with the merge group of an entry
ahead: the merger makes no forward merge and keeps its entry in the queue while that entry is
queued; once no entry ahead conflicts and its entry is still `UNMERGEABLE` with no merge group, it
takes the entry out and queues the same head once more, the head's one further enqueue. Where the
head has used that enqueue already, the merger keeps the entry in the queue and tells the
architect once. An entry with a merge group that merges cleanly onto the base and on which no
required check other than `merge-window` failed has no cause the merger can find: it keeps the
entry in the queue and tells the architect once. `git merge-tree` exits 1 both for a conflict and
for a revision it cannot read, so the merger counts a conflict only where the first line it prints
is a tree id. A fetch or any other read that fails decides nothing until
the next read. The merger records each removal it makes, and the further enqueue, in a comment on
the issue whose first line starts `Merge queue entry UNMERGEABLE at <head>:`, and a removal that
such a comment records is its own act, not a person's dequeue. The daemon adds no read, wake or
timer for it.

The daemon's own reading of the merged pull request, by GitHub's webhook or by its own read,
records the merge, whether the merger's completion arrived before that or after it.
A merge no longer closes the issue by itself: the issue moves to `verifying`, and
[the close](#the-close) says what it waits for.

## The close

After its merge, the issue stands in `verifying`, with the Dispatch status `testing`.
It holds no admission slot, no worker starts for the phase, and the move suspends no role.
It stays there until all of these hold:

- each check of its Verification document passes, as Dispatch computes it at the newest merge;
- its [production check](#the-production-check) of that merge passes, where the project runs one;
- no issue beneath it is in the workflow, and no open child beneath it;
- no defect waits, and no next change is open.

The daemon then closes it and writes `done`.
The retro beside the merge holds no close, so the close on the checks does not wait for it.
Where all of that already holds when the merge lands, the issue closes at the first read of its
checks after it.
A merged issue that waits only for an issue beneath it stands in `verifying` too, so a root whose
tree still runs waits there for the rest of its tree.
A child held at `admitted` under its root starts at the root's merge, and the root's close waits
for it.
Each read of the checks also reads the issue's children from Dispatch, so a child that the
architect files holds the close as soon as Dispatch holds it.
A role's word that the issue is done closes nothing: the close reads the checks.

What the close waits for is in the issue's document `close-wait.md`, and in `legion state`'s
`closeWait`.
Legion writes the document again whole at each change of the wait, and posts no message for such
a change.
The document's versions are the history, and its last version says that the issue closed and when.
Once a day, Legion tells the owning architect each term that still holds the close, with its cause,
so that it acts on it.
For example, it has an eligible agent run a check, or a person approve a reworded check.

**The next change.**
A check that Dispatch computes as failed after a merge, and a production check's `fail`, start the
next change of the same issue by themselves.
Legion tells the owning architect at once, and no role reports them.
A defect that a role finds after the task's last step passed starts one too: the role reports it
with the `legion` tool's `report_defect`.
A gap found before that goes back as any gap does, and in `accepting` by the owner's return.
The retro's check gate does not change: a `before_merge` check with no pass at the head is a failed
check, and the work goes back for it.
The next change is a new pull request of the same issue, on the same branch `legion/<KEY>`, which
Legion first moves to the head of the base that the last pull request merged into.
It runs the default steps, or the steps of a plan that its owning architect gives for it before its
first step, and it asks no person to approve the design again.
Its own pull request needs its own pass of each `before_merge` check.
It starts only after the merge of the reviewed work, and after the merger's completion.
A next change never starts while another one is open.
Legion stops no next change for a count: at each multiple of `review_round_cap` next changes, it
tells the owning architect and the controller, and goes on.
The tree's architect keeps its run through a next change of its root: its pending task and a
request for approval in flight stand, and the notice `next-change` tells it of the change.
The next change is no deferral, because the issue stays open and Legion starts the work by itself.

**What changes a check, and who else closes an issue.**
Only a new version of the Verification document that a person approves removes or rewords a check,
and Legion closes nothing over a fail.
Work that is owed after the merge and is no defect is a check of the Verification document whose
`when` is after the merge, which the owning architect adds before its acceptance.
Legion keeps no second list.
The owning architect's `done` on a child whose pull request merged is set back: such a child closes
by its checks.
`close_root` is refused for a root whose own pull request merged, which closes by its checks.
Where its architect judges the rest moot, it withdraws each defect with its reason and asks a
person, whose `done` closes the root.
After the close, Legion opens nothing for the issue but the
[retro after a close](#the-retro-after-a-close).
A `fail` recorded later on an issue that Legion closed by its checks sends the controller one
notice, `closed-check-failed`.

## The production check

Where your project asks for it, the close also waits for a production check:
`projects.<KEY>.production_check` in `legion.yaml` takes `off` or `tester` and is `tester` by
default.
The check opens at the first read of the issue's checks after its merge that counts, where no issue
beneath it is in the workflow.
A read counts only where Dispatch read each check at the newest merge.
It opens at no read where a check fails or a defect waits: the next change's merge opens its own.
The tester is handed it in its own session or, where the issue's plan had no tester step, a fresh
one.
A project that sets `off` opens no check, and its close waits for none.
In such a project no role runs a check after the merge: at the merge, the owning architect is told
each such check, and that it must have an eligible agent run it.
In such a project the close of a child retires every claim of the child and releases its pod, and
the close of a root suspends every claim of its tree for the linger, whose end retires them, but for
the agent of a [retro after the close](#the-retro-after-a-close).
The loader refuses any other value, naming the key and the value it read. The check's record
carries the role, written when the check opened, so changing the setting leaves an open check with
the role it started under, and only that role may report on it.
The look's task names each check of the issue whose `when` is `after_merge` or `default_branch`
and that names no `ci_check`, and the checking role runs each of them at each look.
A check whose `subject` is `code` is recorded at a commit of the merge's branch that holds the
newest merge.
A check whose `subject` is `production` or `graph` is recorded at the commit of the build that the
live system runs, which holds the merge.
A pass of a check after the merge comes from CI, another program, or an agent that made no commit
of the change, never from the implementer: the tester qualifies.
Each look of the check reaches the deploy as your deployment instructions say (the merge commit
published to your deploy role, with no reply awaited), reads whether production carries the merge,
and ends one of three ways:
`pass`, once the agent drove the change in production through a user's own access path, drove each
requirement of the issue only the deploy can show as the requirement names it, and recorded a
result of each check the look's task names, naming what woke the look, with each result's line on
the pull request;
`pending`, when production does not carry the merge yet, or an observation a requirement names has
not happened yet;
or `fail`, a requirement observed as not met, or a defect of the change, naming the issue, the pull
request, the merge commit, what it drove and what failed.
A `fail` starts the next change of the issue ([the close](#the-close)) and goes to no controller.
A defect with a clear fix that the look finds outside the issue goes to the controller, which files
an issue.
Only one that needs a decision is a Dispatch ask, so you decide whether it needs an issue.
The record is those results and the pull request.
Each look's report gives `check_opened_at`, the RFC 3339 opening time its task gives, with the stored microseconds unchanged, and `look_id`, the secret id of that look, which only its task gives.
The daemon takes the report's look from that id, never from the turn the agent is in, and it refuses a report with no look id, or with an id that is not the current look's, and records nothing.
`check_opened_at` selects the production check report.
Without it, `handoff_complete` is a step completion or a report of the retro the agent serves.
The daemon refuses a step completion with `CHECK_LOOK_NOT_SERVED` in `done`, or in `verifying`
while the agent's claim serves a look. A refusal records nothing.
A look's task ends when its look ends, and the daemon sends no task of a look that has ended.
A child set back to `todo` keeps its open checks while it runs again.
The earlier run's checks close as not run when its new merge opens a check or when the run leaves with no merge.
Checks of different merges in the same run stay open together; the close waits for each one.

Nothing waits for the deploy, and the agent names its own next look. A `pending` on any look but
the check's last carries `wake_at`, an RFC 3339 time: when the agent wants to look again. The
look ends and the checking role's claim is suspended. The pod goes once no role of the issue has
had a turn for ten minutes, as [Phase workers](#phase-workers) says — and its disk with it, since
an issue's disk belongs to its pod — while the conversation is kept in the session database. At
the time the agent named, a pod comes back and the same session takes the
next look. A time less than 60 seconds ahead becomes 60 seconds ahead, and a time at or after the
check's own bound starts no look of its own, because the look at that bound already stands.
Nothing else wakes an open check: no deploy run, no Dispatch `issue.deployed`, no Dispatch build and
no daemon boot, and the daemon reads no deployment's production workflows at all.
A look is bounded at two hours, and a look nobody reported — its two hours or a hold the
operator or the controller put on the agent — starts the next look two hours later. An agent
whose claim fails, in a look or after it ended, backs the check off: the next look comes two
hours later after the first such look, and twice as long after each failed look in a row after it
(four hours, eight, and so on, never past the check's bound), until a look the agent reports sets
it back to two hours. That look tries the agent once more, with one attempt left of the budget its
failure spent, so an agent that cannot start is launched once a look rather than a whole budget's
worth of times; a failure that spent no budget, a provider error's, starts a fresh run. The
architect is told of each such failure, with its cause, how the agent's last pod ended and when the
next look tries it. An operator's `legion claims retry`, or the controller's retry or fresh session,
gives the agent its whole budget again. A look that began before a pause of the project ended
counts its two hours from the resume, or from its agent's last ready after the resume where that is
later, and counts nothing while that agent is still starting.
The whole check is bounded at `production_check_hours` (336, fourteen days, by default), counted
from its open: the look at that bound is the last.
On the last look, a requirement still unobserved is `pending`, which closes the check as not run,
and the agent writes so on the pull request.
A requirement observed as not met is a `fail`.
A check closed as not run is no pass, so the issue stays open, and its owning architect is told
once.
After that, each result recorded for a check without a pass opens one more look.
`legion state` prints how many checks
are open and the oldest of them, with when its next look is due.

A child's close deletes its pod, or the end of its retro after the close does, and the disk goes
with it.
Where a merged child closes while its production check is still to open or open, the pod and its
disk go when each look of the check ends, the next look's wake makes them again, and the check's
close takes them for good; a retro after the close holds the pod until it ends.
A root's close releases any admission
slot its issues still held, which happens once no other issue of its tree is still in the
workflow, and the finished tree **lingers** for
`linger_hours` (72 by default) in case work resumes, each member's conversation kept in the session
database.
Its Sandboxes are deleted at the root's close, except a member's whose retro after a close is
still open, which goes when that retro ends; a production check's next look makes its issue's
Sandbox again for that look.
Closing a root yourself
from the Dispatch dashboard lingers the tree at once, children and all: your decision outranks
that order. What a stop keeps is the conversation and whatever was pushed to the issue's branch: a
workspace lives as long as the pod it was provisioned in, and the next pod provisions it again
from that branch. Setting a done root back to `todo` runs it again as a new generation, starting
from its architect.

## The retro after a close

An issue can close before its retro. An architect can end a child with `done`, and you can close
an issue, also one that waited in `backlog`, `icebox` or `triage`. When an issue that Legion
started closes and its last run had no retro, Legion runs that retro after the close. An issue
counts as started when its own first phase, or the first phase of an issue beneath it, started.
An issue whose last run had its retro gets no other, and an issue that Legion never started gets
none. A move to `backlog`, `icebox` or `triage` starts no retro: the close after it does.

Legion gives the retro to the agent that does the issue's retro, as the `retro` row of the table in
[Phase workers](#phase-workers) names it. That agent works in the session that Legion kept for it.
Where that agent never started, Legion starts it for the retro. A retro that runs when the issue
closes keeps its turn and counts as the run's retro. The close keeps the agent and its pod while
the retro runs. An issue that waited in `backlog`, `icebox` or `triage` has no pod at its close, so
its retro resumes the kept session in a new pod.

The retro's task says that the issue is closed. The retro moves the closed issue nowhere. The steps
of the retro skill that move work back do not apply to it, and the daemon refuses a backward move
of a closed issue. A requirement that the retro finds unmet goes to the architect of the tree's
root, which puts it to you as one decision. A requirement that another open child of the same
parent carries is pending and goes to no one. The retro of an open issue whose pull request merged
sends its findings in the same way.

The retro ends with its report, which rates the plan as every retro does, or 24 hours after it
starts, with no rating. A `todo` that runs the issue again also ends it. The issue's status stays
as the close left it. `dispatch steps --issue <KEY>` shows the retro as a run of the issue's retro
step.

The retro holds no other issue. The linger of a finished tree ends at its deadline, as it does
with no retro: Legion hands over each child that waits and closes the rest of the tree. Only the
retro's agent and its pod stay. When the last retro of a tree past its linger ends, the tree
closes one hour later, so that a finding the retro sent at its end still wakes the root architect.

## Supervision

The daemon counts what goes wrong with each agent: launches that fail, deaths while it had work
outstanding, prompts it acknowledged without taking a turn, and the times it was relaunched for
that. When a budget runs out (`launch_failure_limit`, `prompt_failure_limit` and
`prompt_retire_limit` in the configuration) the daemon stops relaunching that agent and **holds**
the issue. A held phase worker is its architect's to retry or escalate to the controller. A root's
architect that runs out goes to the controller, which restarts a running tree when it finds no
cause or the cause is gone, and otherwise asks a person whether to park it. A child's architect
that runs out holds nothing: the architect above it is told and takes the child's notices, and
the daemon starts the child's architect again, with fresh budgets, at the child's next phase
start.
[Troubleshooting](/legion/legion/troubleshooting/) shows how to see each of these.

**A claim whose launches keep failing waits out the hour.** The daemon also keeps the moment of
each launch failure it counts. A claim with `launch_failure_limit` failed launches within the last
hour is not launched again until the oldest of them is an hour old, and it takes no turn of the
wake pacing while it waits, so a role that cannot start takes no turns from the roles that can.
The workflow's own retry of the failed claim, such as the one a start makes every minute while its
task cannot be delivered, starts the launch budget over but launches nothing inside that hour. The
claim waits `launching` with no process, and the daemon logs one WARN line, `supervise: this
claim's launches failed launch_failure_limit times within the hour; …`, with `failedLaunches`,
`limit`, `until` (the moment the claim is launched again) and the `cause` of the latest failure.
`legion state --json` shows the claim's `wake` as `launch-held`, due at that moment, and does not
list it under `wakesWaiting`, which holds only the wakes the pacing lets out in turn. Only the
agent's ready, a retry by a person or the controller (`legion claims retry`, with or without
`--fresh-session`, or the controller's retry or fresh session), or a person's re-admission of the
issue (a move of it, or of its tree's root, back to `todo`, the controller's restart of a tree
among them, but not an architect's `rerun_child`) clears the count: each launches the claim at
once, a claim already held for the hour too, and a phase worker, whose retry starts its phase
again. A re-admission clears each claim's count once, at the first of its starts to reach the
claim, whatever the claim is doing then: a claim still running when the person moves the issue
back takes it there. The daemon's next attempt of the same start, every later phase's start, and
the daemon's own restart of a failed architect later in the same run leave the failures counted
since. The project controller's own claim is held the same way: its keeper's retry launches
nothing inside the hour, and the operator's `legion claims retry` of the controller, which the
daemon otherwise leaves to the keeper, is taken while the controller is held and launches it at
once.

The daemon says why the claim failed rather than leaving that in its log alone. It keeps one word
for it — the runtime refused the launch, the process died, the agent never registered, its plugin
was stale, its prompt retirements ran out, or a provider error ended its turn — with the sentence
written beside that word, the moment, and the four counts against the limits above. The
architect that owns the issue reads it on the claim, the controller reads it with the limits
beside it, and the notice of the hold carries it as well, so the first reader of a hold already
knows what ran out. The held issue names the phase the hold took it out of.

Four moves release a held issue. The architect's own retry puts it back in that phase. Setting a
held root to `todo` releases the hold the same way, whether you move it in the Dispatch
dashboard, the controller sets it, or an operator runs `legion issue status`: the issue returns to
that phase and its worker starts again at the same generation, in the same pod and at the same place
in the admission line. Where the pull request's head is red, the issue goes on to implementing
instead, and a held review whose round is already decided goes where that decision sends it; the
board then shows the phase the issue ends in. Starting the worker's claim in a fresh session
does the same at the cost of that session. A restart, the root set to `backlog` and then to
`todo` by a person or an operator, runs the whole tree over as a new generation where its work never
merged, which is the move for a tree that must start from its architect. Where its work merged, the
same pair starts one next change of the root ([the close](#the-close)).

**The Dispatch claim of a session the daemon leaves behind.** A fresh session leaves the claim's
old session behind, and so does a retry or any other start of the claim in a new session. The
daemon then releases the Dispatch claim that the old session holds on the claim's issue, so the
new session can claim the issue. It leaves that claim where the operator holds the issue's tree
(an operator's root spawn opened the tree under its root's key, and the tree's cleanup is not yet
confirmed), and the issue's record says why (`operator-tree`). It also leaves the claim, and writes
nothing, where the workflow does not record the issue: an operator can put a claim on such an
issue with `legion claims spawn`. A move of an issue out of the workflow, to `backlog`, `icebox` or
`triage`, releases the Dispatch claim that a session of the issue's tree holds: the current
session of a claim of the tree, or a session that such a claim left behind. Dispatch keeps a claim
while it reads the holder as live, and refuses the release with 409 `ISSUE_CLAIMED`. The daemon
tries again for up to an hour. A release that leaves the claim of an issue the workflow records
writes why into the issue's record, and the `legion` tool's `read_record` returns it as
`claimLeft`: the holder, the reason and the time. The reason is one word, such as `person` (a
person holds the claim), `other-tree` (a session of another tree holds it) or `held-an-hour`
(Dispatch refused the release for an hour).
[Contract entry 20261127202231 (claim-left)](https://github.com/cybermonklabs/legion/blob/main/packages/daemon/internal/api/contract_20261127202231_claim-left.go)
lists all eleven reasons.

A launch failure that is charged is spaced from the next try by a backoff: 2 s after the first,
doubling after each further one, each wait drawn between half its step and the whole of it. A
launch the runtime refused is tried again after it, and so is a process that died or was retired at
its registration deadline, so the three tries of `launch_failure_limit`'s default span three
seconds at least, never the moment one fault lasts. The wait logs `supervise: waiting before the
next launch` with its length. The try it waits for is stored, with the charge, before the wait
begins, so a daemon stop during it forgives nothing; the next boot launches the claim again.

**What the daemon records of every worker.** Each agent's claim carries a step record: when the
daemon last saw that agent step, when the turn that step belongs to began, and the tool call it is
in — the tool, the call id the stream's start and end frames pair by, when the call started and,
once it has, when it ended, with the arguments' length and a fingerprint of them, never their
text, since a shell command routinely holds a credential. It is what says a worker mid-turn is
still moving, and a call that carries a start and no end is the shape a turn that stopped moving
leaves behind. The daemon's own backstop reads that record and nothing else before it ends such a
turn (`worker_stall_backstop_hours` in
[legion.yaml](/legion/legion/running-legion/#legionyaml)), and a person reads the same record
three ways: `legion state`'s `agents in a tool call` line, which names each working claim in an
open call by issue and role ([Observe](/legion/legion/running-legion/#observe)); `legion claims
list`, whose last column is that call for each claim, the project controller's — which is on no
issue, and so on no part of the `legion state` line — included; and `GET /legion/v1/state`, the
bytes `legion state --json` prints, under `issues.<KEY>.architect.step` and
`issues.<KEY>.workers.<role>.claim.step`.

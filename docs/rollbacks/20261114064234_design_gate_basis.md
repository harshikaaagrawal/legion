20261114064234_design_gate_basis, of dispatch://INFRA-3320, adds the basis and kept-approval columns of `design_gates` and `issues.view_of`, and touches none of the six, so the block holds over it and leaves the columns standing, which the earlier release names in no statement ([Rolling back the release that holds a parent's start while a child of it is open](#rolling-back-the-release-that-holds-a-parents-start-while-a-child-of-it-is-open)).

# Rolling back the release that holds a parent's start while a child of it is open

This release adds a phase, `awaiting_children`, in which an issue whose phases have started waits while a Dispatch child of it is open, holding no slot, and keeps the start it held until no child of it is open (dispatch://INFRA-3320 R9 to R13).
Its migration `20261114232555_awaiting_children` adds the phase to `issues_phase_check` and adds six columns to `issues`: the held start, `children_wait_start`, `children_wait_task`, `children_wait_reason`, `children_wait_since` and `children_wait_children`, which the check `issues_children_wait_shape` ties to the phase, and `children_waited_at`, which outlives it.
It adds four columns to `phases` beside the phase entry.
`entry_from` is the phase the move that raised a role's entry left, null where no move raised it (`record.PhaseRow.EntryFrom`), which the admission pass and the release of a hold read to leave a parent standing on an entry a role's move back raised out of `retro` or `merging` where it stands, and to restart such a held phase on it.
`entry_given_task`, `entry_given_entry` and `entry_given_generation` are the last task a phase worker was given for an entry, as it was composed, that entry, and the issue's generation it was given in (`record.PhaseRow.Given`, one `record.GivenTask`, which `record.PhaseRow.GivenFor` reads), `''`, 0 and 0 until this release writes them, and on every architect's row: the raise of an entry writes the work it is raised with, and a retry of the entry writes the retry's own task, beside `entry_task`, which keeps the text the role was sent with the daemon's decorations of a send, the base-merge sentence of a testing task of a parent and the reviewer's two sentences of its review round.
The admission pass holds the given task for a parent whose start has not reached its worker, or whose worker it stops in the middle of its phase, where the given entry is the entry the row stands on and the given generation is the issue's, after the turn that took the task has ended too, and the return decorates the task it gives back once.
The design-gate basis of dispatch://INFRA-3320, in this same release, adds the basis and kept-approval columns of `design_gates` and the column `issues.view_of` (`20261114064234_design_gate_basis`), and the outbox kinds `pending_basis_seed` and `reparent_seed` (`20261122154643_outbox_kinds_with_the_basis_seeds`).
That migration writes the kind check above the design news's `20261119203047_design_news` and keeps `design_changes` and `phase_ended` in it; eight migrations write the list after it, the merge-holds release's `20261126110259_merge_holds_changed`, `20261126163320_state_events`, `20261126164240_run_retros`, `20261129041016_drop_merge_holds`, the controller publication's `20261201022639_project_controller_publish` and then the done-by-checks release's `20261201223437_done_by_checks` and then the merged-new-work release's `20261201223438_merged_new_work` and then the task copies' `20261202072600_task_copies`, in that order, and each list keeps all four kinds: `pending_basis_seed`, `reparent_seed`, `design_changes` and `phase_ended`.
This release queues rows of `phase_ended` again: the message that tells a parent's worker that the admission pass ended its phase.
The release also queues the notice kinds `awaiting-children`, `basis-ended`, `basis-changes-requested` and `resting-root`, and the supervise operation `retire_task`.

**Before the deploy, list the parents that the first admission pass after it stops.**
That pass (admit's `childrenWaits`) moves into `awaiting_children` every started parent of a running tree that has an open Dispatch child: an issue in `planning` through `accepting` whose pull request has not merged, with its tree's root in the workflow and not lingering.
An open child is one that `record.ChildOpen` reads as open, a child filed in the backlog or triage and never released among them.
The migration leaves `phases.entry_from` null on every row it finds, so that pass also stops a parent whose role stands on an entry that a move back out of `retro` or `merging` raised, which a later pass, reading the column this release writes, leaves where it stands.
Where such a parent's worker is in the middle of its phase, the pass retires the task its claim holds for that phase (`retire_task`) and sends that worker a `phase_ended` message in the middle of its turn, which tells it to push what it has and stop.
A parent in `accepting`, or one whose start has not reached its worker, is moved with no `phase_ended` message, and the architect of every parent the pass moves gets one `awaiting-children` notice.
The migration leaves `phases.entry_given_task` empty on every row it finds, so for a parent whose worker is in the middle of its phase, or whose start has not reached its worker, on an entry the release before raised, that pass holds the work that entry was raised with (`entry_task`): for a worker the release before retried on that entry, not the retry's task and reason, which that release kept on the queued start row and the claim's pending delivery, neither of which the pass reads, and for a reviewer, whose `entry_task` that release stored with the two sentences of its review round, the phase's resume task, which says to carry the phase's work on.
The return gives that work back with the daemon's sentences once: the base-merge sentence of a tester of a parent, and the reviewer's round for the entry the return raises.
This read lists those parents, after the reading of dispatch://INFRA-2192/artifact/parent-waits-reading-sh (version 6): one line for each, with its phase, its tree and its open children.
It reads the running daemon's state with `legion state --json`, and every issue of the daemon's project from Dispatch in one listing, `GET /api/v1/issues?project=<key>` with the key the state names in `.daemon.project`, with `DISPATCH_URL` set to the daemon's `dispatch_url` and `DISPATCH_TOKEN_FILE` to its `dispatch_token_file`, in bash, which gives curl the token as a header file and never as an argument.
It groups the listing's open children by their `.parent`, and one rule, `live`, says whether an issue the state records is still in the workflow, for a parent, its tree's root and a child alike:

```bash
legion state --json > state.json
project=$(jq -r '.daemon.project' state.json)
curl -sSf -H @<(printf 'Authorization: Bearer %s' "$(< "$DISPATCH_TOKEN_FILE")") "$DISPATCH_URL/api/v1/issues?project=$project" > issues.json
jq -r --slurpfile listed issues.json '.issues as $I
  | def live($r): $r != null and $r.phase != "done" and (($r.status | IN("triage", "icebox", "backlog", "done")) | not);
    def open($c): if ($c.status | IN("done", "icebox")) then false
      elif $I[$c.key].tree == $c.key then live($I[$c.key])
      elif ($c.status | IN("backlog", "triage")) then $I[$c.key] == null or live($I[$c.key])
      else true end;
  (reduce ($listed[0][] | select(.parent != null and open(.))) as $c ({}; .[$c.parent] += [$c.key])) as $open
  | .issues[] | $I[.tree // ""] as $root
  | select((.phase | IN("planning", "implementing", "testing", "reviewing", "accepting")) and live(.)
      and (.pullRequest.state // "") != "merged" and live($root) and $root.lingerUntil == null
      and $open[.key] != null)
  | "\(.key) \(.phase) tree=\(.tree) open=\($open[.key] | join(","))"' state.json
```

The read takes each child's status from Dispatch, where the pass takes it from the daemon's copy of Dispatch's issues (`record.Store.DispatchChildren`), which a boot's listing of the project refreshes: a child filed since the daemon last listed is in the read, and reaches the pass once the deploy's boot has listed it.

An earlier daemon reads this much of the release:

- **An issue in `awaiting_children`.**
  An earlier daemon knows no such phase, and a write of such a row that leaves the phase without clearing the held start fails `issues_children_wait_shape` (the comment of `20261114232555_awaiting_children.up.sql`).

- **`phases.entry_from`.**
  An earlier daemon names it in no statement: its inserts leave it null and its upserts leave it as it is, so an entry that release raises keeps the phase of the entry before it, which this release, rolled forward, would read as the move that raised the new entry.

- **`phases.entry_given_task`, `phases.entry_given_entry` and `phases.entry_given_generation`.**
  An earlier daemon names them in no statement: its inserts leave them `''`, 0 and 0 and its upserts leave them as they are, so an entry that release raises leaves `entry_given_entry` at an entry before it, and its generation clear leaves the given task beside the entry it keeps and the `entry_task` it empties.
  This release, rolled forward, reads a given task only for the entry and the issue's generation it was given for, so it holds for such an entry what it holds for an entry the release before raised (**Before the deploy**, above), and for an issue that clear gave a new generation, its rerun, its adoption or its re-admission as a root, the phase's resume task.

- **The new notice kinds and the new supervise operation.**
  An earlier release refuses a notice of any of the four kinds (`unknown notice kind`, `validNoticeKind` in its `record/outbox.go`) and a supervise row whose op is `retire_task` (`unknown supervise operation`, `validSuperviseOp`).
  Each such row is refused on every attempt and retried on its backoff for ever.
  The fields `Ref` and `Actor` that this release puts on the three basis notices go with those rows.

- **The new fields of an existing payload.**
  An earlier release decodes an outbox payload strictly (`DisallowUnknownFields` in `record/outbox.go`).
  A `catch-up` notice of this release can carry two fields in a design-gate step's entry that it knows nothing of, `pending` and `basis` (`record.CatchUpGate`), so such a row is refused as the four kinds are.
  The catch-up's own fields (`record.CatchUp`) are the earlier release's, and `record.GateSeed` gained no field.

- **The two new outbox kinds.**
  An earlier release knows neither `pending_basis_seed` nor `reparent_seed`, so it runs no row of either.

- **A queued `phase_ended` row.**
  The release before this one puts the kind in no outbox lane (its migration `20261119003157_conflict_reads_and_merge_forward` deleted every such row), so it runs no row of it, and a row left queued would tell a worker at the roll forward that a phase ended long before.

- **A queued `role_message` that names a dropped merge forward.**
  When a move into `awaiting_children` drops a merge forward that has not landed, this release tells the role it was asked of, the implementer for an ask made before `merging`, in a `role_message` unless the move ends that role's own phase, where its `phase_ended` row says it.
  The earlier release runs that row as it runs any role message, and its body tells that role to begin no merge of the dropped merge forward, which the earlier release, holding no parent in a wait, may ask for again.
  Its body opens with the parent's key and the fixed words `: the issue moved into awaiting_children, where it waits on its open Dispatch children.`

- **The columns of `20261114064234_design_gate_basis`** need no statement: an earlier daemon names none of them, reads a step a basis opened as approved at the version the root registered, and reads a pending step as registered and not approved (that migration's comment).

**The simplest rollback waits until no issue stands in `awaiting_children`.**
The wait ends by itself as the parents' open children finish.
Read it with:

```sql
select count(*) from public.issues where phase = 'awaiting_children';
```

Once it reads 0, everything below but the move out of `awaiting_children` is still needed: the outbox statements, the clear of `phases.entry_from` and, on a rollback below `20261111225552_phase_entry`, the clear of the three given columns.

**Delete the rows an earlier release refuses, with every daemon of the database stopped, before the earlier image is pinned.**

```sql
-- The four notice kinds this release adds, with the Ref and Actor they carry.
delete from public.outbox
  where kind = 'notice'
    and payload->>'kind' in ('awaiting-children', 'basis-ended', 'basis-changes-requested', 'resting-root');
-- The two reads of Dispatch this release adds.
delete from public.outbox where kind in ('pending_basis_seed', 'reparent_seed');
-- The retirement of the task a stopped worker's claim holds, and the message that its phase ended.
delete from public.outbox where kind = 'supervise' and payload->>'op' = 'retire_task';
delete from public.outbox where kind = 'phase_ended';
-- The message that tells the role a merge forward was asked of (the implementer, or the merger for an ask made in merging) that the move into the wait dropped it.
delete from public.outbox
  where kind = 'role_message'
    and starts_with(payload->>'body', issue || ': the issue moved into awaiting_children, where it waits on its open Dispatch children.');
-- A catch-up's step entries, without the two fields an earlier release does not know.
update public.outbox
  set payload = jsonb_set(payload, '{catch_up,gates}',
    (select jsonb_agg(gate - 'pending' - 'basis' order by position)
       from jsonb_array_elements(payload->'catch_up'->'gates') with ordinality as entries(gate, position)))
  where kind = 'notice' and payload->>'kind' = 'catch-up'
    and jsonb_path_exists(payload, '$.catch_up.gates[*] ? (exists (@.pending) || exists (@.basis))');
```

What each costs: an architect is not told of one move into the wait, one end of a basis wait, one changes request on an ancestor or one root resting on its ancestor; a root's pending basis is read again by nobody, which the earlier release reads as a step registered and not approved; a re-parented root and its new parent's architect are not told of the move; a stopped worker keeps the task its claim held for the stopped phase and is not told that the phase ended; the role a merge forward was asked of (the implementer, or the merger for an ask made in merging) is not told that a move into the wait dropped it; and a catch-up tells its architect a step's state without the basis it rests on.

**Clear `phases.entry_from` with the same daemons stopped, whichever path the rollback takes.**

```sql
update public.phases set entry_from = null where entry_from is not null;
```

What it costs: once this release is rolled forward, a parent whose phase's role stood on an entry a role's move back raised out of `retro` or `merging` before the rollback reads as standing on an entry no move raised, so the first admission pass that finds an open child of it, or a retry of its hold, moves it into `awaiting_children`, as it moves any parent of a phase before `retro`.

`phases.entry_given_task`, `phases.entry_given_entry` and `phases.entry_given_generation` take no statement on a rollback that stops at or above `20261111225552_phase_entry`, which leaves `phases.entry` standing.
Their correctness there rests on no clear: this release reads a given task only where its entry is the entry the row stands on and its generation is the issue's, so an entry the earlier release raises, and a generation it gives an issue it clears, are read as the release before leaves them.
A clear would do harm there: an entry this release raised, and the earlier release left standing, would read as one the release before raised, so the hold of a tester of a parent would be its `entry_task`, which this release wrote with the base-merge sentence, and a return on that held task would give the sentence twice.
What it costs: a member of a tree whose root the earlier release re-admitted keeps its own generation, so where that release raised no entry of it afterwards, the given task of its entry from before the rollback stays readable beside the `entry_task` that clear emptied, and the first admission pass that stops it holds that task where the release before would hold the phase's resume task.

**On a rollback below `20261111225552_phase_entry`, clear the three with the same daemons stopped.**

```sql
update public.phases set entry_given_task = '', entry_given_entry = 0, entry_given_generation = 0
  where (entry_given_task, entry_given_entry, entry_given_generation) <> ('', 0, 0);
```

It prints `UPDATE <n>`, one for each row whose given columns are not at `''`, 0 and 0, and a rerun prints `UPDATE 0`.
It is owed there because that rollback runs the phase entry's way back to contract 87 ([Pinning a release that drops what a running pod still uses](../kubernetes.md#pinning-a-release-that-drops-what-a-running-pod-still-uses)), which drops `phases.entry`, and the roll forward runs `20261111225552_phase_entry` again, which puts every role the earlier release handed work at entry 1 again and leaves each issue's generation as the earlier release left it.
A given task of entry 1 from before the rollback, in a generation its issue still stands in, would then match its row again, so the first admission pass that stops its parent would hold that task, and a return that goes back to the held start, as one of `planning` or `implementing` does, would give it back to the worker.
A role the earlier release handed no work stays at entry 0 after the roll forward, so a given task of entry 0, which a restart of a row that stands at entry 0 writes, would match its row the same way, which is why the statement clears every row whose given columns are not at their defaults.
On that path the clear does no harm: the same block drops `phases.entry_task`, and the roll forward fills it again from the start rows the earlier release still owes, which carry no base-merge sentence.
So the hold is entry 1's work as the earlier release composed it, or the phase's resume task, which is the hold of the reviewer, whose `entry_task` the roll forward of `20261116234034_phase_reviewed_head` gives its round's two sentences again, and of a row the fill left empty; either way the return decorates the held task once.

**Where the rollback cannot wait, move each issue out of `awaiting_children` before the earlier image is pinned, with every daemon of the database stopped.**
The statement takes each one where this release's return would have taken it (workflow's `ReturnFromChildren` and `record.ReturnStep`).
A held start of `planning` or `implementing` goes back to that phase, and so does any held start whose pull request merged during the wait, which the statement reads from `public.pull_requests` (`state = 'merged'`, one row per issue).
A held start of `testing`, `reviewing` or `accepting` whose pull request did not merge goes to the step right after the implementer's in the issue's walk, since no round before the wait ran on a base that carries each needed child's merge.
It does so only where the walk has an implementer step and the held start's own step stands after it: where the walk has no implementer step, has no step of the held start, or has that step at or before the implementer's, the issue goes back to the held start itself.
For an issue with no plan rows at its generation, whose run walks today's line, the step after the implementer's is `testing`.
For an issue with plan rows, the walk is the steps in `public.plan_steps` of the issue's task in `public.plan_tasks` at its generation, and the issue goes to the phase of that step's role, whatever the role is: `reviewing` on a plan of an implementer and a reviewer, and `planning` on a plan that puts the planner right after the implementer.
Through the wait the task stood at the held start's place, so where the issue goes to another step, the statement also moves the task to that step's place (`running_kind` and `position`), since the issue's phase and its task's place are two records of where it stands.
It clears the held start, `children_wait_children` with it, which the shape check requires of every other phase.
It clears `children_waited_at` as well: the earlier release's retry below hands a worker the phase entry its row already names, raised before the wait, and this release, rolled forward with the column standing, would refuse a completion of such an entry that arrives after the issue left its phase (workflow's `leftItsPhase`).
Its `returning` list is the record of what it moved: the key and the phase it stands in now, whether its pull request merged (`merged`), and the held start, the held task, the held reason and the held children as they stood before the update, which the statement reads from the rows it moves (`moved`), since an update's `returning` gives the row it wrote.
It also returns the held children that merged during the wait (`held_merged`), as this release's return names them: each held child whose record stands at `done` with its pull request merged, with that pull request, in the order the wait recorded them.
Keep it: the earlier release queues no start for any of these issues, and the statement clears the held task, the held reason and the held children, which say what each start was to hand its role.

```sql
with moved as (
  select i.key, i.children_wait_start as held_start, i.children_wait_task as held_task, i.children_wait_reason as held_reason,
    i.children_wait_children as held_children, i.generation, pr.merged, run.task, walk.after_position,
    case
      when i.children_wait_start in ('planning', 'implementing') or pr.merged then i.children_wait_start
      when run.task is null then 'testing'
      else coalesce(walk.after_implementing, i.children_wait_start)
    end as back_to,
    (select string_agg(format('%s (pull request #%s)', w.child, p.number), ', ' order by w.position)
       from unnest(i.children_wait_children) with ordinality as w(child, position)
       join public.issues as c on c.key = w.child and c.project = i.project and c.phase = 'done'
       join public.pull_requests as p on p.issue = w.child and p.state = 'merged') as held_merged
  from public.issues as i
  cross join lateral (
    select exists (select 1 from public.pull_requests as p where p.issue = i.key and p.state = 'merged') as merged
  ) as pr
  left join lateral (
    select t.task from public.plan_tasks as t where t.issue = i.key and t.generation = i.generation
  ) as run on true
  left join lateral (
    select s.position as after_position,
      case s.role
        when 'planner' then 'planning' when 'implementer' then 'implementing' when 'tester' then 'testing'
        when 'reviewer' then 'reviewing' when 'acceptance' then 'accepting'
      end as after_implementing
    from public.plan_steps as impl
    join public.plan_steps as s
      on s.issue = impl.issue and s.generation = impl.generation and s.task = impl.task and s.position = impl.position + 1
    join public.plan_steps as held
      on held.issue = impl.issue and held.generation = impl.generation and held.task = impl.task
        and held.position > impl.position
        and held.role = case i.children_wait_start
          when 'testing' then 'tester' when 'reviewing' then 'reviewer' when 'accepting' then 'acceptance'
        end
    where impl.issue = i.key and impl.generation = i.generation and impl.task = run.task and impl.role = 'implementer'
  ) as walk on true
  where i.phase = 'awaiting_children'
),
tasks as (
  update public.plan_tasks as t
    set running_kind = 'step', position = moved.after_position
    from moved
    where t.issue = moved.key and t.generation = moved.generation and t.task = moved.task
      and moved.back_to <> moved.held_start
  returning t.issue
)
update public.issues as i
  set phase = moved.back_to,
    children_wait_start = null, children_wait_task = null, children_wait_reason = null, children_wait_since = null,
    children_wait_children = null, children_waited_at = null
  from moved
  where i.key = moved.key
  returning i.key, i.phase, moved.merged, moved.held_start, moved.held_task, moved.held_reason, moved.held_children,
    moved.held_merged;
```

The earlier release's boot writes each moved issue's Dispatch status to its phase's (`correctStatuses` in that release's `workflow/resume.go`).
Nothing of it starts the phase's worker: the move into the wait finished every start the issue owed, and the statement writes none.
So, once the earlier daemon is up, start each one by hand, for the role of the phase the statement returned (`planning` the planner, `implementing` the implementer, `testing` the tester, `reviewing` the reviewer).
The earlier release's retry below starts the phase with a task of its own, whose reason is the operator's retry (`restartPhase` and `retryPhase` in that release's `workflow/engine.go`), so it carries neither the held task nor the held reason.
Give each worker that work in a comment on the issue before the retry.
Where the held start is `planning` or `implementing`, or `merged` is true, give the held task, since that task carries the reason (a tester's failures, a review's words).
Otherwise the issue went from a held `testing`, `reviewing` or `accepting` to the phase the statement returned, by the rule above, which is `testing` on today's line: give the held start and the held reason, as this release's return names them in that step's task.
In either case, name each child in `held_merged` with its pull request, as this release's return does; where it is null, no held child merged.
For a tester, add the sentence every testing task of a parent ends with in this release (workflow's `baseMergeRun`), which the earlier release's task lacks, word for word, unless the held task you give ends with it already:

```text
Test the head merged with the tip of the pull request's base branch, read at the round's start once that tip carries each needed child's merge, in a checkout of your own outside the issue's workspace that you never push; record each result at the head with an `--observed` line naming that base commit, a carried pass too; size the round over the whole tested tree's difference.
```

Read the claim's token on the issue's row for that role in `legion claims list --operator-token-file <file>`.
The earlier release's `legion claims retry` starts a phase again only for a claim that failed or that an operator stopped (`retryStart` and `restartWorkedPhase` in its `api/operator.go`), so stop a claim in any other state first, which retires it, and then retry it:

```sh
legion claims stop --operator-token-file <file> --claim <token>
legion claims retry --operator-token-file <file> --claim <token>
```

The retry starts the phase again on the claim's own session.
An issue back in `accepting` has no worker to start: its architect signs it off as any issue in `accepting`.
Nothing tells that architect: this release's return would have sent it an `awaiting-children` notice that the issue waits on its sign-off, and the outbox statements above delete such notices.
So tell it on its role topic, or in a comment on the issue, that the issue is back in `accepting`.
Where the list shows no claim of that role, the role has never run on the issue, and its architect decides how its work goes on.

**Every daemon sharing the database moves together.**
Several projects' daemons can share one database ([Daemon-launched controller](../kubernetes.md#daemon-launched-controller), step 3), and `issues` and `outbox` are one table each for all of them, so the statements above act on every project's rows.
Run them only when every daemon of the database is stopped, and roll back every daemon of one database in the same change.

**Each project's daemon image moves first, and its worker image with it or after it.**
The skills and role prompts that name the new phase ship with this release: the prompts are embedded in the `legion` binary, and the release links its plugin pair.
A rollback moves each project's worker image back with its daemon image.

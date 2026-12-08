# Rolling back the release that runs a task's steps in any order

This release takes a plan whose steps stand in another order than today's: the planner at any place, and the tester, the reviewer and the owner's acceptance in any order after the implementer (`Supported` in `internal/plan/validate.go`).
It adds no migration: the plan rows of the release before hold such a plan as they hold any other.
The release before refuses that order wherever it reads it, so a rollback has three things to settle first, in this order.

**1. Let no task in another order run.**
The release before builds each task's moves from today's order, whatever its plan rows say.
Its table of moves back holds only a move to an earlier phase of today's order (`backwardRows` over `phase.BackwardPairs`), and it counts a move as a move back by today's order (`phase.MovesBack` in its `transition`).
So over a task of `implementer reviewer tester` it would count the review's approval, `reviewing` to `testing`, as a move back, with a pass, the pair `reviewing-testing` and the hooks it fires; it would hold no move for the tester's move back to `reviewing`; and over `implementer acceptance:owner reviewer` it would start the reviewer after the sign-off with the reviewer's own record of the phase, not the implementer's report (`signOff`).
With this release still running, list each task of the project that is in the workflow and runs in another order:

```sql
select distinct a.issue, a.task, t.state
from plan_steps a
join plan_steps b on b.issue = a.issue and b.generation = a.generation and b.task = a.task and b.position > a.position
join plan_tasks t on t.issue = a.issue and t.generation = a.generation and t.task = a.task
join issues i on i.key = a.issue and i.generation = a.generation
where split_part(a.issue, '-', 1) = '<PROJECT>' and t.state not in ('done', 'left')
  and array_position(array['planner', 'implementer', 'tester', 'reviewer', 'acceptance'], a.role)
    > array_position(array['planner', 'implementer', 'tester', 'reviewer', 'acceptance'], b.role);
```

Roll back only when it lists no row.
For each row, let the issue run to `done`, or have its architect stop the task (`stop_task`) and give it a later version of the plan whose steps stand in today's order (`register_plan`), which starts that task at its first step.
A task that runs the project's `default_steps` is listed the same way, since its steps are written to `plan_steps` too.

**2. Make `legion.yaml` one the release before takes.**
Its loader refuses `projects.<KEY>.default_steps` in another order than today's (`readDefaultSteps` in `config/stage3.go`, with the reason `… and this release runs the steps in the order …`), and a hook whose `moves` names a pair that is no move back of today's order (`readHookMoves`: `… which is no move back the daemon counts …`).
This release takes seven pairs more than that one: `planning-implementing`, `planning-testing`, `planning-reviewing`, `planning-accepting`, `testing-reviewing`, `testing-accepting` and `reviewing-accepting`.
So put each project's `default_steps` in today's order, or remove the key, and remove those seven pairs from each hook, before you pin the earlier image; a daemon of the release before does not start on a file it refuses.
Run the earlier release's `legion start --check-config` on the file to see it taken.

**3. Delete the hook prompts the release before refuses.**
A `hook_prompt` row of a move back in another order names a pair the release before does not take: its decode refuses it (`a hook prompt names the move back that fired it; … is no move back`, `validateOutboxPayload` in `record/outbox.go`), which is no permanent refusal for that kind (`permanentRefusal` in `internal/daemon/outbox.go`), so it fails the row at every attempt and retries it on its backoff until the roll forward, and its words reach nobody.
Run this with the daemon stopped, before the earlier image is pinned:

```sql
delete from outbox where kind = 'hook_prompt' and split_part(issue, '-', 1) = '<PROJECT>'
  and (array_position(array['planning', 'implementing', 'testing', 'reviewing', 'accepting', 'retro', 'merging'], payload->>'to')
    < array_position(array['planning', 'implementing', 'testing', 'reviewing', 'accepting', 'retro', 'merging'], payload->>'from')) is not true;
```

A deleted row is a hook's words that no worker reads for that move.
The counts of moves back a task's row holds (`plan_tasks.backward_moves`) can keep a pair in another order; the release before reads the map and lists only its own pairs in a hook's words, so such a count stays and harms nothing.
The outbox and the plan rows are shared by every project's daemon on the database, and each statement above takes the rows of the project that rolls back alone (`split_part(issue, '-', 1)` is a row's project, since a project key holds no hyphen), so one project can roll back while another stays on this release.

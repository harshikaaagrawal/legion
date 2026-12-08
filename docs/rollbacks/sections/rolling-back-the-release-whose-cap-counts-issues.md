# Rolling back the release whose cap counts issues

This release's migration `20261103183833_issue_slots` gives a slot to every issue already at work, adds `design_gates.ever_opened` and `dispatch_issues.parent`, and writes the tree lifecycle row of every running tree that had none.
Re-pinning the earlier image on that schema is not safe by itself, and the reason is the slots rather than the columns:
the earlier release reads one slot per root and reads a root in `in_progress`, `testing`, `needs_review` or `retro` that holds none as stranded, so its first admission pass calls `LeaveUnslotted` on it and lingers its tree.
Under this release a running root holds no slot in `accepting`, in `merging`, at `admitted` while its children work, or while it waits in the line, so most live trees are in exactly that shape and the earlier image suspends them on its first pass.
Its cap also counts the child slots this migration wrote, so it admits nothing until they drain.

**Take a dump of the daemon's database before the upgrade** ([Rolling back the upgrade](rolling-back-the-upgrade.md#rolling-back-the-upgrade) says how, and says which tables a shared login cannot read), and restore that dump to roll back.
No column has to be undone by hand: the earlier release ignores the two new columns and reads the `slots` and `tree_lifecycles` rows it knows.
The outbox is the one thing that does, and it is undone the same way whether or not a dump is restored, since a dump taken before the upgrade carries no row of this release's shape while one taken after it carries them all ("The outbox rows the earlier release refuses" below).

With no dump, put the slots back in the shape the earlier release reads, with the daemon stopped and before the earlier image is pinned:

```sql
-- Every slot a child holds, which the earlier release never writes and counts against its cap.
delete from slots where issue <> (select tree from issues where issues.key = slots.issue);
-- One slot for every root the earlier release expects to hold one: in the workflow, not
-- lingering, and not waiting in the line, which under this release is a root in todo.
insert into slots (issue, index, admitted_at)
select i.key, row_number() over (order by i.key) + coalesce((select max(index) from slots), -1), now()
  from issues i
 where i.key = i.tree and i.linger_until is null and i.phase <> 'done' and i.status <> 'todo'
   and i.status not in ('triage', 'icebox', 'backlog', 'done')
   and not exists (select 1 from slots held where held.issue = i.key);
```

Read the count the second statement wrote against the deployment's `admissionCap` before starting the earlier image: it writes a row per running root whatever the cap, as this release's own migration does, and the earlier release's cap loop drains the surplus as trees finish rather than refusing to boot.
Set `admissionCap` back to the value it had before the upgrade in the same change that pins the earlier image, since this release's value counts issues and the earlier one's counts trees.

These statements publish no state event, since an edit by SQL never does.
A daemon of a release before the one that publishes state events publishes none at all, so roll Dispatch back first, to the release before that one, and then roll back the daemon ([Rolling out and rolling back the release that publishes the daemon's state events](../20261126163320_state_events.md#rolling-out-and-rolling-back-the-release-that-publishes-the-daemons-state-events)).

A root in `todo` is left out because it holds a slot under neither release: it goes back into the earlier release's waiting line, whose own admission pass gives it a slot and opens its tree when the line reaches it.
Giving it one here would be the opposite of a rollback.
The earlier release's `line` passes over a root that already holds a slot, and its `releasesSlot` and `releaseInactiveSlots` free only a root that is done, waiting on a person, or out of the workflow (`internal/admit/admit.go` on that release), so a queued root would hold its slot for ever, be promoted by nothing and fill the cap.
With the cap full, which is the normal state, that strands every root waiting in the line.

**The outbox rows the earlier release refuses must go, with or without a dump.**
This release writes one mark into a phase worker's start — `needsSlot`, on the one row that start is (`record.SuperviseRequest`, written by `workflow.StartOrOwe`) — and two notice kinds, `children-first` and `waiting-for-slot`.
A start a daemon that ran before INFRA-1573 wrote carries a second mark, `relaunch`, on the task-less row of the pair a start was then;
this release writes that mark nowhere and acts on it nowhere, but such a row can still be queued when the rollback runs, so the statement below strips it too.
The earlier release decodes an outbox payload strictly (`DisallowUnknownFields` in `record/outbox.go`), its `validNoticeKind` knows neither kind, and its `execute` returns the decode error, which is a permanent refusal for neither kind of row: every such row still queued fails and is retried on its backoff for ever, so the worker it was written for is never started again and the notice reaches nobody.
A notice row left there costs that daemon more than its own notice: while it waits on its backoff it is one of the rows `WaitingNotices` returns, the state source reads every one of them through `pacedCatchUps`, and the decode fails there too, so `GET /legion/v1/state` fails for the whole project — `legion state`, every role's `read_record` and the controller's state reads with it — and the release of an architect's waiting notices (`releaseWaiting`) fails the same way.
Run this with the daemon stopped, before the earlier image is pinned:

```sql
-- The marks a phase worker's start carries: needsSlot, which this release writes, and relaunch,
-- which an earlier build of it wrote onto the task-less row of a pair.
update outbox set payload = payload - 'needsSlot' - 'relaunch'
 where kind = 'supervise' and (payload ? 'needsSlot' or payload ? 'relaunch');
-- The notice kinds the earlier release does not know.
delete from outbox where kind = 'notice' and payload->>'kind' = 'children-first';
delete from outbox where kind = 'notice' and payload->>'kind' = 'waiting-for-slot';
```

A start that was waiting for its issue's slot loses the mark that held it unclaimable, so the earlier release claims it as soon as it is due and delivers its task: that worker starts under the earlier release's own cap, which counts the trees holding a slot and not the issues at work, and the slot statements above are what keep that cap honest.
A phase worker's start is one row, so nothing stands beside it to bring the session back on its own: the row the earlier release claims starts the worker and delivers that worker's task.
A row still carrying `relaunch` is the task-less half of a pair a daemon that ran before INFRA-1573 wrote, and stripped of both marks it is an ordinary start of the same role carrying no task, which brings the claim back and delivers nothing, so for a claim that holds no task of its own that pair starts one worker and hands it one task between them.
One case hands that worker the same task twice: the architect's or the operator's retry of a held phase, whose start carries `ResumeTask` nowhere (`restart` → `started`, `internal/workflow/effects.go`), where the claim failed still holding the task of the phase being retried.
The earlier release retries that failed claim as a plain start does, and the retry sends it the task it kept.
The start row then fails the earlier release's guard against a second copy, which holds only for a row marked `ResumeTask` or a claim still failed (`internal/daemon/outbox.go` on that release), so the row's own copy waits while the kept task is pending and is delivered after it, a second prompt for the phase the worker is already on.
It is one worker still, told the same work twice, and no other part of the rollback turns on it.
A deleted `children-first` notice is told to nobody, and nothing of the earlier release keeps the wait it named: that release starts a parent's own first phase whatever the Dispatch children under it are doing.
A deleted `waiting-for-slot` notice is told to nobody either, and the whole of its cost is the sentence nobody reads: it says that a person answered the root's wait, where that root stood in the admission line and that the daemon starts its architect again at the next free slot, and the earlier release does that last thing without saying it.
The mark beside the root's answer (`awaiting_slot_notice_at`) is left where it stands, which is safe on either release and is `store/migrations/20261108055000_awaiting_slot_notice.up.sql`'s own subject.

**Every daemon sharing the database moves together.**
Several projects' daemons can share one database ([Daemon-launched controller](../../kubernetes.md#daemon-launched-controller), step 3), and `issues`, `slots` and `tree_lifecycles` are one table each for all of them: this migration's inserts act on every project's rows, not only on the project of the daemon that ran it.
So a daemon left on the earlier release counts the new child slots of its own project against its cap and admits nothing until they drain.
Upgrade, and roll back, every daemon of one database in the same change.

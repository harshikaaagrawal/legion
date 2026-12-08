20261116165926_role_holders_publish adds `role_holders_publish` to `outbox_kind_check` and touches none of the six, so the block holds over it, and a rollback to a release before it needs no statement for it ([Rolling back the release that publishes each issue's role sessions to Dispatch](#rolling-back-the-release-that-publishes-each-issues-role-sessions-to-dispatch)).

# Rolling back the release that publishes each issue's role sessions to Dispatch

This release adds one outbox kind, `role_holders_publish`, and its migration `20261116165926_role_holders_publish` adds the name to the outbox's kind check (`outbox_kind_check`).
That migration writes the whole list, and its version stands above `20261114031356`, so the merge-queue list never runs after it.
Thirteen migrations write the list after it, `20261117000528_outbox_kinds_with_the_step_record`, `20261117023932_outbox_kinds_with_the_plan_record`, `20261119003157_conflict_reads_and_merge_forward`, `20261119203047_design_news`, the design-gate basis's `20261122154643_outbox_kinds_with_the_basis_seeds` (dispatch://INFRA-3320), the merge-holds release's `20261126110259_merge_holds_changed`, `20261126163320_state_events`, the run retros' `20261126164240_run_retros`, `20261129041016_drop_merge_holds`, the controller publication's `20261201022639_project_controller_publish`, and then the done-by-checks release's `20261201223437_done_by_checks` and then the merged-new-work release's `20261201223438_merged_new_work` and then the task copies' `20261202072600_task_copies`, in that order, and each list keeps the name.
A `role_holders_publish` row publishes the session of each role of one issue whose claim holds it to Dispatch (`PUT /api/v2/issues/{key}/role-holder-session-set`).
The daemon queues one at the boot ready of a claim, at each boot, and in the transaction of each claim write that changes the session that holds a role: the agent registers, the claim takes another session or forgets its own, or the claim retires, fails, or is suspended by any source but the idle release.
A claim whose idle pod the daemon released, or that a project pause's stop suspended, keeps its role, and so does a claim launched again over the session it kept.
After a suspension by any other source, the resume's first write over the kept session, `queued` or `launching`, queues one too: it puts the session back in the set before the agent registers.
A phase worker's entry that moves the step's worker to a different claim queues one too, so Dispatch's fold, which picks the holder by `works_step`, reaches the claim that works the step now: a `works_step` the phases write alone moves is one no claim write's publication sees (the daemon's `enter`, `record.WorkerClaim`).
The migration changes no column.

Deploy Dispatch first: until it serves the route, no holder change reaches it, and it refuses a session's writes as the role it would take (`store/role_holders.go`).
A daemon deployed first loses nothing — it waits, as below — but the holders Dispatch holds stay as they were until it has the route.
A Dispatch without the route answers `404 NO_ROUTE` "no route for …", and the daemon waits: it runs the row again on its backoff, at most 64 s apart, until Dispatch has the route.
While it waits, each issue's row logs `outbox row waits` and no ERROR line: INFO at its first run, DEBUG after, and from its seventh retry, about two minutes after the first run, one WARN line at each run.
That WARN line means a fault only once the Dispatch release that has the route is live: then the daemon reaches a Dispatch that does not serve the route.
The daemon retries a `5xx` as a failure, with one ERROR line `outbox row failed` at each run.
A `400` from the route is final for the set that PUT carried: the daemon ends the row, unless a change marked it during the PUT (below), and logs one ERROR line with the issue and Dispatch's code, and the next ready, end or other change of a claim on that issue queues a fresh publication.

**A change while the issue's PUT is in flight.**
Since dispatch://INFRA-3994, a change that queues the publication while the board lane is inside the issue's PUT marks the row's lease queued again: its `lease_token` ends in `+queued-again`, and the lease stays the running lane's, renewed as before, so no other lane runs the row beside it.
Where that PUT succeeds, or Dispatch refuses it for good, the lane's finish frees the row instead of deleting it, and the lane runs it again at once with the newer set.
Where that PUT fails, the lane's retry clears the mark, counts an attempt and waits the row's backoff, as a failed run's row does; the next run reads the newer set.
The design-gates publication (`design_gates_publish`) does the same.
Before that fix the two kinds differed.
The design-gates publication rotated the held lease's token: the running lane's finish and retry then matched nothing, no attempt was counted, and the row waited for its lease to lapse and for the outbox's next sweep, up to about a minute.
In `legion-v26.32.0` the role-holders publication prefixed the token with `requeued:` and made the row due again after each run; its renewal stopped matching the prefixed token, so the lease could lapse while the PUT was still in flight, and a second daemon could send the newer set before the older one landed.
Releases before `legion-v26.32.0` rotated the role-holders token too, and in that wait Dispatch refused the writes a session made in its new role.
A rollback to an earlier release needs no statement: its renewal, finish and retry match no lease marked `+queued-again`, and this release matches no lease marked `requeued:` that `legion-v26.32.0` left, so in either direction such a row runs again once its lease lapses.

**The session of an ended claim keeps its role for a time.**
It keeps its role until the daemon's publication of the end lands.
The claim write that ends the claim queues that publication in its own transaction, so the end and its publication commit together or not at all.
When a claim changes while the daemon sends the set of its issue, the daemon sends the new set once that send ends, as the paragraph above says, not when the send's 30 s outbox lease lapses.
An end whose claim write failed with an error that the daemon owes, such as a lost connection, is published only when the daemon makes that write again, at the claim's next decision, because until then the store still holds the claim live.
In that time, a process whose stop failed can still write with the pane's Dispatch bearer, because a failed claim and a suspended claim can let go of such a process.
An end whose claim write the store refused is not made, whatever the end is: a suspension, a stop, a failure, or a stop's retirement of its round's ask.
The daemon logs the refusal at Error (`supervise: a claim write the store refused`), reads the claim again from the store, and builds its memory of the claim again over that row (`supervise: the claim was read again from the store after a refused write`, at Info).
So the daemon's memory and the store both hold the claim live, the set follows them, and the session stays listed.
A suspension of a running process, a stop and a close ask the runtime to stop or release the process before the claim write, so after such a refusal that process is gone.
The daemon's next observation of the claim finds the process gone and recovers the claim as a daemon start over the same row would.
A failure, an exit and every other end write the claim first, so a refusal of their write stops nothing.
The claim's writes wait one probe interval after that read.
Where that row holds a pending task confirmed with no recorded result of its prompt, the task waits for its own result, and goes out again if none comes by the end of that wait or `worker_rpc_timeout_seconds` after the turn's end as the daemon sees it (the read itself, for a claim whose turn had ended before it), whichever is later (`supervise: the task's confirmation rests on no result of its prompt; it waits for that result, and the task goes out again if none comes` at the read, and `supervise: no result came for a task whose confirmation was in doubt; it is taken back and goes out again` when it goes out again, both at Info, with `event=refused claim write`).
The daemon tells the issue's architect and the project's controller of the refusal once, in a `claim-write-refused` notice.

**Who can write the set.**
The route takes a write that names the actor `legion-daemon:<project>`, and with Dispatch's `DISPATCH_LEGION_STATUS_SCOPE` on only one from the daemon's own broker token.
With that setting off, Dispatch takes the actor from a credential that acts for no person, which names it in the body: the deployment's shared token, or a pod's service-account token.
It also takes it from the daemon's own broker token, which holds `legion-status` and proves that session.
It refuses a credential that acts for a person, whatever session it names: a sign-in, a person's own agent token whatever its scopes, or a broker token that holds `person` (`403 ROLE_HOLDER_FORBIDDEN`), and a broker token that proves the daemon's session and holds no `legion-status`.
So every pane that holds the shared token can still name that actor.
The airlock closes that case: once the daemon writes on a Dispatch token of its own, no pane holds a credential the daemon writes with.

**A row of the new kind can stay through a rollback.**
An earlier release puts the kind in no outbox lane, so it never runs such a row.
Observed on the release before this one: its daemon booted with such a row in the outbox and worked as before, and 60 s later the row was still there with 0 attempts, and no log line named it.
At the roll forward, this release runs the row, and it sends the set that it reads then, so the row does no harm.
The boot of this release queues each issue with a claim that holds its role, a released claim among them, or a claim that changed in the last seven days, so a claim that the earlier release ended more than seven days before the roll forward stays listed until the next change of a claim on its issue.
To leave no row behind, you can run this with the daemon stopped, before the earlier image is pinned:

```sql
-- The publication of an issue's role sessions to Dispatch.
delete from outbox where kind = 'role_holders_publish';
```

While no Dispatch release reads `issue_role_holders` to record a result, the rollback costs nothing.
After such a release is live, an earlier daemon publishes nothing, and each new or relaunched session records its results with no role.
So roll Dispatch back first, to the release before that one, and then roll back the daemon.
With `DISPATCH_LEGION_STATUS_SCOPE` on, Dispatch also reads the set to let an architect's status write through (R26), and an earlier daemon leaves each stored set as it stands, so turn that setting off before such a rollback.
The kind check keeps the name after the rollback, and the rollback needs no statement for it: an earlier release never writes the kind, so the check refuses nothing that release writes.

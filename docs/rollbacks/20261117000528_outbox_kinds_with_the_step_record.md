20261117000528_outbox_kinds_with_the_step_record writes the outbox's kind check again with `step_record` added to the role-holders publication's list and touches none of the six either, so the block holds over it, and a rollback to a release before it takes the steps of its own section, [Rolling back the release that records each step](#rolling-back-the-release-that-records-each-step).

# Rolling back the release that records each step

This release adds one outbox kind, `step_record`, the tables `step_starts` and `step_starts_rollback`, and the function `step_run_witness`; its migration `20261117000528_outbox_kinds_with_the_step_record` adds the kind's name to the outbox's kind check (`outbox_kind_check`).
That migration writes the whole list, the role-holders publication's kind and the two merge-queue kinds among its kinds, and its version stands above `20261116165926_role_holders_publish`, so the role-holders list never runs after it.
Twelve migrations write the list after it, `20261117023932_outbox_kinds_with_the_plan_record`, `20261119003157_conflict_reads_and_merge_forward`, `20261119203047_design_news`, the design-gate basis's `20261122154643_outbox_kinds_with_the_basis_seeds` (dispatch://INFRA-3320), the merge-holds release's `20261126110259_merge_holds_changed`, `20261126163320_state_events`, the run retros' `20261126164240_run_retros`, `20261129041016_drop_merge_holds`, the controller publication's `20261201022639_project_controller_publish`, and then the done-by-checks release's `20261201223437_done_by_checks` and then the merged-new-work release's `20261201223438_merged_new_work` and then the task copies' `20261202072600_task_copies`, in that order, and each list keeps the name.
A `step_record` row writes one start or one end of one step of an issue onto Dispatch's record of that step (`PUT /api/v1/issues/{key}/steps/{id}`).
That migration changes no column.

The daemon and Dispatch deploy in either order.
A Dispatch without the route answers `404 NOT_FOUND` "no route for …", and the daemon waits: it runs the row again on its backoff, at most 64 s apart, until Dispatch has the route.
While it waits, each issue's row logs `outbox row waits` and no ERROR line: INFO at its first run, DEBUG after, and from its seventh retry, about two minutes after the first run, one WARN line at each run.
That WARN line means a fault only once the Dispatch release that has the route is live: then the daemon reaches a Dispatch that does not serve the route.
The daemon retries a `5xx` as a failure, with one ERROR line `outbox row failed` at each run.
A refusal no retry changes ends the row (`recordRefused` in `internal/daemon/outbox.go`): `404 ISSUE_NOT_FOUND`, a coded `400` such as `STEP_INPUT`, `403 STEP_WRITER` and `409 STEP_OTHER_ISSUE`; the record keeps what reached Dispatch before it.

The rollback needs no statement for the kind's rows: they stay in the outbox.
An earlier release puts the kind in no outbox lane (`laneKinds` in `record/outbox.go`), so it never decodes or runs such a row, and a row left in place holds back no other row.
Nor does such a row hold an issue's pod: the earlier release's idle check counts only the kinds it names (`idleWaitingKinds` in `store/idle.go`).
Each row waits through the rollback and writes its start or its end at the roll forward, when Dispatch keeps each field the record already holds and takes only the ones it lacks, so none of them is lost.

The kind check keeps the name after the rollback, and the rollback needs no statement for it: an earlier release never writes the kind, so the check refuses nothing that release writes.

The tables `step_starts` and `step_starts_rollback` and the function `step_run_witness` (`20261117004117_step_starts`) stay in place: an earlier release names none of them in a statement, so that release boots with them and their rows there.
`step_starts` holds the count of the starts of each step of each issue, which carries a record's id from the step's start to its end (`StepID` in `internal/workflow/steps.go`), and the mark that gives each run one end.
An earlier release starts and ends steps and counts none of them, so the rollback keeps in `step_starts_rollback` what the roll forward needs to tell the runs this release counted from the ones it did not: for each issue with a row in `step_starts`, its tree, its witness (`step_run_witness`) and the moment of the rollback.
Where the rollback also crosses the following releases, run their ways back before this block, each where the rollback requires it.
Newest means the newest to reach main, not the largest migration stamp.
First run the way back in the header of `20261206053940_sign_off_wake.up.sql` ([`docs/rollbacks/20261206053940_sign_off_wake.md`](20261206053940_sign_off_wake.md)), the last paragraph of that header, where the rollback requires it, since its release reached main after each release below.
Then run the ways back below in this order, the release that reached main last first, whatever its migration stamps:

1. [The release that marks a release's claims by their tokens](20261203182606_release_suspends_claims.md#rolling-back-the-release-that-marks-a-releases-claims-by-their-tokens).

2. [The release that keys a pod resume by its claim](20261203182604_pod_resume_claim.md#rolling-back-the-release-that-keys-a-pod-resume-by-its-claim).

3. [The release that marks a claim's step suspension and records a delivery's agent](20261203131223_step_suspension_and_delivery_agent.md#rolling-back-the-release-that-marks-a-claims-step-suspension-and-records-a-deliverys-agent).

4. [The release that keeps a production check for each merge](20261207001429_production_check_of_each_merge.md#rolling-back-the-release-that-keeps-a-production-check-for-each-merge).

5. [The release that holds a claim to its failed launches within the hour](20261205212853_claim_launch_failure_times.md#rolling-back-the-release-that-holds-a-claim-to-its-failed-launches-within-the-hour).

6. `20261205174728_release_cyber_policy_holds.up.sql` ([its rollback page](20261205174728_release_cyber_policy_holds.md)), which deletes that version's row alone.

7. `20261205154717_claim_starting_since.up.sql` ([its rollback page](20261205154717_claim_starting_since.md)).

8. [The release that keeps the cap's prompt for its agent](20261204085751_cap_prompt.md#rolling-back-the-release-that-keeps-the-caps-prompt-for-its-agent), which deletes queued `cap_prompt` rows, then that kind's row of `outbox_kinds`, then its version row.

9. [The release that clears stacked merge snapshots](20261204000500_stacked_merge_snapshots.md#rolling-back-the-release-that-clears-stacked-merge-snapshots).

10. [The release that reads the tree's run](20261204000400_tree_run.md#rolling-back-the-release-that-reads-the-trees-run).

11. `20261204000300_delivery_branch.up.sql` ([its rollback page](20261204000300_delivery_branch.md)).

12. `20261204000201_waited_starts.up.sql` ([its rollback page](20261204000201_waited_starts.md)).

13. `20261204000200_step_wait.up.sql` ([its rollback page](20261204000200_step_wait.md)).

14. `20261204000100_task_held.up.sql` ([its rollback page](20261204000100_task_held.md)).

15. [The release that records the agent of a claim's session](20261203110224_claim_session_agent.md#rolling-back-the-release-that-records-the-agent-of-a-claims-session).

16. [The release that keys a phases row by its step](20261203085337_phase_step_key.md#rolling-back-the-release-that-keys-a-phases-row-by-its-step).

The witness reads the implementer's pass from one phases row, in a subquery that takes at most one row, and while that key stands the implementer of every issue with plan rows has two rows once its retro is entered: its step's row and its retro's, at place 0.
So on almost every database that ran that release the `insert` below fails with `more than one row returned by a subquery used as an expression` (SQLSTATE 21000) and keeps no witness.
A wrong order fails loudly and keeps nothing; run that way back, then this block again.
`20261204000400_tree_run` writes `step_run_witness` again to read the tree's run, and its way back writes back this release's function, which the roll forward reads.
Run this with every daemon of the database stopped, before the earlier image is pinned, and before the block of any older release, each in its file of [`docs/rollbacks/`](README.md) or in [Pinning a release that drops what a running pod still uses](../kubernetes.md#pinning-a-release-that-drops-what-a-running-pod-still-uses), which can drop the phase entries the witness reads:

```sql
insert into step_starts_rollback (issue, tree, witness, taken_at)
select key, tree, step_run_witness(key, tree), now() from issues
where key in (select issue from step_starts)
on conflict (issue) do nothing;
delete from schema_version where version = 20261117064152;
```

The `insert` keeps, for each issue with a counted step, the moment of the rollback and what this release ends or starts a step on (`step_run_witness`, whose definition and reasons stand in the header of `20261117004117_step_starts`): the phase the issue stands in, its generation, its implementer's pass, the phase entry of each of its roles, the generation of its tree's root, and whether that root lingers.
A second run before any roll forward keeps what the first kept.
The `delete` re-arms `20261117064152_step_starts_roll_forward`, so the newer image's `Migrate` applies it again at the roll forward, before the daemon serves; where that file carries another identifier in the release you roll back from, use that one.

The roll forward reads each issue again and decides each of its rows on its own (its header says the whole rule).
A step that was running at the rollback ended under the earlier release, which wrote no end, where that release did what ends it in this release: the issue moved, the role that works the step had its entry raised, or the step's root lingered or was re-admitted; a merge runs on through those two until its merger starts again, it lands, or the linger's close that release applied retires it, which is a close whose expiry is marked processed, that handed the member to nobody, of a member whose pull request is not open.
The roll forward ends the record of such a step `stopped`, at the moment of the rollback, when Legion stopped recording it: the moment it really ended is nowhere to be read, and a record with no end would read `running` for good.
Each place where the earlier release may have started a step reads `uncounted` from then on: the role that works it had its entry raised, the issue moved on to accepting or to the merge, or moved back to it, whose starts raise no entry, or the issue's or its root's generation changed.
A step the earlier release ended where it started none reads `ended`, so a late completion of it writes its report on the record this release counted, and every other row stands as it was.
Where the rollback went below `20261111225552_phase_entry`, whose block drops the entries and whose migration numbers them from 1 again at the roll forward, the roll forward reads no entry, and a step's place reads as started again wherever the issue moved or its root was re-admitted.
A step the earlier release started, where its issue still stands when the newer image boots, gets an open row at that boot, before the daemon serves: the count after its place's last, or 0 where its place has no row, with the agent its start would have named and the start time its role's entry records (`OpenUncountedRuns` in `internal/workflow/uncounted_runs.go`, `upgradedStart` in `internal/workflow/steps.go`).
The boot opens only a step this release's own end rule holds open (`uncountedRunOpen` in `internal/workflow/run_end.go`): a member of a lingering or closed tree, a member of a tree the operator holds, and every issue of a tree whose root waits for the promotion that opens it — a root a hand-over carried in, and the members of a tree admitted again — get no row and no record.
Its record reaches Dispatch with its end, under that count, and a request of its agent waits for that agent's stream before it applies a fact, as a request of the agent of a step this release started does.
A step running at the rollback that the earlier release did not end is still the step this release counted, and its end ends the record its start wrote.
What the rollback costs is the record of each step that both starts and ends under the earlier release, and the true end and result of each step running at the rollback that ends under it.

**Every daemon sharing the database moves together.**
Several projects' daemons can share one database ([Daemon-launched controller](../kubernetes.md#daemon-launched-controller), step 3), and `step_starts`, `step_starts_rollback` and `schema_version` are one table each for all of them.
The block above witnesses every project's issues with a row in `step_starts`, and its `delete` re-arms `20261117064152_step_starts_roll_forward` for the whole database, so the next daemon of that database to boot on this release applies the roll forward to every project's rows and then deletes every witness.
A daemon left on this release while another rolls back would read the other project's witnesses as its own: it would end a run of its own that started after the rollback at the moment of that rollback, before its own start, and a later end would land on an earlier record's id.
No statement can scope the roll forward to one project, since the database records each migration once.
Roll back and roll forward every daemon of one database in the same change, and run the block above only when all of them are stopped.

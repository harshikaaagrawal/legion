-- 20261206053940_sign_off_wake.up.sql — what puts the merger's start after the owner's sign-off in
-- the wake pacing's first queue.
--
-- step_starts.sign_off_generation is an owner's sign-off still owed its first move into merging:
-- the issue's generation at the sign-off, on the row of the acceptance's place, and null for none.
-- The sign-off sets it (record.Store.MarkSignedOff), the task's first move into merging at that
-- generation takes it (record.Store.TakeSignOff), which marks the merger's start afterSignOff, and
-- the place's next start clears it (record.Store.RaiseStepStarts). step_starts.sign_off_unproved,
-- beside it, is the reason the backfill below could prove neither that a sign-off an earlier
-- release made is still owed nor that a move into merging used it. The move that takes such a
-- sign-off marks nothing, and the workflow's log names that start (workflow's logUnprovedStart). A
-- sign-off this release makes clears the reason.
--
-- claims.sign_off_mark_row, claims.sign_off_mark_at and claims.sign_off_mark_entry are the merger's
-- claim's mark of that start: its outbox row, the row's creation time and the merger's phase entry
-- the start was of (supervise.Claim.SignOffMarkRow). The outbox writes them before it runs the row,
-- for a newer row only (store.MarkClaimSignOff). A row with a null time is a mark that has ended: a
-- write of the claim nulls the time of the row the machine ended (store.PutClaim), and the row
-- cannot be marked again. A pause's start that carries the mark on marks the claim only while the
-- issue stands in merging on that entry (internal/daemon's outbox).
--
-- The backfill reads the sign-offs an earlier release made without comparing any step's start
-- time with another's. It reads each issue whose task that merges stands past the acceptance's
-- place and before any merger start: a later step, the retro, or a hold for children from the
-- retro or the merge. A run with no plan rows walks today's line, whose acceptance is step 5 of the
-- task default.
--   * An acceptance whose counted run ended at an earlier generation signed off nothing of this
--     run, and nothing is written.
--   * Where it ended at the issue's generation, the step the task stands at may have been entered at
--     that generation with no wait for its agent and no children's hold (phases.entry_from,
--     entry_given_generation). Entered forward from accepting, that entry is the sign-off's own
--     move, and the sign-off is owed. Entered back from merging, a move into merging used it, and
--     nothing is written.
--   * Past that, the sign-off is owed where the merge's place counted no start at that generation
--     and an earlier release moved none uncounted. That absence proves nothing where a rollback to
--     a release before step_starts could have started a merger the store never counted: for a merge
--     held for children once 20261117064152_step_starts_roll_forward has run again after a migration
--     above it, since its roll forward reads a move in neither the acceptance's row nor the merge's,
--     and for any issue that rollback's witness still holds (step_starts_rollback).
--   * Every other issue gets the reason: no counted run of the acceptance, one an earlier release
--     may have run again, a merge of the generation or one moved uncounted that no entry orders,
--     or such a rollback. A place with no row gets one at the count 0 with its run ended.
--
-- An earlier release names its columns in every read and write, so it runs over these columns. It
-- refuses a supervise row that carries afterSignOff (DisallowUnknownFields), and it neither sets
-- nor takes an obligation. The way back takes the key off every supervise row, clears every
-- obligation, every reason and every claim's mark, and deletes this version row. The roll forward
-- then runs this file again: the columns stay, and the backfill reads the sign-offs the earlier
-- release made. Run it with every daemon of the database stopped, before the earlier release
-- starts.
--
-- begin;
-- update outbox set payload = payload - 'afterSignOff' where kind = 'supervise' and payload ? 'afterSignOff';
-- update claims set sign_off_mark_row = null, sign_off_mark_at = null, sign_off_mark_entry = null where sign_off_mark_row is not null;
-- update step_starts set sign_off_generation = null, sign_off_unproved = null where sign_off_generation is not null;
-- delete from schema_version where version = 20261206053940;
-- commit;

alter table claims add column if not exists sign_off_mark_row bigint, add column if not exists sign_off_mark_at timestamptz,
  add column if not exists sign_off_mark_entry bigint;

alter table step_starts add column if not exists sign_off_generation bigint;

alter table step_starts add column if not exists sign_off_unproved text
  check (sign_off_unproved is null or sign_off_generation is not null);

with standing as (
  select i.key as issue, i.generation, t.task, s.position as place, true as planned,
    t.running_kind = 'merge' as at_merge,
    case when t.step_wait <> '' or t.state = 'held' and t.hold_reason = 'children' then null
      when t.running_kind = 'retro' then 'implementer' else here.role end as worker,
    case when t.running_kind = 'step' then t.position else 0 end as worker_place
  from issues i
  join plan_tasks t on t.issue = i.key and t.generation = i.generation and t.merges
  join plan_steps s on s.issue = t.issue and s.generation = t.generation and s.task = t.task and s.role = 'acceptance'
  left join plan_steps here on here.issue = t.issue and here.generation = t.generation and here.task = t.task
    and here.position = t.position and t.running_kind = 'step'
  where t.state in ('running', 'held')
    and (t.running_kind = 'step' and t.position > s.position or t.running_kind = 'retro'
      or t.running_kind = 'merge' and t.state = 'held' and t.hold_reason = 'children')
  union all
  select i.key, i.generation, 'default', 5, false, i.phase = 'held' and i.held_from = 'merging',
    case when i.phase = 'held' and i.hold_reason = 'children' then null else 'implementer' end, 0
  from issues i
  where not exists (select 1 from plan_tasks t where t.issue = i.key and t.generation = i.generation)
    and (coalesce(case when i.phase = 'held' then i.held_from end, i.phase) = 'retro'
      or i.phase = 'held' and i.hold_reason = 'children' and i.held_from in ('retro', 'merging'))
), entered as (
  select w.issue, w.task,
    bool_or(p.entry_from = 'accepting' and not p.entry_moved_back) as forward,
    bool_or(p.entry_from = 'merging' and p.entry_moved_back) as back
  from standing w
  join phases p on p.issue = w.issue and p.role = w.worker
    and (w.planned and p.step_task = w.task and p.step_place = w.worker_place
      or not w.planned and p.entry = (select max(q.entry) from phases q where q.issue = w.issue and q.role = w.worker))
    and p.entry_given_entry = p.entry and p.entry_given_generation = w.generation
  group by w.issue, w.task
), history as (
  select exists (select 1 from schema_version f join schema_version v on v.version > f.version and v.applied_at < f.applied_at
    where f.version = 20261117064152) as ran_again
), judged as (
  -- verdict: 'owed', 'none', or the reason the records prove neither.
  select w.issue, w.task, w.place, w.generation,
    case
      when a.issue is null then 'the store counted no run of the acceptance'
      when a.run <> 'ended' or coalesce(a.record->>'role', '') <> 'acceptance' or a.record->>'generation' is null
        then 'an earlier release may have run the acceptance again after the run the store counted'
      when (a.record->>'generation')::bigint <> w.generation then 'none'
      when e.forward and not e.back then 'owed'
      when e.back and not e.forward then 'none'
      when exists (select 1 from step_starts m where m.issue = w.issue and m.task = w.task and m.kind = 'merge' and m.place = 0
          and (m.run = 'uncounted' or m.record is null))
        then 'an earlier release moved the merge''s start uncounted, so the store cannot order it against the sign-off'
      when exists (select 1 from step_starts m where m.issue = w.issue and m.task = w.task and m.kind = 'merge' and m.place = 0
          and (m.record->>'generation')::bigint = w.generation)
        then 'a merger start of this generation is recorded, and no entry of the step the issue stands at orders it against the sign-off'
      when w.at_merge and r.ran_again or exists (select 1 from step_starts_rollback b where b.issue = w.issue)
        then 'a rollback to a release before step_starts could have started a merger the store did not count'
      else 'owed'
    end as verdict
  from standing w
  cross join history r
  left join step_starts a on a.issue = w.issue and a.task = w.task and a.kind = 'step' and a.place = w.place
  left join entered e on e.issue = w.issue and e.task = w.task
)
insert into step_starts (issue, task, kind, place, starts, agent, run, sign_off_generation, sign_off_unproved)
select issue, task, 'step', place, 0, '', 'ended', generation, nullif(verdict, 'owed') from judged where verdict <> 'none'
on conflict (issue, task, kind, place) do update
  set sign_off_generation = excluded.sign_off_generation, sign_off_unproved = excluded.sign_off_unproved;

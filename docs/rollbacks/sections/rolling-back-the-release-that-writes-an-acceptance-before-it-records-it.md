# Rolling back the release that writes an acceptance before it records it

In this release a `sign_off` that accepts the issue, and every `close_root`, write `retro` or `done` in Dispatch before the daemon records the act, under an `Idempotency-Key` for each request; a `sign_off` its plan moves to a later step writes nothing ahead.
Before each request, the route queues a set-back of that request: the status Dispatch showed before the act, written back over the act's status, observed at the sequence the request is fenced on (`record.ReassertStatusWrite`, the route's `queueSetBack`).
The act's fact drops it once taken, and a refusal of the request, or a write back that landed, deletes it.
A set-back left standing is the undo of a write the daemon sent and did not record: a daemon that stopped between the write and the fact, a write Dispatch did not settle within the act, or a write back that failed.
Where Dispatch still stands at the request's sequence, this release first posts a message to the issue (the outbox's `fenceUnlanded`), after which Dispatch refuses any request fenced on that sequence, and then judges the issue as Dispatch shows it.

**Nothing is removed before the earlier image is pinned.**
The row is a set-back as the release before writes one: the kind `reassert` with `observedSeq`, which that release decodes and runs.
That release writes the status before the act back where Dispatch shows the act's status and no one but the daemon changed the issue's status after the request's sequence, and writes nothing where Dispatch shows another status.
It does not post the fence.
So a request still in flight in front of Dispatch when the earlier release runs the row can land after it, and nothing then moves that status back by itself: a late `retro` stays until a person or a status repair of the earlier release moves it, and a late `done` stays until a person moves it, because the status repair of the earlier release passes over an issue Dispatch shows done.
That needs a write Dispatch did not answer, a stop or a rollback while it is in flight, and a request that reaches Dispatch after the row ran; Dispatch runs a keyed request for at most ten minutes.

To see what a project carries before it rolls back, run this with `<PROJECT>` replaced by the project's key, as [the block of 20261120012547_set_back_observed_seq](../20261120012547_set_back_observed_seq.md) takes it:

```sql
-- The set-backs of one project over a retro or a done: those an acceptance or a close the daemon sent and did not record queued, and those of a session's retro or done.
select id, issue, payload->>'status' as back, payload->>'observedStatus' as sent, payload->>'observedSeq' as seq from outbox where kind = 'dispatch_status' and payload->>'kind' = 'reassert' and payload->>'observedStatus' in ('retro', 'done') and split_part(issue, '-', 1) = '<PROJECT>';
```

Each project rolls back on its own, as the set-backs of [20261120012547_set_back_observed_seq](../20261120012547_set_back_observed_seq.md) do.

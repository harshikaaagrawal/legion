20261120012547_set_back_observed_seq, of dispatch://INFRA-3178, changes no table, runs no statement and touches none of the six, so the block holds over it, and a rollback to a release before it takes the steps of its own section, [Rolling back the release that lets the owning architect's status stand](#rolling-back-the-release-that-lets-the-owning-architects-status-stand).

# Rolling back the release that lets the owning architect's status stand

This release takes the owning architect's `done`, `backlog`, `icebox` or `triage` on a child as it takes a person's move.
A set-back is the status row that writes the daemon's status back over a status that the daemon does not take (`record.ReassertStatusWrite`).
The daemon queues a set-back in these cases.
A session with a claim in the issue's tree writes a status, other than the owning architect's move of a child out of the workflow.
A session with no claim in the tree writes a status on a root that runs or that waits on a person.
The daemon's own hand-over `todo` on a child of a closed tree arrives stale, for example after the root of that tree came back.
In this release each set-back carries `observedSeq`, the Dispatch sequence of the write it undoes.
Before each write, the daemon reads the issue's events after that sequence.
When a later event changed the status and the daemon did not write that event, the row ends and writes nothing.
So a set-back never writes over a move that came after the write it undoes.
Its migration `20261120012547_set_back_observed_seq` changes no table and runs no statement.

**The key `observedSeq` must go before the earlier image is pinned.**
The earlier release decodes an outbox payload strictly (`DisallowUnknownFields` in `record/outbox.go`).
A set-back that carries `observedSeq` fails that decode at every attempt, and the earlier release retries it on its backoff until the roll forward.
Run this with the daemon of the project that rolls back stopped, before its earlier image is pinned, with `<PROJECT>` replaced by the project's key: `project` in its `legion.yaml`, the part of each of its issue keys before the hyphen, such as `LEGION`:

```sql
-- The Dispatch sequence that each set-back of one project carries.
update outbox set payload = payload - 'observedSeq' where kind = 'dispatch_status' and payload ? 'observedSeq' and split_part(issue, '-', 1) = '<PROJECT>';
```

The header of `20261120012547_set_back_observed_seq.up.sql` carries this same block.
The statement removes the key and keeps every other field of the row, its attempts and its time to run.
The earlier release then decodes and runs each set-back of the project.
It writes the daemon's status as that release writes it, with no read of the events after the write it undoes.

**Each project rolls back on its own.**
Several projects' daemons can share one database ([Daemon-launched controller](../kubernetes.md#daemon-launched-controller), step 3), and the outbox is one table for all of them, but each daemon runs only its own project's rows (`DueRows` in `record/store.go`).
So one project can roll back while another stays on this release, and the statement names the project: a daemon left on this release keeps the check on its own set-backs.

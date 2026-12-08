# Rolling back the release that tells the controller of a start that waits for its pod

This release, cybermonklabs/legion#6855, tells the project's controller of a start that waits because the issue's pod was built before the deployment defined the start's role, where nothing ends that wait, in a controller notice of a new kind, `pod-wait-held` ([Pinning a release that drops what a running pod still uses](../../kubernetes.md#pinning-a-release-that-drops-what-a-running-pod-still-uses) and [Idle release](../../kubernetes.md#idle-release) say when).
It adds no migration, no outbox kind and no contract entry: each notice is a `controller_notice` outbox row whose payload's `kind` is `pod-wait-held`.
An earlier release refuses a controller notice of a kind it does not know (`record.DecodeOutboxPayload`, `unknown controller notice kind`), and its runner retries such a row on its backoff for ever.
Run this with the daemon of the project that rolls back stopped, before its earlier image is pinned, with `<PROJECT>` replaced by the project's key: `project` in its `legion.yaml`, the part of each of its issue keys before the hyphen, such as `LEGION`:

```sql
-- The notices to the controller of a start that waits for its pod.
delete from outbox where kind = 'controller_notice' and payload->>'kind' = 'pod-wait-held'
  and split_part(issue, '-', 1) = '<PROJECT>';
```

Each deleted row is a notice the controller never gets: a wait that a start's fence told, or a streak of a held suspension that keeps a waiting pod, which the release of a pod no claim owns told.
Each such start goes on waiting on its row under a release that has the wait (`outbox.awaits_pod_since`); a rollback past that column also runs the way back of `20261201160224_outbox_awaits_pod`.
After the roll forward, the fence tells again each wait whose row the earlier release tried, since that try's words carry no mark that the wait was told, and it tells no wait whose row still carries that mark.

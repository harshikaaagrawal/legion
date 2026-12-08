# Rolling back below the release that ends an issue pod's grown agent

The release that moved an issue pod's default act share to 75, made an issue pod's guard end a role's grown agent and act again after it gave a rise up, and added the guard's and the guest watch's `processes` lines ([The memory guard in an issue pod](../../kubernetes.md#the-memory-guard-in-an-issue-pod)) is the one that carries the daemon API contract entry 20261203014205, `guard-agent-kills` (dispatch://INFRA-7466).
It adds no key and no store migration, so a rollback below it needs no step of its own.

**An issue pod's default act share moves back to 85.**
A `legion.yaml` that sets no `issue_pods.act_percent` gets the earlier release's default, 85, which the earlier daemon hands each launcher at its next hello, and a file that sets the key keeps its value under either release.
To keep 75 across the rollback, set `issue_pods.act_percent: 75`, which the earlier loader reads.
The controller's pod keeps 85 under either release.

**A pod of this release's image ends no agent under an earlier daemon.**
No launch replaces a running issue pod for an image change alone ([Pinning a release that drops what a running pod still uses](../../kubernetes.md#pinning-a-release-that-drops-what-a-running-pod-still-uses)), so the issue pods this release made go on running after the earlier daemon starts.
That daemon's answer to each hello carries no `agentKills`, so each of their guards ends no role's agent and gives such a rise up as before, and its other kills and their reports go on unchanged.
It still writes its `processes` lines and acts again after a give-up, which need nothing of the daemon, at the act share that daemon hands it.

**A pod of an earlier image ignores `agentKills` under this release's daemon.**
An issue pod that an earlier release made runs on under this release's daemon until a launch replaces it.
Its launcher decodes the answer without the member it does not know, so its guard ends no agent, writes no `processes` line and gives a rise up as it did, at the act share this daemon hands it.
Its hello does not say that its guard acts again after a give-up (`actsAfterGiveUp`), so where the file sets no `issue_pods.act_percent` this daemon hands it 85 rather than 75: such a guard reads nothing after a give-up while the reading stays at or above the mark, and at 75 a busy pod rests there.
Where the file sets the key, it gets the file's value, as every issue pod launcher does.

**Nothing in the database needs a statement.**
The note of an agent's end is a `role_message` outbox row (`record.RoleMessage`), a kind the release before it decodes, so a note still queued at the rollback is delivered as any other role message.
A launcher sends a `guard-agent` report only on a connection whose answer carried `agentKills`, so no earlier daemon receives one.

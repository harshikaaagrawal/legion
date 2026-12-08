# Rolling out and rolling back the release whose status writes name their reading

This release writes each status that `set_status`, `release_children` and `rerun_child` write for a caller at the Dispatch sequence of the reading that the status was decided on (daemon API contract entry 20261129202346, status-writes-name-their-reading).
So Dispatch refuses a write over a change it recorded after that reading, such as a person's move, and the route answers `409 ISSUE_CHANGED` and writes nothing.
The status route, `POST /legion/v1/issues/status`, takes a new member, `expectedSequence`, the `last_seq` of the caller's reading, and refuses a request without it, or with one below 1, with `400 MISSING_FIELD` (`expectedSequence is required`).
All three routes refuse an issue of another Dispatch project with `403 ISSUE_OF_ANOTHER_PROJECT` before any Dispatch read or write and any write of the daemon's record, and a release that names one such child writes none of its wave.
The release adds no store migration, no outbox kind or payload key, and no `legion.yaml` key.

**The daemon, the plugin and the worker image pair on this entry.**
An earlier daemon refuses `expectedSequence`, a member it does not read, since it decodes the request body strictly.
An earlier `pi-legion` sends no `expectedSequence`, which this daemon refuses as above.
The boot and image gates hold the daemon-launched controller and every role to the pair, as for every entry ([Contract discipline](../../kubernetes.md#contract-discipline)).

**An operator-launched controller needs this release's `pi-legion` before it can write a status.**
Under `controller: operator`, the daemon refuses to mint a grant for a controller whose registration recorded another plugin contract than its own: it answers `409 STALE_PLUGIN_CONTRACT`, with the remedy `run legion controller start from the release built with this daemon` (`refuseIfStaleController` in `internal/api/controller.go`).
Every `set_status` mints its grant first, so the controller that ran before the upgrade writes no status, and none of its other operations that mint a grant runs either.
Its `read_state`, which mints no grant, still answers.
The daemon relaunches no controller of this kind.
So once the daemon runs this release, stop `legion controller start` and run it again with this release's `legion` and `pi-legion` installed.

**The operator's `legion issue status` takes `--sequence`.**
This release's `legion issue status <KEY> <status> --sequence <last_seq> --operator-token-file <file>` requires `--sequence`, the issue's `last_seq` in Dispatch (`dispatch api --path /api/v1/issues/<KEY> | jq .last_seq`), and exits 2 without it.
An earlier `legion` sends no `expectedSequence`, and this daemon refuses it with `400 MISSING_FIELD`.
This release's `legion` sends one, and an earlier daemon refuses it.
So run the `legion` of the daemon's own release.

**To roll back, re-pin the earlier daemon with its own plugin and worker image.**
No statement runs on the database, because this release writes nothing there that the earlier release cannot read.
Run that release's `legion controller start` and its `legion issue status`, with no `--sequence`, against the earlier daemon.

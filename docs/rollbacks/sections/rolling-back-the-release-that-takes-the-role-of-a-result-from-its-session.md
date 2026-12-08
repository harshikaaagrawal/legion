# Rolling back the release that takes the role of a result from its session

From this Dispatch release, a result's stored role is the role that the recording session holds on the recording issue, as the daemon last published it (`issue_role_holders`, [Rolling back the release that publishes each issue's role sessions to Dispatch](../20261116165926_role_holders_publish.md#rolling-back-the-release-that-publishes-each-issues-role-sessions-to-dispatch)), and never the role that the request names (dispatch://INFRA-3994).
A session or a person that holds no role of the issue records its result with no role, the empty string.
Its migration `20261128161114_check_results_no_role` widens the role check of `check_results` to take the empty string, `not valid`, so it reads no stored row and rewrites none.

**Deploy it after the daemon publishes.**
Deploy this Dispatch release only after `GET /api/v1/issues/<KEY>/role-holders` on each running Legion issue lists the session of each running role.
Before that, each Legion role session records its results with no role, and the answer of each write tells it so.
A session whose role changed waits for the daemon's next publication to land, and in that time Dispatch takes the role from the set it holds: a new session records with no role, and the session of an ended claim keeps its role ("The session of an ended claim keeps its role for a time", in [Rolling back the release that publishes each issue's role sessions to Dispatch](../20261116165926_role_holders_publish.md#rolling-back-the-release-that-publishes-each-issues-role-sessions-to-dispatch)).

**A named role is counted.**
Callers still send a role until the plugins drop `--role`.
Dispatch stores none of them and refuses none, and counts each write that names one in `envoy_dispatch_result_roles_named_total` on `/metrics`, labelled `held="yes"` or `held="no"`, and logs it as `dispatch: a result write named its role`.
A later release refuses a body that names a role once the counter rises nowhere and the logs hold no such line for 72 hours; a restart sets the counter back to 0, so the log line is the read that spans restarts.

**Rolling back.**
Dispatch goes back to the earlier build with no statement.
The widened check stays, and the earlier build never writes the empty role.
The rows with the empty role stay: the earlier build prints such a result as `recorded by .` and a standing pass of it as `from `, a fault of the display alone.
While the earlier build serves, the role each request names is stored again, as before this release.
Do not put the narrower check back: it refuses each row with the empty role.

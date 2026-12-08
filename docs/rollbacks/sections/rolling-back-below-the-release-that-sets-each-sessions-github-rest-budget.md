# Rolling back below the release that sets each session's GitHub REST budget

The release with daemon API contract entry `20261205030037_gh-session-rest-budget` adds `github_session_rest_budget` to `legion.yaml`.
Remove that key before starting an earlier daemon, since the earlier loader refuses a key it does not know.
This setting adds no store migration and changes no HTTP request or answer.
A newer worker launched by an earlier daemon receives no `LEGION_GH_SESSION_REST_BUDGET` and uses its built-in default of 1,500.

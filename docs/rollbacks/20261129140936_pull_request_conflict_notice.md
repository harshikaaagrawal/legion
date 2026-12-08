20261129140936_pull_request_conflict_notice adds `pull_requests.conflict_notice`, null on existing rows.
The phase entry block does not touch the column.
To return to a release before the notice, run this migration's way back first with every daemon stopped.
It removes the queued notices the earlier daemon cannot decode, drops the column and deletes the version row.

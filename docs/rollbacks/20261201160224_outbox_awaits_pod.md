20261201160224_outbox_awaits_pod adds `outbox.awaits_pod_since`, null on existing rows.
The phase entry block does not touch the column.
To return to a release before the column, run this migration's way back first with every daemon stopped.
It drops the column and deletes the version row, and deletes no row: a start that waited for its pod is then a start on its retry backoff, as the release before reads every start.

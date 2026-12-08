20261130100000_stacked_check_waits, of dispatch://INFRA-5581, adds `pull_requests.merged_at`, `pull_requests.stacked_check_base` and `pull_requests.stacked_check_after`, null or empty on existing rows, with the check `pull_requests_stacked_check_shape` and the index `pull_requests_stacked_check_wait`.
The phase entry block does not touch them, and the earlier release names none of them in a statement.
To return to a release before it, run this migration's way back first with every daemon stopped.
It deletes unsent `pr-merged-into-base` notices that the earlier release cannot decode.
It also drops the three columns, the check and the index and deletes the version row.
It keeps every production check already opened, but a closed stacked issue whose check still waited gets none.

20261124022547_plan_tasks_parent_ref adds `plan_tasks.parent_ref` and touches none of the six.
So the block holds over it and leaves the column standing, which the earlier release names in no statement.
A rollback past 20261117034837_issue_plans drops the column with its table.
That migration's way back deletes this migration's version row too ([Rolling back the release whose owner's plan picks the steps](20261117034837_issue_plans.md#rolling-back-the-release-whose-owners-plan-picks-the-steps)).

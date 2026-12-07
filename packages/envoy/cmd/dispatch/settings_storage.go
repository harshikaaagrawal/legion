package main

var _ = declareSettingGroup(settingGroup{
	Order: 10,
	Settings: []setting{
		{Name: "DATABASE_URL", Required: "yes",
			Description: "Postgres connection string. The server migrates the database before serving; `backfill-block-ids`, `backfill-anchor-blocks`, `backfill-graph-store`, `rebuild-refs`, `redeliver-webhooks`, `census`, `versions`, `backfill-files`, `keyword-versions-restore`, `stored-order`, `delivery-audit`, `project-owner` and `merge-window-tail` read it too. A `pool_max_conns` parameter is refused, and so is a URL holding an `@` after its user name and password, by the variable's name alone: write each `@` in a password, a user name or a query value as `%40`, and a `/` in a password as `%2F`; a database name holding an `@` is refused however it is written."},
		{Name: "DISPATCH_FILE_STORE_BUCKET", Required: "no",
			Description: "Bucket uploaded files (images, attachments) are stored in, keyed by their SHA-256. `gs://<bucket>` is a Google Cloud Storage bucket, reached with Application Default Credentials (on GKE the pod's Workload Identity principal), which needs `storage.objects.create` and `storage.objects.get` on it and nothing more; any other value is an S3 bucket's name, and the AWS SDK finds its region and credentials itself (`AWS_*`, the shared config files, the task role). `backfill-files` reads it too and opens the same store. Unset, every upload's bytes stay in Postgres, as before the bucket existed."},
	},
})

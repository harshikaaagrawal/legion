package main

import "testing"

var _ = declareSettingReaderCases(map[string]func(t *testing.T){
	"DISPATCH_MERGE_WINDOW_REPOS":      TestMergeWindowRepositoriesSetting,
	"DISPATCH_MERGE_WINDOW_WORKER_URL": TestMergeWindowWorkerURLSetting,
	"DISPATCH_MERGE_WINDOW_QUEUE_CAPS": TestMergeWindowQueueCapsSetting,
	"DISPATCH_CLOSE_PULL_REQUESTS":     TestTheCloseSettingIsOffUnlessOn,
})

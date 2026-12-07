package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

var _ = declareSettingReaderCases(map[string]func(t *testing.T){
	"DATABASE_URL": func(t *testing.T) {
		if boot := resolveWith(t, map[string]string{"DATABASE_URL": " postgres://from-the-table "}); boot.DatabaseURL != "postgres://from-the-table" {
			t.Errorf("DatabaseURL = %q", boot.DatabaseURL)
		}
		refusedWith(t, map[string]string{"DATABASE_URL": ""}, "DATABASE_URL")
		var stdout, stderr bytes.Buffer
		unreachable := map[string]string{"DATABASE_URL": "postgres://nobody@127.0.0.1:1/none?sslmode=disable&connect_timeout=1"}
		if code := runSubcommand(context.Background(), []string{"census"}, envGetter(unreachable), &stdout, &stderr); code != 2 || !strings.Contains(stderr.String(), "census: connect") {
			t.Errorf("census with an unreachable DATABASE_URL: exit %d, stderr %q, want a connect failure", code, stderr.String())
		}
	},
	"DISPATCH_FILE_STORE_BUCKET": func(t *testing.T) {
		if boot := resolveWith(t, map[string]string{"DISPATCH_FILE_STORE_BUCKET": " example-files-bucket "}); boot.FileStoreBucket != "example-files-bucket" {
			t.Errorf("FileStoreBucket = %q, want the trimmed bucket name", boot.FileStoreBucket)
		}
		// Unset, the store is a nil interface: every upload keeps its bytes in Postgres.
		if store, err := openFileStore(context.Background(), resolveWith(t, map[string]string{"DISPATCH_FILE_STORE_BUCKET": ""})); err != nil || store != nil {
			t.Errorf("openFileStore with no bucket = %v, %v, want nil, nil", store, err)
		}
		// gs:// is read by files.Open, the one place the server and backfill-files choose their
		// store: a value that names no Cloud Storage bucket refuses the boot, with no store.
		if store, err := openFileStore(context.Background(), resolveWith(t, map[string]string{"DISPATCH_FILE_STORE_BUCKET": "gs://Example_Files"})); err == nil || store != nil || !strings.Contains(err.Error(), "not a Cloud Storage bucket name") {
			t.Errorf("openFileStore with gs://Example_Files = %v, %v, want nil and a refusal of the bucket name", store, err)
		}
		// backfill-files reads it too, trimmed, and refuses to run without it before it opens the
		// database.
		var stdout, stderr bytes.Buffer
		if code := runSubcommand(context.Background(), []string{"backfill-files"}, envGetter(map[string]string{"DISPATCH_FILE_STORE_BUCKET": " "}), &stdout, &stderr); code != 1 || !strings.Contains(stdout.String()+stderr.String(), "DISPATCH_FILE_STORE_BUCKET") {
			t.Errorf("backfill-files with no bucket: exit %d, output %q, want a refusal naming DISPATCH_FILE_STORE_BUCKET", code, stdout.String()+stderr.String())
		}
	},
})

package store

import (
	"context"
	"testing"
	"time"
)

// mergeWindowWatchedAtVersion adds merge_window_passes.watched_at, when the merge window's
// evaluator began reading each repository, which every evaluator replica reads.
const mergeWindowWatchedAtVersion = 20261205120502

// TestMigrationAddsMergeWindowWatchedAt runs the shipped files: a pass row stored before the
// migration takes the migration's time as its watched_at; the release before's statements, which
// name none of it, still insert, update and read a row, an insert of theirs gets the insert's
// time from the default, and their writes leave a stored row's watched_at as it was.
func TestMigrationAddsMergeWindowWatchedAt(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openMigratedTestStore(t, mergeWindowWatchedAtVersion-1)
	if _, err := store.Pool.Exec(ctx, `insert into merge_window_passes (repo, completed) values ('acme/old', 'input')`); err != nil {
		t.Fatalf("seed a pass row: %v", err)
	}
	migrated := time.Now()
	if err := store.migrate(ctx, migrationsThrough(t, mergeWindowWatchedAtVersion)); err != nil {
		t.Fatalf("migrate to %d: %v", mergeWindowWatchedAtVersion, err)
	}
	watchedAt := func(repo string) time.Time {
		t.Helper()
		var at time.Time
		if err := store.Pool.QueryRow(ctx, `select watched_at from merge_window_passes where repo = $1`, repo).Scan(&at); err != nil {
			t.Fatalf("read %s's watched_at: %v", repo, err)
		}
		return at
	}
	old := watchedAt("acme/old")
	if old.Before(migrated.Add(-time.Second)) || old.After(time.Now().Add(time.Second)) {
		t.Errorf("the row stored before the migration has watched_at %v, want the migration's time, about %v", old, migrated)
	}

	// The release before's own statements (mergewindow, evaluator.go and evaluator_state.go).
	inserted := time.Now()
	if _, err := store.Pool.Exec(ctx, `insert into merge_window_passes (repo, pending) values ('acme/new', 'input')
		on conflict (repo) do update set completed = '', pending = excluded.pending, retry_at = null,
		failures = case when merge_window_passes.pending = excluded.pending then merge_window_passes.failures else 0 end`); err != nil {
		t.Fatalf("the release before's insert: %v", err)
	}
	if at := watchedAt("acme/new"); at.Before(inserted.Add(-time.Second)) {
		t.Errorf("the release before's insert has watched_at %v, want the insert's time, about %v", at, inserted)
	}
	for _, statement := range []string{
		`update merge_window_passes set completed = 'done', pending = '', retry_at = null, failures = 0 where repo = 'acme/old'`,
		`update merge_window_passes set retry_at = now(), failures = least(failures + 1, 8) where repo = 'acme/old'`,
		`insert into merge_window_passes (repo, pending) values ('acme/old', 'next') on conflict (repo) do update set pending = excluded.pending`,
	} {
		if _, err := store.Pool.Exec(ctx, statement); err != nil {
			t.Fatalf("the release before's write %q: %v", statement, err)
		}
	}
	var completed, pending string
	if err := store.Pool.QueryRow(ctx, `select completed, pending from merge_window_passes where repo = 'acme/old'`).Scan(&completed, &pending); err != nil || completed != "done" || pending != "next" {
		t.Fatalf("the release before's read: completed %q pending %q (%v), want done and next", completed, pending, err)
	}
	if kept := watchedAt("acme/old"); !kept.Equal(old) {
		t.Errorf("acme/old's watched_at after the release before's writes is %v, want %v, the migration's time", kept, old)
	}
}

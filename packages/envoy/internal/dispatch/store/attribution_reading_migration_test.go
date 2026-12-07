package store

import (
	"context"
	"slices"
	"testing"
)

// attributionReadingVersion is the migration that reads the keys of a pull request from its
// stored texts (attribution_keys), in the trigger pull_request_texts_keys, and names the reading
// (attribution_reading).
const attributionReadingVersion = 20261130131127

// TestTheTextsTriggerReadsTheKeysFromTheTexts: from attributionReadingVersion on, an insert and an
// update of a texts row each set its six key lists from the row's own texts, whatever the writer
// sends, and its reading to attribution_reading(). The title, the branch (in any case), a
// `Dispatch:` trailer of the body and one of a commit message below its subject, and a GitHub
// issue the body cites by URL or by #n each give a key. A commit subject that starts with
// `dispatch:` is no trailer, and an issue path on another host cites nothing.
func TestTheTextsTriggerReadsTheKeysFromTheTexts(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openMigratedTestStore(t, attributionReadingVersion)
	if _, err := store.Pool.Exec(ctx, `
		insert into pull_request_heads (repo, number, head_sha, head_ref, state)
		values ('acme/widgets', 7, 'aaaa', 'legion/acme-2-fix', 'open');
		insert into pull_request_texts (repo, number, head_sha, head_ref, head_repo, base_ref, title, body,
			commit_messages, title_keys, cited_issues)
		values ('acme/widgets', 7, 'aaaa', 'legion/acme-2-fix', 'acme/widgets', 'main', 'ACME-1: fix the widget',
			E'Fixes https://github.com/Acme/Widgets/issues/44 and #45, not https://gitlab.com/acme/widgets/issues/46.\n\nDispatch: ACME-3',
			array[E'ACME-4 the change\n\nDispatch: ACME-5', 'dispatch: ACME-6 in a subject'],
			'{OTHER-9}', '{https://github.com/acme/old/issues/1}');
	`); err != nil {
		t.Fatalf("store a head and its texts: %v", err)
	}
	want := map[string][]string{
		"title_keys":          {"ACME-1", "ACME-3"},
		"cited_issues":        {"https://github.com/acme/widgets/issues/44", "https://github.com/acme/widgets/issues/45"},
		"branch_keys":         {"ACME-2"},
		"commit_keys":         {"ACME-4", "ACME-5", "ACME-6"},
		"body_trailer_keys":   {"ACME-3"},
		"commit_trailer_keys": {"ACME-5"},
	}
	check := func(after string) {
		t.Helper()
		var lists [6][]string
		var current bool
		var reading string
		if err := store.Pool.QueryRow(ctx, `
			select title_keys, cited_issues, branch_keys, commit_keys, body_trailer_keys, commit_trailer_keys,
				reading = attribution_reading(), reading
			from pull_request_texts where repo = 'acme/widgets' and number = 7
		`).Scan(&lists[0], &lists[1], &lists[2], &lists[3], &lists[4], &lists[5], &current, &reading); err != nil {
			t.Fatalf("read the texts row after the %s: %v", after, err)
		}
		for i, column := range []string{"title_keys", "cited_issues", "branch_keys", "commit_keys", "body_trailer_keys", "commit_trailer_keys"} {
			if !slices.Equal(lists[i], want[column]) {
				t.Errorf("after the %s, %s = %v, want %v", after, column, lists[i], want[column])
			}
		}
		if !current || len(reading) != 32 {
			t.Errorf("after the %s, reading = %q, attribution_reading() matches: %v; want its 32-digit md5", after, reading, current)
		}
	}
	check("insert")

	// A write of cited_issues alone does not hold: the trigger reads the list from the body again.
	if _, err := store.Pool.Exec(ctx, `
		update pull_request_texts set cited_issues = '{https://github.com/acme/old/issues/1}', reading = ''
		where repo = 'acme/widgets' and number = 7
	`); err != nil {
		t.Fatalf("write cited_issues: %v", err)
	}
	check("update")
}

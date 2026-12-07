package intake

import (
	"reflect"
	"testing"
	"time"
)

// A merge carries when GitHub merged the pull request, the merged_at the listener sends from
// GitHub's webhook, so a later merge of the issue can be told from an earlier one. An observation
// that carries none, or one that does not parse, leaves it zero: no reader invents a time.
func TestAMergeCarriesWhenGitHubMergedIt(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		extra map[string]any
		want  time.Time
	}{
		{name: "GitHub's merged_at", extra: map[string]any{"merged_at": "2026-11-25T08:00:00Z"}, want: time.Date(2026, 11, 25, 8, 0, 0, 0, time.UTC)},
		{name: "none"},
		{name: "one that does not parse", extra: map[string]any{"merged_at": "yesterday"}},
	} {
		fields := map[string]any{"kind": "pr", "action": "closed", "number": "42", "head_ref": "legion/LEGION-208", "head_repo": "sjawhar/legion",
			"head_sha": "head-2", "base_ref": "main", "merged": "true", "merge_commit_sha": "merge-1"}
		for key, value := range tc.extra {
			fields[key] = value
		}
		decoded, err := decodeMessage("notifications.github.sjawhar.legion.pr.42", "CAPTURE", capturedRepositories,
			githubEventEnvelope(t, "merged-"+tc.name, fields), nil)
		want := PullRequestMerged{Repo: "sjawhar/legion", Number: 42, MergeSHA: "merge-1", HeadSHA: "head-2", Base: "main", MergedAt: tc.want}
		if err != nil || !reflect.DeepEqual(decoded.Fact, want) {
			t.Errorf("a merge with %s decoded to %#v (%v), want %#v", tc.name, decoded.Fact, err, want)
		}
	}
}

func TestDecodeMergedCarriesItsBase(t *testing.T) {
	t.Parallel()
	const base = "legion/ACME-0"
	const mergedAt = "2026-11-30T10:00:00Z"
	decoded, err := decodeMessage("notifications.github.sjawhar.legion.pr.42", "CAPTURE", capturedRepositories,
		githubEventEnvelope(t, "stacked-merge", map[string]any{
			"kind": "pr", "action": "closed", "number": "42", "merged": "true",
			"head_ref": "legion/ACME-1", "head_repo": "sjawhar/legion", "head_sha": "head-1", "base_ref": base, "merge_commit_sha": "merge-1",
			"merged_at": mergedAt, "updated_at": "2026-11-30T10:05:00Z",
		}), nil)
	if err != nil {
		t.Fatal(err)
	}
	merged, ok := decoded.Fact.(PullRequestMerged)
	if !ok {
		t.Fatalf("decoded fact is %T, want PullRequestMerged", decoded.Fact)
	}
	if merged.Base != base {
		t.Fatalf("merged base = %q, want %q", merged.Base, base)
	}
	if got := merged.MergedAt.Format(time.RFC3339); got != mergedAt {
		t.Fatalf("merged time = %q, want %q", got, mergedAt)
	}
}

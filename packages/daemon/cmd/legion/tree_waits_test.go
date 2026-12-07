package main

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/testexec"
)

func TestTreeWaits(t *testing.T) {
	t.Parallel()
	binary := buildLegion(t)
	const note = "dispatch://EX-2/comment/ace2045a-ae93-4318-ae9a-e76a567631a1"
	const head = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	for _, row := range []struct {
		name, deps, mergeable, apps, status, want, evidence, pr string
	}{
		{"blocked", `["EX-3"]`, "true", "41", "queued", "recorded_prerequisites_open", "dispatch://EX-3", ""},
		{"conflict", `[]`, "false", "41", "queued", "confirmed_merge_conflict", "https://github.com/example/project/pull/7", "https://github.com/example/project/pull/7"},
		{"required", `[]`, "true", "41", "queued", "required_check_pending", "https://github.com/example/project/actions/runs/5/job/6", "https://github.com/example/project/pull/7"},
		{"waiting", `[]`, "true", "41", "waiting", "required_check_pending", "", "https://github.com/example/project/pull/7"},
		{"requested", `[]`, "true", "41", "requested", "required_check_pending", "", "https://github.com/example/project/pull/7"},
		{"wrong-app", `[]`, "true", "42", "queued", "unknown", "", "https://github.com/example/project/pull/7"},
		{"unread-prerequisite", `["EX-4"]`, "false", "41", "queued", "unknown", "", "https://github.com/example/project/pull/7"},
		{"ambiguous", `[]`, "true", "41", "queued", "unknown", "", "https://github.com/example/project/pull/7"},
		{"no-selection", `[]`, "true", "41", "queued", "unknown", "", ""},
		{"unrelated-pr", `[]`, "false", "41", "queued", "unknown", "https://github.com/example/project/pull/9", "https://github.com/example/project/pull/9"},
		{"explicit-issue-link", `[]`, "false", "41", "queued", "confirmed_merge_conflict", "https://github.com/example/project/pull/10", "https://github.com/example/project/pull/10"},
	} {
		t.Run(row.name, func(t *testing.T) {
			dir := t.TempDir()
			extra := ""
			total := "1"
			if row.name == "ambiguous" {
				total = "2"
				extra = `,{"id":5,"name":"build","head_sha":"` + head + `","status":"completed","app":{"id":41}}`
			}
			clients := map[string]string{
				"dispatch": `#!/bin/sh
[ "$1" = api ] && [ "$2" = --path ] && [ "$#" = 3 ] || exit 3
case "$3" in
  /api/v1/issues/EX-1) echo '{"key":"EX-1","parent":null}' ;;
  /api/v1/issues/EX-2) echo '{"key":"EX-2","parent":"EX-1","title":"Deliver a result","status":"in_progress","blocked_by":` + row.deps + `,"resolved_repo":"example/project","external_links":[{"url":"https://github.com/example/project/pull/10"}],"pull_request":{"repo":"example/project","number":8}}' ;;
  /api/v1/issues/EX-3) echo '{"key":"EX-3","status":"testing"}' ;;
  /api/v1/comments/ace2045a-ae93-4318-ae9a-e76a567631a1) echo '{"comment":{"id":"ace2045a-ae93-4318-ae9a-e76a567631a1","issue_key":"EX-2","body":"Deliver a result","deleted_at":null}}' ;;
  *) exit 1 ;;
esac
`,
				"gh": `#!/bin/sh
[ "$1" = api ] && [ "$2" = --method ] && [ "$3" = GET ] && [ -n "$LEGION_GH_DEADLINE" ] || exit 3
printf '%s\n' "$4" >> github-reads
case "$4" in
  repos/example/project/pulls/7) echo '{"number":7,"state":"open","merged":false,"html_url":"https://github.com/example/project/pull/7","head":{"sha":"` + head + `","ref":"legion/EX-2.delivery","repo":{"full_name":"example/project"}},"base":{"ref":"main","repo":{"full_name":"example/project"}},"mergeable":` + row.mergeable + `,"mergeable_state":"dirty"}' ;;
  repos/example/project/pulls/8) echo '{"number":8,"state":"open","merged":false,"html_url":"https://github.com/example/project/pull/8","head":{"sha":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},"mergeable":false,"mergeable_state":"dirty"}' ;;
  repos/example/project/pulls/9) echo '{"number":9,"state":"open","merged":false,"html_url":"https://github.com/example/project/pull/9","head":{"sha":"` + head + `","ref":"legion/EX-20","repo":{"full_name":"example/project"}},"mergeable":false,"mergeable_state":"dirty"}' ;;
  repos/example/project/pulls/10) echo '{"number":10,"state":"open","merged":false,"html_url":"https://github.com/example/project/pull/10","head":{"sha":"` + head + `","ref":"fix/delivery"},"mergeable":false,"mergeable_state":"dirty"}' ;;
  repos/example/project/rules/branches/main\?*) echo '[[{"type":"required_status_checks","parameters":{"required_status_checks":[{"context":"build","integration_id":41}]}}]]' ;;
  repos/example/project/commits/` + head + `/check-runs\?*) echo '[{"total_count":` + total + `,"check_runs":[{"id":4,"name":"build","head_sha":"` + head + `","status":"` + row.status + `","app":{"id":` + row.apps + `},"html_url":"https://github.com/example/project/actions/runs/5/job/6"}` + extra + `]}]' ;;
  *) exit 1 ;;
esac
`,
			}
			for name, script := range clients {
				if err := testexec.WriteFile(filepath.Join(dir, name), []byte(script), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			args := []string{"tree-waits", "EX-1", "EX-2", note}
			if row.pr != "" {
				args = append(args, "--pr", row.pr)
			}
			cmd := exec.Command(binary, args...)
			cmd.Dir = dir
			cmd.Env = []string{"PATH=" + dir, "HOME=" + dir}
			out, err := cmd.Output()
			if err != nil {
				t.Fatalf("tree-waits: %v\n%s", err, stderrOf(err))
			}
			var report struct {
				Wait struct {
					State   string
					Sources []string
				}
			}
			if err := json.Unmarshal(out, &report); err != nil {
				t.Fatalf("decode output: %v\n%s", err, out)
			}
			if report.Wait.State != row.want || row.evidence != "" && !strings.Contains(strings.Join(report.Wait.Sources, "\n"), row.evidence) {
				t.Fatalf("want %s with %q, got %s", row.want, row.evidence, out)
			}
			if row.pr == "" {
				if _, err := os.Stat(filepath.Join(dir, "github-reads")); !os.IsNotExist(err) {
					t.Fatalf("without --pr the command must not read GitHub; stat error: %v", err)
				}
			}
		})
	}
}

func TestTreeWaitsScope(t *testing.T) {
	t.Parallel()
	binary := buildLegion(t)
	const id = "ace2045a-ae93-4318-ae9a-e76a567631a1"
	const ref = "dispatch://EX-2/comment/" + id
	for _, row := range []struct {
		name, reference, parent, noteIssue, deleted, membership, relation string
	}{
		{"comparison", ref, `"EX-1"`, "EX-2", "null", "verified", "downstream"},
		{"outside-tree", ref, "null", "EX-2", "null", "outside_tree", ""},
		{"deleted-result", ref, `"EX-1"`, "EX-2", `"2026-01-01T00:00:00Z"`, "verified", ""},
		{"wrong-result-issue", ref, `"EX-1"`, "EX-9", "null", "verified", ""},
		{"invalid-reference", "dispatch://EX-9/comment/" + id, `"EX-1"`, "EX-2", "null", "", ""},
	} {
		t.Run(row.name, func(t *testing.T) {
			dir := t.TempDir()
			client := `#!/bin/sh
printf '%s\n' "$3" >> reads
case "$3" in
  /api/v1/issues/EX-1) echo '{"key":"EX-1","parent":null}' ;;
  /api/v1/issues/EX-2) echo '{"key":"EX-2","parent":` + row.parent + `,"status":"in_progress","blocked_by":[]}' ;;
  /api/v1/issues/EX-3) echo '{"key":"EX-3","parent":"EX-1","status":"todo","blocked_by":["EX-2"]}' ;;
  /api/v1/comments/` + id + `) echo '{"comment":{"id":"` + id + `","issue_key":"` + row.noteIssue + `","body":"Deliver a result","deleted_at":` + row.deleted + `}}' ;;
  *) exit 1 ;;
esac
`
			if err := testexec.WriteFile(filepath.Join(dir, "dispatch"), []byte(client), 0o700); err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command(binary, "tree-waits", "EX-1", "EX-2", row.reference, "--compare", "EX-3")
			cmd.Dir = dir
			cmd.Env = []string{"PATH=" + dir, "HOME=" + dir}
			out, err := cmd.Output()
			if row.membership == "" {
				exit, ok := err.(*exec.ExitError)
				if !ok || exit.ExitCode() != 2 {
					t.Fatalf("want reference usage error, got %v: %s", err, stderrOf(err))
				}
				if _, err := os.Stat(filepath.Join(dir, "reads")); !os.IsNotExist(err) {
					t.Fatalf("invalid reference must not read sources; stat error: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("tree-waits: %v\n%s", err, stderrOf(err))
			}
			var report treeWaitReport
			if err := json.Unmarshal(out, &report); err != nil {
				t.Fatal(err)
			}
			if report.Membership != row.membership || report.Wait.State != "unknown" {
				t.Fatalf("want membership %s with unknown wait, got %s", row.membership, out)
			}
			if row.relation != "" {
				if report.Comparison == nil || report.Comparison.Relation != row.relation {
					t.Fatalf("want comparison %s, got %s", row.relation, out)
				}
			} else if report.Comparison != nil || report.Sources["result"].State == "read" {
				t.Fatalf("unverified result cannot support a comparison, got %s", out)
			}
		})
	}
}

func TestParseTreePullManagedUser(t *testing.T) {
	t.Parallel()
	pr := parseTreePull("https://github.com/mona-cat_octo/r/pull/1")
	if pr == nil || pr.repo.String() != "mona-cat_octo/r" || pr.number != 1 {
		t.Fatalf("want pull request 1 in mona-cat_octo/r, got %+v", pr)
	}
	for _, url := range []string{
		"https://github.com/mona-cat_octo/r.git/pull/1",
		"https://github.com/mona-cat_octo/../pull/1",
		"https://github.com/mona-cat_octo/r/pull/0",
	} {
		if pr := parseTreePull(url); pr != nil {
			t.Errorf("accepted invalid pull request URL %q", url)
		}
	}
}

func TestTreeWaitsMembershipLimit(t *testing.T) {
	t.Parallel()
	q := treeWaitQuery{issues: make(map[string]*treeIssue)}
	for n := 1; n <= 13; n++ {
		key := fmt.Sprintf("EX-%d", n)
		q.issues[key] = &treeIssue{Key: key, Parent: json.RawMessage(fmt.Sprintf(`"EX-%d"`, n+1))}
	}
	report := q.report("EX-13", "EX-1", "", "", "", "", nil)
	if report.Membership != "unknown" || report.Wait.State != "unknown" || !strings.Contains(report.Wait.Reason, "12") {
		t.Fatalf("want unknown with the 12-record limit, got %s: %+v", report.Membership, report.Wait)
	}
	if state, reason := q.membership("EX-12", "EX-1"); state != "verified" || reason != "" {
		t.Fatalf("want root at the 12th record to verify, got %s: %q", state, reason)
	}
}

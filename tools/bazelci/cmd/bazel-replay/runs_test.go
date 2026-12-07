package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestRunsReadTheCapturedPages(t *testing.T) {
	// runs-merge_group.json is two pages (per_page=5) one after the other, as gh api --paginate
	// prints them.
	mg, err := ReadRunFiles([]string{filepath.Join(replayData, "runs-merge_group.json")})
	if err != nil {
		t.Fatal(err)
	}
	if len(mg) != 8 {
		t.Fatalf("%d merge-group builds, want 8 over two pages", len(mg))
	}
	var cancelled int
	for _, r := range mg {
		if r.Event != eventMergeGroup || r.Fork || r.Status != "completed" || r.Attempt != 1 {
			t.Errorf("run %d: %+v", r.ID, r)
		}
		if r.Cancelled() {
			cancelled++
		}
	}
	if cancelled != 2 {
		t.Errorf("%d cancelled builds, want 2", cancelled)
	}
	i := slices.IndexFunc(mg, func(r Run) bool { return r.ID == buildPR6713 })
	r := mg[i]
	if r.PR != 6713 || r.BaseSHA != "0d51350de0ac78891abaf81b031eafd95655e418" || r.HeadSHA != "d98e25a03d5094697ebb8242b1763dbf9e425d91" ||
		!r.Start.Equal(time.Date(2026, 12, 4, 14, 12, 52, 0, time.UTC)) || !r.End.Equal(time.Date(2026, 12, 4, 15, 13, 48, 0, time.UTC)) {
		t.Errorf("build of #6713: %+v", r)
	}

	pr, err := ReadRunFiles([]string{filepath.Join(replayData, "runs-pull_request.json")})
	if err != nil {
		t.Fatal(err)
	}
	var numbers []int
	for _, r := range pr {
		if r.Event != eventPullRequest || r.Fork || r.BaseSHA != "" {
			t.Errorf("run %d: %+v", r.ID, r)
		}
		numbers = append(numbers, r.PR)
	}
	// GitHub gives no pull_requests for two of them; their trees need no number.
	if !slices.Equal(numbers, []int{6138, 7102, 6922, 0, 0}) {
		t.Errorf("pull requests %v", numbers)
	}

	kept, other, open, outside := selectRuns(append(pr, mg...), time.Date(2026, 12, 4, 14, 1, 0, 0, time.UTC), time.Date(2026, 12, 4, 15, 0, 0, 0, time.UTC))
	if len(kept) != 11 || other != 0 || open != 0 || outside != 2 {
		t.Errorf("kept %d, dropped %d %d %d; want 11 kept and the 2 that started outside the window dropped", len(kept), other, open, outside)
	}
	if !slices.IsSortedFunc(kept, func(a, b Run) int { return a.Start.Compare(b.Start) }) {
		t.Error("the kept runs are not in start order")
	}

	for _, bad := range []string{`{"workflow_runs": []}`, `{"total_count": 1, "workflow_runs": [{"id": 1, "event": "merge_group", "head_branch": "main"}]}`} {
		if _, err := ReadRunPages(strings.NewReader(bad)); err == nil {
			t.Errorf("%s is read", bad)
		}
	}
}

func TestTimesReadTheCapturedBuildEvents(t *testing.T) {
	// Each native invocation directory uses <configuration>-<ordinal>. These captured streams keep
	// their separate profiles, even where cold and remote-hit ran the same Bazel label.
	dir := t.TempDir()
	var groups []Group
	for _, shape := range []string{"cold", "sharded", "flaky", "remote-hit"} {
		data, err := os.ReadFile(capturedFile(shape, "bep.json"))
		if err != nil {
			t.Fatal(err)
		}
		sub := filepath.Join(dir, shape+"-0000")
		if err := os.MkdirAll(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sub, "bep.json"), data, 0o644); err != nil {
			t.Fatal(err)
		}
		groups = append(groups, Group{Configuration: shape, Command: "test"})
	}
	jobs := []Job{{Arch: archX86, Groups: groups}}
	times, sizes, logs, read, err := ReadResults(dir, jobs)
	if err != nil {
		t.Fatal(err)
	}
	if read.Streams != 4 || len(read.Unused) != 0 || read.Manifests != 0 || read.Logs != 0 || read.Several != 0 || len(sizes) != 0 || len(logs.spawns) != 0 {
		t.Errorf("%+v, sizes %v and %d spawns, want four associated streams, no manifest or log", read, sizes, len(logs.spawns))
	}
	for c, want := range map[Configured][]float64{
		{archX86, "cold", "//:pass_test"}:          {0.288},
		{archX86, "cold", "//:reports_test"}:       {0.430},
		{archX86, "cold", "@@ext+//:ext_test"}:     {0.303},
		{archX86, "sharded", "//:sharded_test"}:    {0.292, 0.375},
		{archX86, "flaky", "//:flaky_test"}:        {0.372 + 0.254},
		{archX86, "remote-hit", "//:reports_test"}: {0.430},
	} {
		if got := times[c]; !slices.EqualFunc(got, want, near) {
			t.Errorf("%s: %v s, want %v", c, got, want)
		}
	}
}

func TestResultsIdentifyMissingAndAmbiguousProvenance(t *testing.T) {
	for _, tc := range []struct {
		name, configuration, reason string
		jobs                        []Job
	}{
		{"no invocation", "flat", "no <configuration>-<ordinal>", []Job{{Arch: archX86, Groups: []Group{{Configuration: "ci"}}}}},
		{"unknown configuration", "other-0000", "no configuration other", []Job{{Arch: archX86, Groups: []Group{{Configuration: "ci"}}}}},
		{"ambiguous architecture", "ci-0000", "no manifest names the architecture", []Job{
			{Arch: archX86, Groups: []Group{{Configuration: "ci"}}},
			{Arch: archArm, Groups: []Group{{Configuration: "ci"}}},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), tc.configuration)
			if err := os.Mkdir(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(capturedFile("cold", "bep.json"))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "bep.json"), data, 0o644); err != nil {
				t.Fatal(err)
			}
			times, sizes, logs, read, err := ReadResults(dir, tc.jobs)
			if err != nil {
				t.Fatal(err)
			}
			if len(read.Unused) != 1 || !strings.Contains(read.Unused[0], tc.reason) || len(times) != 0 || len(sizes) != 0 || len(logs.spawns) != 0 {
				t.Fatalf("unassociated input: read %+v, times %v, sizes %v, spawns %d", read, times, sizes, len(logs.spawns))
			}
		})
	}
}

func TestResultsKeepManifestProfilesSeparate(t *testing.T) {
	var groups []Group
	for _, name := range []string{"executed", "served", "audit", "sharded", "retry"} {
		groups = append(groups, Group{Configuration: name, Command: "test"})
	}
	times, sizes, logs, read, err := ReadResults(filepath.Join("..", "..", "testdata", "artifacts"), []Job{{Arch: archX86, Groups: groups}})
	if err != nil {
		t.Fatal(err)
	}
	if read.Streams != 5 || len(read.Unused) != 0 || read.Manifests != 5 || read.Logs != 5 {
		t.Fatalf("manifest provenance: %+v", read)
	}
	for _, name := range []string{"executed", "served", "audit"} {
		c := Configured{archX86, name, "//:pass_test"}
		if len(times[c]) != 1 || len(sizes[c]) != 1 || sizes[c][0].Bytes <= 0 || len(logs.testSpawns(c, 1)) == 0 {
			t.Errorf("profile %s lost: time %v, size %v, spawns %v", c, times[c], sizes[c], logs.testSpawns(c, 1))
		}
	}
	if len(times) != 11 || len(sizes) != 11 {
		t.Fatalf("profiles merged: %d times, %d sizes, want 11 each", len(times), len(sizes))
	}
}

func TestResultsReadInvocationsBesideJobRequestRecords(t *testing.T) {
	dir := t.TempDir()
	// The job's results root holds one request record. Only invocation directories contain
	// measurements. The record's contents must not be parsed as BEP or manifest data.
	if err := os.WriteFile(filepath.Join(dir, "s3-requests.jsonl"), []byte("not build-event data\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	var groups []Group
	for _, configuration := range []string{"executed", "served"} {
		invocation := filepath.Join(dir, configuration+"-0000")
		if err := os.Mkdir(invocation, 0o755); err != nil {
			t.Fatal(err)
		}
		for _, file := range []string{"bep.json", "manifest.json", "execution-log.binpb.zst"} {
			data, err := os.ReadFile(filepath.Join("..", "..", "testdata", "artifacts", configuration, "results", file))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(invocation, file), data, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		groups = append(groups, Group{Configuration: configuration, Command: "test"})
	}
	times, sizes, logs, read, err := ReadResults(dir, []Job{{Arch: archX86, Groups: groups}})
	if err != nil {
		t.Fatal(err)
	}
	if read.Streams != 2 || read.Manifests != 2 || read.Logs != 2 || len(read.Unused) != 0 || len(times) != 6 || len(sizes) != 6 {
		t.Fatalf("job results layout: read %+v, times %d, sizes %d", read, len(times), len(sizes))
	}
	for _, configuration := range []string{"executed", "served"} {
		c := Configured{archX86, configuration, "//:pass_test"}
		if len(times[c]) != 1 || len(sizes[c]) != 1 || len(logs.testSpawns(c, 1)) == 0 {
			t.Errorf("invocation provenance lost for %s", c)
		}
	}
}

// git runs git in dir for the test.
func git(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.com", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.com", "GIT_CONFIG_GLOBAL=/dev/null")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v: %s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func TestMapRunsReadsTreesFromGit(t *testing.T) {
	// A repository whose main holds base, then the merge-group build of change 1 (edits a.txt);
	// a second build on top of it (edits b.txt) failed and never landed; a pull request branched
	// from base edits c.txt and deletes d.txt.
	work := t.TempDir()
	git(t, work, "init", "-q", "-b", "main")
	commit := func(msg string, at string, files map[string]string) string {
		for p, body := range files {
			if body == "" {
				git(t, work, "rm", "-q", p)
				continue
			}
			if err := os.WriteFile(filepath.Join(work, p), []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
			git(t, work, "add", p)
		}
		cmd := exec.Command("git", "commit", "-q", "-m", msg)
		cmd.Dir = work
		cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.com", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.com", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_COMMITTER_DATE="+at, "GIT_AUTHOR_DATE="+at)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git commit: %v: %s", err, out)
		}
		return git(t, work, "rev-parse", "HEAD")
	}
	base := commit("base", "2026-12-01T00:00:00Z", map[string]string{"a.txt": "a", "b.txt": "b", "c.txt": "c", "d.txt": "d"})
	one := commit("change 1", "2026-12-01T01:00:00Z", map[string]string{"a.txt": "a1"})
	git(t, work, "checkout", "-q", "-b", "failed")
	two := commit("change 2", "2026-12-01T01:05:00Z", map[string]string{"b.txt": "b2"})
	git(t, work, "checkout", "-q", "-b", "pr", base)
	head := commit("pull request", "2026-12-01T00:30:00Z", map[string]string{"c.txt": "c3", "d.txt": ""})
	git(t, work, "checkout", "-q", "main")
	bare := filepath.Join(t.TempDir(), "repo.git")
	git(t, work, "clone", "-q", "--bare", work, bare)
	git(t, bare, "fetch", "-q", work, "failed:refs/heads/failed", "pr:refs/heads/pr")
	blob := func(rev, p string) string { return git(t, bare, "rev-parse", rev+":"+p) }

	since := time.Date(2026, 12, 1, 0, 10, 0, 0, time.UTC)
	runs := []Run{
		{ID: 1, Event: eventMergeGroup, HeadSHA: one, BaseSHA: base, Start: since.Add(20 * time.Minute), End: since.Add(40 * time.Minute), Conclusion: "success", Status: "completed"},
		{ID: 2, Event: eventMergeGroup, HeadSHA: two, BaseSHA: one, Start: since.Add(25 * time.Minute), End: since.Add(45 * time.Minute), Conclusion: "failure", Status: "completed"},
		// Started after the first build landed (at its end, 00:50), so it tests change 1 too.
		{ID: 3, Event: eventPullRequest, HeadSHA: head, Start: since.Add(50 * time.Minute), End: since.Add(70 * time.Minute), Conclusion: "success", Status: "completed"},
		{ID: 4, Event: eventPullRequest, HeadSHA: strings.Repeat("e", 40), Start: since.Add(50 * time.Minute), Conclusion: "success", Status: "completed"},
	}
	g := gitRepo{dir: bare, stderr: &strings.Builder{}}
	m, err := mapRuns(t.Context(), g, runs, since)
	if err != nil {
		t.Fatal(err)
	}
	if m.Base != base {
		t.Errorf("the window's base %s, want main's head at its start %s", m.Base, base)
	}
	// Each run's main commit is change 1's: the first build's own head, the second build's merge
	// base, and main's head at the pull-request run's start (newer than its merge base, base).
	want := []struct {
		merged bool
		own    map[string]string
		change []string
	}{
		{true, map[string]string{}, []string{"a.txt"}},
		{false, map[string]string{"b.txt": blob(two, "b.txt")}, []string{"b.txt"}},
		{false, map[string]string{"c.txt": blob(head, "c.txt"), "d.txt": ""}, []string{"c.txt", "d.txt"}},
	}
	mainTree := map[string]string{"a.txt": blob(one, "a.txt")}
	for i, w := range want {
		r := runs[i]
		if !r.Mapped || r.Merged != w.merged || r.Base == nil || r.Base.Commit != one || !mapsEqual(r.Base.Files, mainTree) || !mapsEqual(r.Tree, w.own) || !slices.Equal(r.Change, w.change) {
			t.Errorf("run %d: mapped %v, merged %v, base %+v, own files %v, change %v; want merged %v, base %s %v, own files %v, change %v", r.ID, r.Mapped, r.Merged, r.Base, r.Tree, r.Change, w.merged, one, mainTree, w.own, w.change)
		}
	}
	if runs[0].Base != runs[1].Base || runs[1].Base != runs[2].Base {
		t.Error("the runs of one main commit do not share its tree")
	}
	// A head no remote serves (the clone's origin is the work tree, which lacks it) maps to
	// nothing.
	if runs[3].Mapped || m.Unfetched != 1 {
		t.Errorf("the unknown head: mapped %v, %d unfetched", runs[3].Mapped, m.Unfetched)
	}
}

// A window that keeps no run (a dry run of a quiet window) still reads main's head at its start:
// with no commit to look for, the clone is asked for none.
func TestMapRunsWithNoRunReadsMain(t *testing.T) {
	work := t.TempDir()
	git(t, work, "init", "-q", "-b", "main")
	if err := os.WriteFile(filepath.Join(work, "a.txt"), []byte("a"), 0o644); err != nil {
		t.Fatal(err)
	}
	git(t, work, "add", "a.txt")
	git(t, work, "commit", "-q", "-m", "base")
	base := git(t, work, "rev-parse", "HEAD")
	bare := filepath.Join(t.TempDir(), "repo.git")
	git(t, work, "clone", "-q", "--bare", work, bare)
	m, err := mapRuns(t.Context(), gitRepo{dir: bare, stderr: &strings.Builder{}}, nil, time.Now())
	if err != nil || m.Base != base || m.Unfetched != 0 {
		t.Errorf("mapRuns of no run: base %s, %d unfetched, error %v; want main's head %s", m.Base, m.Unfetched, err, base)
	}
}

func mapsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}

package bep_test

import (
	"bytes"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sjawhar/legion/tools/bazelci/bep"
)

// artifactDir is a captured pair, tools/bazelci/testdata/artifacts/<name>/{results,cache}, made by
// `bazel-capture artifact` through bep.Bundle.
func artifactDir(name string) string {
	return filepath.Join("..", "testdata", "artifacts", name)
}

func readArtifact(t *testing.T, name string) *bep.Artifact {
	t.Helper()
	a, err := bep.ReadArtifact(filepath.Join(artifactDir(name), "results"))
	if err != nil {
		t.Fatalf("read the %s artifact: %v", name, err)
	}
	return a
}

// copyTree copies src into dst, keeping each symlink a symlink.
func copyTree(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, path)
		target := filepath.Join(dst, rel)
		switch {
		case d.Type()&fs.ModeSymlink != 0:
			link, err := os.Readlink(path)
			if err != nil {
				return err
			}
			return os.Symlink(link, target)
		case d.IsDir():
			return os.MkdirAll(target, 0o755)
		default:
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			return os.WriteFile(target, data, 0o644)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

// copyResults copies an artifact's results directory into a directory of the test's own.
func copyResults(t *testing.T, name string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "results")
	copyTree(t, filepath.Join(artifactDir(name), "results"), dir)
	return dir
}

func editManifest(t *testing.T, dir string, edit func(*bep.Manifest)) {
	t.Helper()
	path := filepath.Join(dir, "manifest.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var m bep.Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatal(err)
	}
	edit(&m)
	data, err = json.MarshalIndent(m, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

// requireRefused fails unless ReadArtifact refuses dir with an error that holds want, the check
// the case is for.
func requireRefused(t *testing.T, dir, why, want string) {
	t.Helper()
	a, err := bep.ReadArtifact(dir)
	if err == nil {
		t.Fatalf("an artifact with %s was accepted: %d results", why, len(a.Manifest.Results))
	}
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("an artifact with %s was refused for another reason than %q: %v", why, want, err)
	}
}

// reportsByName maps label and reference name to the report's copied bytes.
func reportsByName(t *testing.T, a *bep.Artifact) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	for _, r := range a.Manifest.Results {
		for _, rep := range r.Reports {
			data, err := os.ReadFile(filepath.Join(a.Dir, filepath.FromSlash(rep.Path)))
			if err != nil {
				t.Fatal(err)
			}
			out[r.Result.Label+" "+rep.Reference.Name] = data
		}
	}
	return out
}

func TestArtifactReportsForExecutedAndServedResults(t *testing.T) {
	t.Parallel()
	executed, served := readArtifact(t, "executed"), readArtifact(t, "served")
	for _, a := range []*bep.Artifact{executed, served} {
		if len(a.Manifest.Results) != len(a.Stream.TestResults) || len(a.Manifest.Results) == 0 {
			t.Fatalf("%s: %d manifest results for %d TestResults", a.Dir, len(a.Manifest.Results), len(a.Stream.TestResults))
		}
		for i, r := range a.Manifest.Results {
			if want := len(a.Stream.TestResults[i].Outputs); len(r.Reports) != want || want == 0 {
				t.Errorf("%s %s: %d reports for %d references", a.Dir, r.Result.Label, len(r.Reports), want)
			}
		}
		id, err := os.ReadFile(filepath.Join(filepath.Dir(a.Dir), "cache", "invocation-id.txt"))
		if err != nil || string(id) != a.Manifest.Origin.BazelUUID+"\n" {
			t.Errorf("%s: cache/invocation-id.txt %q (%v), want the manifest's UUID and a newline", a.Dir, id, err)
		}
	}
	for _, r := range executed.Stream.TestResults {
		if r.CachedLocally || r.ExecutionInfo.CachedRemotely || r.ExecutionInfo.Strategy != "linux-sandbox" {
			t.Errorf("executed %s: %+v, want a run in the sandbox", r.ID.Label, r.ExecutionInfo)
		}
	}
	for _, r := range served.Stream.TestResults {
		if !r.ExecutionInfo.CachedRemotely || r.ExecutionInfo.Strategy != "remote cache hit" {
			t.Errorf("served %s: %+v, want a remote cache hit", r.ID.Label, r.ExecutionInfo)
		}
	}
	// The served-download proof: with --remote_download_minimal and
	// --remote_download_regex=.*testlogs/.*, every report the served run names is on disk and is the
	// executed run's report, byte for byte.
	want, got := reportsByName(t, executed), reportsByName(t, served)
	if len(want) == 0 || len(got) != len(want) {
		t.Errorf("the served run names %d reports and the executed run %d", len(got), len(want))
	}
	for name, data := range want {
		if !bytes.Equal(got[name], data) {
			t.Errorf("%s: the served copy (%d bytes) differs from the executed run's (%d bytes)", name, len(got[name]), len(data))
		}
	}
}

func TestAuditReportsNeedNoActionDigest(t *testing.T) {
	t.Parallel()
	a := readArtifact(t, "audit")
	if len(a.Manifest.Results) == 0 {
		t.Fatal("the audit artifact has no result")
	}
	for _, r := range a.Manifest.Results {
		spawns := a.Log.TestSpawns(r.Result.Label)
		if len(spawns) != 1 {
			t.Fatalf("%s: %d test spawns, want 1", r.Result.Label, len(spawns))
		}
		if spawns[0].Digest != nil {
			t.Errorf("%s: the audit run's test spawn has the action digest %s, and the case needs none", r.Result.Label, spawns[0].Digest.Hash)
		}
		if len(r.Reports) == 0 {
			t.Errorf("%s: no report", r.Result.Label)
		}
	}
	entries, err := os.ReadDir(filepath.Join(artifactDir("audit"), "cache"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "invocation-id.txt" {
		t.Errorf("the audit run's cache artifact holds %v, want invocation-id.txt alone (no disk cache)", entries)
	}
}

func TestArtifactRejectsInvocationMismatch(t *testing.T) {
	t.Parallel()
	served := filepath.Join(artifactDir("served"), "results")
	rows := []struct {
		name   string
		break_ func(t *testing.T, dir string)
		want   string
	}{
		{"the manifest's UUID", func(t *testing.T, dir string) {
			editManifest(t, dir, func(m *bep.Manifest) { m.Origin.BazelUUID = "00000000-0000-0000-0000-000000000000" })
		}, "manifest.json's bazel_uuid 00000000-0000-0000-0000-000000000000 is not the invocation's"},
		{"another invocation's compact log", func(t *testing.T, dir string) {
			copyTree(t, filepath.Join(served, "execution-log.binpb.zst"), filepath.Join(dir, "execution-log.binpb.zst.new"))
			if err := os.Rename(filepath.Join(dir, "execution-log.binpb.zst.new"), filepath.Join(dir, "execution-log.binpb.zst")); err != nil {
				t.Fatal(err)
			}
		}, "they are two invocations"},
		{"another invocation's build events", func(t *testing.T, dir string) {
			data, err := os.ReadFile(filepath.Join(served, "bep.json"))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "bep.json"), data, 0o644); err != nil {
				t.Fatal(err)
			}
		}, "they are two invocations"},
		{"no compact log", func(t *testing.T, dir string) {
			if err := os.Remove(filepath.Join(dir, "execution-log.binpb.zst")); err != nil {
				t.Fatal(err)
			}
		}, "execution-log.binpb.zst: no such file or directory"},
		{"a compact log cut short", func(t *testing.T, dir string) {
			cutLog(t, filepath.Join(dir, "execution-log.binpb.zst"))
		}, "the log is cut after"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			dir := copyResults(t, "executed")
			if _, err := bep.ReadArtifact(dir); err != nil {
				t.Fatalf("the copy before the change is refused: %v", err)
			}
			row.break_(t, dir)
			requireRefused(t, dir, row.name, row.want)
		})
	}
}

// cutLog cuts the compact log at path short, inside its zstd stream, as a runner that stopped
// leaves it.
func cutLog(t *testing.T, path string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data[:len(data)/2], 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestArtifactRejectsWrongReportAssociation(t *testing.T) {
	t.Parallel()
	rows := []struct {
		name string
		edit func(m *bep.Manifest)
		want string
	}{
		{"a report moved to the other shard's result", func(m *bep.Manifest) {
			moved := m.Results[0].Reports[0]
			m.Results[0].Reports = m.Results[0].Reports[1:]
			m.Results[1].Reports = append(m.Results[1].Reports, moved)
		}, "reports for its"},
		{"the shards' test.log associations exchanged whole", func(m *bep.Manifest) {
			m.Results[0].Reports[0], m.Results[1].Reports[0] = m.Results[1].Reports[0], m.Results[0].Reports[0]
		}, "and the event's reference 0 is"},
		{"the two shards' test.log copies swapped", func(m *bep.Manifest) {
			a, b := &m.Results[0].Reports[0], &m.Results[1].Reports[0]
			a.Path, b.Path = b.Path, a.Path
			a.Directory, b.Directory = b.Directory, a.Directory
			a.SHA256, b.SHA256 = b.SHA256, a.SHA256
			a.Bytes, b.Bytes = b.Bytes, a.Bytes
		}, "is no copy of"},
		{"a result moved to another event", func(m *bep.Manifest) { m.Results[0].Event, m.Results[1].Event = m.Results[1].Event, m.Results[0].Event }, "names event"},
		{"the other shard's identity", func(m *bep.Manifest) { m.Results[0].Result.Shard = m.Results[1].Result.Shard }, "and event"},
		{"another output ordinal", func(m *bep.Manifest) { m.Results[0].Reports[0].Output = 1 }, "report 0 names reference 1"},
		{"a wrong digest", func(m *bep.Manifest) { m.Results[0].Reports[0].SHA256 = strings.Repeat("0", 64) }, "as the report says"},
		{"a path out of the artifact", func(m *bep.Manifest) { m.Results[0].Reports[0].Path = "../" + m.Results[0].Reports[0].Path }, "is not inside"},
		{"a dropped report", func(m *bep.Manifest) { m.Results[0].Reports = m.Results[0].Reports[1:] }, "reports for its"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			dir := copyResults(t, "sharded")
			a, err := bep.ReadArtifact(dir)
			if err != nil {
				t.Fatalf("the copy before the change is refused: %v", err)
			}
			if len(a.Manifest.Results) != 2 || a.Manifest.Results[0].Reports[0].Reference.Name != "test.log" || a.Manifest.Results[1].Reports[0].Reference.Name != "test.log" {
				t.Fatalf("the sharded artifact's results: %+v", a.Manifest.Results)
			}
			editManifest(t, dir, row.edit)
			requireRefused(t, dir, row.name, row.want)
		})
	}
}

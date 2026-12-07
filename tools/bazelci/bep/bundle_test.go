package bep_test

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sjawhar/legion/tools/bazelci/bep"
)

// testOrigin is the origin a test hands Bundle; Bundle fills BazelUUID from the build events.
var testOrigin = bep.Origin{
	Repository:   "cybermonklabs/legion",
	HeadSHA:      strings.Repeat("a", 40),
	Event:        "pull_request",
	RunID:        1,
	Attempt:      1,
	Job:          "shard-x64-0",
	Invocation:   "ci-0000",
	Architecture: "x64",
	Command:      "test",
}

// stage puts a captured shape where Bundle reads it as it would after the invocation: the
// shape's testlogs copy in a directory of the test's own and its bep.json with each file://
// reference into Bazel's testlogs directory pointed there. edit, when not nil, changes each event
// before it is written.
func stage(t *testing.T, shape string, edit func(event map[string]any)) bep.BundleInput {
	t.Helper()
	dir := t.TempDir()
	copyTree(t, filepath.Join(shapeDir(shape), "testlogs"), filepath.Join(dir, "testlogs"))
	data, err := os.ReadFile(filepath.Join(shapeDir(shape), "bep.json"))
	if err != nil {
		t.Fatal(err)
	}
	root := ""
	for _, r := range readShape(t, shape).TestResults {
		for _, o := range r.Outputs {
			if before, _, ok := strings.Cut(o.URI, "/testlogs/"); ok && root == "" {
				root = before + "/testlogs/"
			}
		}
	}
	if root == "" {
		t.Fatalf("%s/bep.json names no file under a testlogs directory", shape)
	}
	data = bytes.ReplaceAll(data, []byte(root), []byte("file://"+filepath.Join(dir, "testlogs")+"/"))
	if edit != nil {
		var out bytes.Buffer
		s := bufio.NewScanner(bytes.NewReader(data))
		s.Buffer(nil, 16<<20)
		for s.Scan() {
			var event map[string]any
			if err := json.Unmarshal(s.Bytes(), &event); err != nil {
				t.Fatal(err)
			}
			edit(event)
			line, err := json.Marshal(event)
			if err != nil {
				t.Fatal(err)
			}
			out.Write(append(line, '\n'))
		}
		data = out.Bytes()
	}
	if err := os.WriteFile(filepath.Join(dir, "bep.json"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	in := bep.BundleInput{
		BEP:     filepath.Join(dir, "bep.json"),
		ExecLog: filepath.Join(shapeDir(shape), "execution-log.binpb.zst"),
		Origin:  testOrigin,
		Results: filepath.Join(dir, "out", "results"),
		Cache:   filepath.Join(dir, "out", "cache"),
	}
	if _, err := os.Stat(filepath.Join(shapeDir(shape), "disk-cache")); err == nil {
		in.DiskCache = filepath.Join(shapeDir(shape), "disk-cache")
	}
	return in
}

// testResultOf returns the testResult payload of an event that reports label, or nil.
func testResultOf(event map[string]any, label string) map[string]any {
	id, _ := event["id"].(map[string]any)
	tr, _ := id["testResult"].(map[string]any)
	if tr == nil || tr["label"] != label {
		return nil
	}
	payload, _ := event["testResult"].(map[string]any)
	return payload
}

// listFiles maps each file under root (slash paths) to its bytes, and each symlink to its target.
func listFiles(t *testing.T, root string) map[string]string {
	t.Helper()
	files := map[string]string{}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		if d.Type()&fs.ModeSymlink != 0 {
			link, err := os.Readlink(path)
			files[filepath.ToSlash(rel)] = "-> " + link
			return err
		}
		data, err := os.ReadFile(path)
		files[filepath.ToSlash(rel)] = string(data)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func TestBundleKeepsAllReferencedOutputs(t *testing.T) {
	t.Parallel()
	in := stage(t, "cold", nil)
	m, err := bep.Bundle(in)
	if err != nil {
		t.Fatal(err)
	}
	a, err := bep.ReadArtifact(in.Results)
	if err != nil {
		t.Fatalf("the bundle's results do not validate: %v", err)
	}
	if a.Manifest.Origin.BazelUUID == "" || a.Manifest.Origin.BazelUUID != m.Origin.BazelUUID || a.Manifest.Origin.Job != testOrigin.Job {
		t.Errorf("origin %+v", a.Manifest.Origin)
	}
	// The native files, unchanged.
	for _, pair := range [][2]string{{in.BEP, "bep.json"}, {in.ExecLog, "execution-log.binpb.zst"}} {
		want, err := os.ReadFile(pair[0])
		if err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(filepath.Join(in.Results, pair[1]))
		if err != nil || !bytes.Equal(got, want) {
			t.Errorf("results/%s is not the invocation's file unchanged (%v)", pair[1], err)
		}
	}
	// Each reference of each result, copied with its bytes.
	stream := a.Stream
	for i, r := range a.Manifest.Results {
		tr := stream.TestResults[i]
		if r.Result != tr.ID || r.Event != tr.Event || len(r.Reports) != len(tr.Outputs) {
			t.Fatalf("result %d: %+v, and the stream's is %+v with %d references", i, r, tr.ID, len(tr.Outputs))
		}
		for j, rep := range r.Reports {
			source := strings.TrimPrefix(tr.Outputs[j].URI, "file://")
			want, err := os.ReadFile(source)
			if err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(filepath.Join(in.Results, filepath.FromSlash(rep.Path)))
			if err != nil || !bytes.Equal(got, want) {
				t.Errorf("%s %s: %s is not a copy of %s (%v)", r.Result.Label, rep.Reference.Name, rep.Path, source, err)
			}
		}
	}
	// Each test's testlogs directory whole, its files that no reference names included.
	if len(a.Manifest.Directories) != 3 {
		t.Fatalf("%d directories, want one per test: %+v", len(a.Manifest.Directories), a.Manifest.Directories)
	}
	for _, d := range a.Manifest.Directories {
		want := listFiles(t, d.Source)
		got := listFiles(t, filepath.Join(in.Results, filepath.FromSlash(d.Path)))
		if len(got) != len(want) || got["test.cache_status"] == "" || len(d.Members) != len(want) {
			t.Errorf("%s: %d files and %d members, and %s has %d", d.Path, len(got), len(d.Members), d.Source, len(want))
		}
		for name, data := range want {
			if got[name] != data {
				t.Errorf("%s/%s differs from its source", d.Path, name)
			}
		}
	}
	// The cache partner: the UUID and the disk cache's ac/ and cas/, and nothing else.
	id, err := os.ReadFile(filepath.Join(in.Cache, "invocation-id.txt"))
	if err != nil || string(id) != m.Origin.BazelUUID+"\n" {
		t.Errorf("invocation-id.txt %q (%v)", id, err)
	}
	want := listFiles(t, in.DiskCache)
	got := listFiles(t, filepath.Join(in.Cache, "bazel-new"))
	if len(got) != len(want) || len(want) == 0 {
		t.Errorf("cache/bazel-new holds %d files and the disk cache %d", len(got), len(want))
	}
	for name, data := range want {
		if got[name] != data {
			t.Errorf("cache/bazel-new/%s differs from the disk cache's", name)
		}
	}
	for name := range listFiles(t, in.Results) {
		if strings.HasPrefix(name, "bazel-new/") || strings.HasPrefix(name, "ac/") || strings.HasPrefix(name, "cas/") || name == "invocation-id.txt" {
			t.Errorf("results/ holds %s, a cache artifact's file", name)
		}
	}

	t.Run("a result that names no report", func(t *testing.T) {
		t.Parallel()
		in := stage(t, "cold", func(event map[string]any) {
			if tr := testResultOf(event, "//:pass_test"); tr != nil {
				delete(tr, "testActionOutput")
			}
		})
		if _, err := bep.Bundle(in); err != nil {
			t.Fatal(err)
		}
		a, err := bep.ReadArtifact(in.Results)
		if err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(filepath.Join(in.Results, "manifest.json"))
		if err != nil {
			t.Fatal(err)
		}
		var raw struct {
			Results []struct {
				Result  bep.ResultID      `json:"result"`
				Reports []json.RawMessage `json:"reports"`
			} `json:"results"`
		}
		if err := json.Unmarshal(data, &raw); err != nil {
			t.Fatal(err)
		}
		found := false
		for i, r := range raw.Results {
			if r.Result.Label != "//:pass_test" {
				continue
			}
			found = true
			if r.Reports == nil || len(r.Reports) != 0 || a.Manifest.Results[i].Reports == nil {
				t.Errorf("//:pass_test's reports: %s, want an empty list", r.Reports)
			}
		}
		if !found || !bytes.Contains(data, []byte(`"reports": []`)) {
			t.Errorf("manifest.json has no empty report list for //:pass_test")
		}
	})
}

func TestBundleKeepsRetryReportsSeparate(t *testing.T) {
	t.Parallel()
	in := stage(t, "flaky", nil)
	if _, err := bep.Bundle(in); err != nil {
		t.Fatal(err)
	}
	a, err := bep.ReadArtifact(in.Results)
	if err != nil {
		t.Fatal(err)
	}
	if len(a.Manifest.Results) != 2 {
		t.Fatalf("%d results, want one per attempt", len(a.Manifest.Results))
	}
	logs := map[int32]string{}
	paths := map[string]bool{}
	for _, r := range a.Manifest.Results {
		for _, rep := range r.Reports {
			if paths[rep.Path] {
				t.Errorf("%s holds two reports", rep.Path)
			}
			paths[rep.Path] = true
			if rep.Reference.Name == "test.log" {
				data, err := os.ReadFile(filepath.Join(in.Results, filepath.FromSlash(rep.Path)))
				if err != nil {
					t.Fatal(err)
				}
				logs[r.Result.Attempt] = rep.Path + "\n" + string(data)
			}
		}
	}
	if !strings.Contains(logs[1], "test_attempts/attempt_1.log\n") || !strings.Contains(logs[1], "flaky_test: first try fails") {
		t.Errorf("attempt 1's test.log: %q", logs[1])
	}
	if !strings.HasSuffix(strings.SplitN(logs[2], "\n", 2)[0], "/test.log") || !strings.Contains(logs[2], "flaky_test: second try passes") {
		t.Errorf("attempt 2's test.log: %q", logs[2])
	}
	// test_attempts/ lies inside the test's own testlogs directory: one directory, each file
	// copied once.
	if len(a.Manifest.Directories) != 1 {
		t.Errorf("%d directories, want the test's one: %+v", len(a.Manifest.Directories), a.Manifest.Directories)
	}
	copied := 0
	for name := range listFiles(t, filepath.Join(in.Results, "testlogs")) {
		_ = name
		copied++
	}
	if want := len(listFiles(t, filepath.Join(filepath.Dir(in.BEP), "testlogs", "flaky_test"))); copied != want {
		t.Errorf("results/testlogs holds %d files, and the test's testlogs directory %d", copied, want)
	}
}

func TestBundleFailsForAnUnavailableNamedReport(t *testing.T) {
	t.Parallel()
	t.Run("a referenced file that is gone", func(t *testing.T) {
		t.Parallel()
		in := stage(t, "cold", nil)
		gone := filepath.Join(filepath.Dir(in.BEP), "testlogs", "reports_test", "test.outputs", "playwright-report.json")
		if err := os.Remove(gone); err != nil {
			t.Fatal(err)
		}
		_, err := bep.Bundle(in)
		if err == nil || !strings.Contains(err.Error(), "test.outputs/playwright-report.json") || !strings.Contains(err.Error(), "//:reports_test") {
			t.Fatalf("Bundle: %v, want an error naming the report and its result", err)
		}
		if _, err := os.Stat(filepath.Join(in.Results, "manifest.json")); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("manifest.json was written: %v", err)
		}
	})
	t.Run("a reference Bundle cannot read", func(t *testing.T) {
		t.Parallel()
		in := stage(t, "cold", func(event map[string]any) {
			if tr := testResultOf(event, "//:pass_test"); tr != nil {
				outputs := tr["testActionOutput"].([]any)
				outputs[0].(map[string]any)["uri"] = "bytestream://127.0.0.1:9092/blobs/" + strings.Repeat("0", 64) + "/174"
			}
		})
		_, err := bep.Bundle(in)
		if err == nil || !strings.Contains(err.Error(), "--nobuild_event_json_file_path_conversion") {
			t.Fatalf("Bundle: %v, want an error naming --nobuild_event_json_file_path_conversion", err)
		}
	})
}

// A compact log cut short, as a runner that stopped leaves it, is refused: the pair would miss each
// spawn after the cut, and with it a failed test's record. Bundle writes no manifest.json.
func TestBundleRefusesACutLog(t *testing.T) {
	t.Parallel()
	in := stage(t, "cold", nil)
	cut := filepath.Join(t.TempDir(), "execution-log.binpb.zst")
	copyTree(t, in.ExecLog, cut)
	cutLog(t, cut)
	in.ExecLog = cut
	_, err := bep.Bundle(in)
	if err == nil || !strings.Contains(err.Error(), "the log is cut after") {
		t.Fatalf("Bundle: %v, want an error naming the cut", err)
	}
	if _, err := os.Stat(filepath.Join(in.Results, "manifest.json")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("manifest.json was written: %v", err)
	}
}

func TestInlineAndURIReportsResolveToTheirOwnResult(t *testing.T) {
	t.Parallel()
	// Bazel's test reports carry URIs; a reference may also carry its contents inline (File.contents)
	// or name an unresolved symlink. The cold run's events, with //:reports_test's test.xml inline
	// and //:pass_test's test.xml a symlink reference.
	inline := []byte("<testsuites>inline</testsuites>\n")
	in := stage(t, "cold", func(event map[string]any) {
		if tr := testResultOf(event, "//:reports_test"); tr != nil {
			ref := tr["testActionOutput"].([]any)[1].(map[string]any)
			delete(ref, "uri")
			ref["contents"] = inline
		}
		if tr := testResultOf(event, "//:pass_test"); tr != nil {
			ref := tr["testActionOutput"].([]any)[1].(map[string]any)
			delete(ref, "uri")
			ref["symlinkTargetPath"] = "../elsewhere/test.xml"
		}
	})
	if _, err := bep.Bundle(in); err != nil {
		t.Fatal(err)
	}
	a, err := bep.ReadArtifact(in.Results)
	if err != nil {
		t.Fatal(err)
	}
	kinds := map[bep.FileKind]int{}
	for i, r := range a.Manifest.Results {
		tr := a.Stream.TestResults[i]
		for j, rep := range r.Reports {
			if r.Result != tr.ID || r.Event != tr.Event || !rep.Reference.Equal(tr.Outputs[j]) {
				t.Errorf("%s %s resolves to %+v event %d, not its own result", r.Result.Label, rep.Reference.Name, r.Result, r.Event)
			}
			kinds[rep.Reference.Kind]++
			path := filepath.Join(in.Results, filepath.FromSlash(rep.Path))
			switch rep.Reference.Kind {
			case bep.FileContents:
				data, err := os.ReadFile(path)
				if err != nil || !bytes.Equal(data, inline) || r.Result.Label != "//:reports_test" {
					t.Errorf("the inline report of %s: %q (%v)", r.Result.Label, data, err)
				}
			case bep.FileSymlink:
				link, err := os.Readlink(path)
				if err != nil || link != "../elsewhere/test.xml" || r.Result.Label != "//:pass_test" {
					t.Errorf("the symlink report of %s: %q (%v)", r.Result.Label, link, err)
				}
			case bep.FileURI:
				source := strings.TrimPrefix(rep.Reference.URI, "file://")
				if !strings.Contains(source, "/testlogs/"+map[string]string{"//:pass_test": "pass_test/", "//:reports_test": "reports_test/", ext: "external/ext+/ext_test/"}[r.Result.Label]) {
					t.Errorf("%s: a URI report of another test, %s", r.Result.Label, source)
				}
			}
		}
	}
	if kinds[bep.FileContents] != 1 || kinds[bep.FileSymlink] != 1 || kinds[bep.FileURI] == 0 {
		t.Errorf("report kinds %v, want one inline, one symlink and the URIs", kinds)
	}
	// The inline report and the symlink report exchanged between their two results, each list
	// keeping its length, is refused for the association itself.
	editManifest(t, in.Results, func(m *bep.Manifest) {
		var reports, pass *bep.ResultReports
		for i := range m.Results {
			switch m.Results[i].Result.Label {
			case "//:reports_test":
				reports = &m.Results[i]
			case "//:pass_test":
				pass = &m.Results[i]
			}
		}
		reports.Reports[1], pass.Reports[1] = pass.Reports[1], reports.Reports[1]
	})
	requireRefused(t, in.Results, "the inline and the symlink report exchanged between their results", "and the event's reference 1 is")
}

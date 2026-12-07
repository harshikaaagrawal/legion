package execlog_test

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/sjawhar/legion/tools/bazelci/execlog"
)

// The captured shapes, tools/bazelci/testdata/bazel/<shape>; tools/bazelci/testdata/README.md
// has the commands. A shape under bazel9 is a run of Bazel 9.3.3
// (tools/bazelci/testdata/bazel-9.3.3/<shape>).
func fixture(shape string) string {
	return filepath.Join("..", "testdata", "bazel", shape, "execution-log.binpb.zst")
}

// bazel9 prefixes a shape of Bazel 9.3.3's captures.
const bazel9 = "../bazel-9.3.3/"

func readFixture(t *testing.T, shape string) *execlog.Log {
	t.Helper()
	log, err := execlog.ReadFile(fixture(shape))
	if err != nil {
		t.Fatalf("read %s: %v", shape, err)
	}
	return log
}

// bepUUID is BuildStarted.uuid of the shape's build-event stream.
func bepUUID(t *testing.T, shape string) string {
	t.Helper()
	f, err := os.Open(filepath.Join("..", "testdata", "bazel", shape, "bep.json"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	s.Buffer(nil, 16<<20)
	for s.Scan() {
		var event struct {
			Started *struct {
				UUID string `json:"uuid"`
			} `json:"started"`
		}
		if err := json.Unmarshal(s.Bytes(), &event); err != nil {
			t.Fatal(err)
		}
		if event.Started != nil {
			return event.Started.UUID
		}
	}
	t.Fatalf("%s/bep.json has no BuildStarted", shape)
	return ""
}

func envValue(s *execlog.Spawn, name string) string {
	for _, e := range s.Env {
		if e.Name == name {
			return e.Value
		}
	}
	return ""
}

// testSpawn is what a shape's test spawn must show.
type testSpawn struct {
	label     string
	exitCode  int32
	status    string
	cacheHit  bool
	runner    string
	hasDigest bool
	shard     string // TEST_SHARD_INDEX, "" for an unsharded test
}

func TestReadEachFixture(t *testing.T) {
	t.Parallel()
	executed := func(label string) testSpawn {
		return testSpawn{label: label, runner: "linux-sandbox", hasDigest: true}
	}
	served := func(label, runner string) testSpawn {
		return testSpawn{label: label, cacheHit: true, runner: runner, hasDigest: true}
	}
	// uncached is a test spawn of a run with no cache for tests: Bazel computes no action digest.
	uncached := func(label string) testSpawn {
		return testSpawn{label: label, runner: "linux-sandbox"}
	}
	const ext = "@@ext+//:ext_test"
	rows := []struct {
		shape string
		// uuidOf is the shape whose build-event stream holds the log's invocation (the cut log's is
		// the cold run's).
		uuidOf string
		tests  []testSpawn
		// noTestSpawn are the labels the shape runs that have no test spawn in the log.
		noTestSpawn []string
		// genrule is whether the log has //:gen's Genrule spawn, and genruleHit its cache_hit.
		genrule, genruleHit bool
		cut                 bool
		// diskCacheAC says the shape kept its disk cache (disk-cache/), and each executed spawn's
		// ActionResult is at disk-cache/ac/<D> for its digest D although the run had
		// --remote_upload_local_results=false.
		diskCacheAC bool
		// spawnsOfCold says which spawns the log holds depends on the cold run's spawn order.
		spawnsOfCold bool
	}{
		{shape: "cold", tests: []testSpawn{executed("//:pass_test"), executed("//:reports_test"), executed(ext)}, genrule: true, diskCacheAC: true},
		{shape: "disk-hit", tests: []testSpawn{served("//:pass_test", "disk cache hit"), served("//:reports_test", "disk cache hit"), served(ext, "disk cache hit")}, genrule: true, genruleHit: true},
		{shape: "remote-hit", tests: []testSpawn{served("//:pass_test", "remote cache hit"), served("//:reports_test", "remote cache hit"), served(ext, "remote cache hit")}, genrule: true, genruleHit: true},
		{shape: "failure", tests: []testSpawn{{label: "//:fail_test", exitCode: 1, status: "NON_ZERO_EXIT", runner: "linux-sandbox", hasDigest: true}}},
		{shape: "timeout", tests: []testSpawn{{label: "//:timeout_test", exitCode: 142, status: "TIMEOUT", runner: "linux-sandbox", hasDigest: true}}},
		{shape: "sharded", tests: []testSpawn{
			{label: "//:sharded_test", runner: "linux-sandbox", hasDigest: true, shard: "0"},
			{label: "//:sharded_test", runner: "linux-sandbox", hasDigest: true, shard: "1"},
		}},
		{shape: "flaky", tests: []testSpawn{
			{label: "//:flaky_test", exitCode: 1, status: "NON_ZERO_EXIT", runner: "linux-sandbox", hasDigest: true},
			{label: "//:flaky_test", runner: "linux-sandbox", hasDigest: true},
		}},
		// --nocache_test_results leaves the test spawns uncached, with no action digest;
		// --noremote_accept_cached still lets the disk cache serve the genrule.
		{shape: "audit", tests: []testSpawn{uncached("//:pass_test"), uncached("//:reports_test"), uncached(ext)}, genrule: true, genruleHit: true},
		{shape: "action-cache-hit", noTestSpawn: []string{"//:pass_test", "//:reports_test", ext}},
		{shape: "expanded", tests: []testSpawn{
			uncached("//:pass_test"),
			uncached("//:reports_test"),
			uncached(ext),
			{label: "//:sharded_test", runner: "linux-sandbox", shard: "0"},
			{label: "//:sharded_test", runner: "linux-sandbox", shard: "1"},
		}, genrule: true},
		// The cut is inside the cold log's last spawn entry; TestCutLogReadsWhatItHolds holds the
		// spawns before it to the cold log's.
		{shape: "cut", uuidOf: "cold", cut: true, spawnsOfCold: true},
		{shape: bazel9 + "cold", tests: []testSpawn{executed("//:pass_test"), executed("//:reports_test"), executed(ext)}, genrule: true, diskCacheAC: true},
		{shape: bazel9 + "disk-hit", tests: []testSpawn{served("//:pass_test", "disk cache hit"), served("//:reports_test", "disk cache hit"), served(ext, "disk cache hit")}, genrule: true, genruleHit: true},
		{shape: bazel9 + "audit", tests: []testSpawn{uncached("//:pass_test"), uncached("//:reports_test"), uncached(ext)}, genrule: true, genruleHit: true},
		{shape: bazel9 + "expanded", tests: []testSpawn{
			uncached("//:pass_test"),
			uncached("//:reports_test"),
			uncached(ext),
			{label: "//:sharded_test", runner: "linux-sandbox", shard: "0"},
			{label: "//:sharded_test", runner: "linux-sandbox", shard: "1"},
		}, genrule: true},
	}
	for _, row := range rows {
		t.Run(row.shape, func(t *testing.T) {
			t.Parallel()
			log := readFixture(t, row.shape)
			if log.Invocation == nil {
				t.Fatal("the log has no Invocation entry")
			}
			uuidOf := row.uuidOf
			if uuidOf == "" {
				uuidOf = row.shape
			}
			if want := bepUUID(t, uuidOf); log.Invocation.ID != want {
				t.Errorf("Invocation.id %q, and %s/bep.json's BuildStarted.uuid is %q", log.Invocation.ID, uuidOf, want)
			}
			if log.Invocation.HashFunctionName != "SHA-256" || log.Invocation.WorkspaceRunfilesDirectory != "_main" {
				t.Errorf("Invocation %+v, want SHA-256 and _main", *log.Invocation)
			}
			if (log.Cut != nil) != row.cut {
				t.Errorf("Cut = %v, want a cut: %v", log.Cut, row.cut)
			}
			var got []testSpawn
			labels := map[string]bool{}
			for _, want := range row.tests {
				labels[want.label] = true
			}
			for label := range labels {
				for _, s := range log.TestSpawns(label) {
					if len(log.Inputs(s)) == 0 || len(s.Args) == 0 {
						t.Errorf("%s: a test spawn with %d args and %d inputs", label, len(s.Args), len(log.Inputs(s)))
					}
					got = append(got, testSpawn{
						label: s.TargetLabel, exitCode: s.ExitCode, status: s.Status, cacheHit: s.CacheHit,
						runner: s.Runner, hasDigest: s.Digest != nil, shard: envValue(s, "TEST_SHARD_INDEX"),
					})
				}
			}
			order := func(a, b testSpawn) int { return strings.Compare(a.label+a.shard, b.label+b.shard) }
			want := slices.Clone(row.tests)
			slices.SortStableFunc(want, order)
			slices.SortStableFunc(got, order)
			if !slices.Equal(got, want) {
				t.Errorf("test spawns:\n got %+v\nwant %+v", got, want)
			}
			for _, label := range row.noTestSpawn {
				if n := len(log.TestSpawns(label)); n != 0 {
					t.Errorf("%s has %d test spawns, and the shape has none", label, n)
				}
			}
			var gen []execlog.Spawn
			for _, s := range log.Spawns {
				if s.Mnemonic == "Genrule" && s.TargetLabel == "//:gen" {
					gen = append(gen, s)
				}
			}
			if !row.spawnsOfCold && (row.genrule != (len(gen) == 1) || (len(gen) == 1 && gen[0].CacheHit != row.genruleHit)) {
				t.Errorf("//:gen's Genrule spawns: %+v, want one: %v, cache hit: %v", gen, row.genrule, row.genruleHit)
			}
			if !row.diskCacheAC {
				return
			}
			checked := 0
			for _, s := range log.Spawns {
				if s.Digest == nil || s.CacheHit {
					continue
				}
				path := filepath.Join("..", "testdata", "bazel", row.shape, "disk-cache", "ac", s.Digest.Hash[:2], s.Digest.Hash)
				if _, err := os.Stat(path); err != nil {
					t.Errorf("%s %s: the disk cache has no ActionResult for its digest: %v", s.Mnemonic, s.TargetLabel, err)
				}
				checked++
			}
			if checked == 0 {
				t.Error("no executed spawn with a digest")
			}
		})
	}
}

// pb builds protobuf wire bytes.
type pb []byte

func (b pb) str(n protowire.Number, s string) pb {
	return protowire.AppendString(protowire.AppendTag(b, n, protowire.BytesType), s)
}

func (b pb) msg(n protowire.Number, m pb) pb {
	return protowire.AppendBytes(protowire.AppendTag(b, n, protowire.BytesType), m)
}

func (b pb) uint(n protowire.Number, v uint64) pb {
	return protowire.AppendVarint(protowire.AppendTag(b, n, protowire.VarintType), v)
}

func (b pb) packed(n protowire.Number, vs ...uint64) pb {
	var p []byte
	for _, v := range vs {
		p = protowire.AppendVarint(p, v)
	}
	return protowire.AppendBytes(protowire.AppendTag(b, n, protowire.BytesType), p)
}

// encodeLog writes entries as Bazel does: each length-delimited, the whole zstd-compressed.
func encodeLog(t *testing.T, entries ...pb) []byte {
	t.Helper()
	var raw []byte
	for _, e := range entries {
		raw = protowire.AppendBytes(raw, e)
	}
	var out bytes.Buffer
	enc, err := zstd.NewWriter(&out)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := enc.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func hexOf(c string) string { return strings.Repeat(c, 64) }

func digestMsg(hash string) pb { return pb{}.str(1, hash).uint(2, 7) }

func fileEntry(id uint64, path, hash string) pb {
	f := pb{}.str(1, path)
	if hash != "" {
		f = f.msg(2, digestMsg(hash))
	}
	return pb{}.uint(1, id).msg(3, f)
}

func inputSetEntry(id uint64, inputs, transitive []uint64) pb {
	s := pb{}
	if len(inputs) > 0 {
		s = s.packed(5, inputs...)
	}
	if len(transitive) > 0 {
		s = s.packed(4, transitive...)
	}
	return pb{}.uint(1, id).msg(6, s)
}

func spawnEntry(label string, inputSet, toolSet uint64) pb {
	s := pb{}.str(1, "run").uint(4, inputSet).str(7, label).str(8, "Synthetic")
	if toolSet != 0 {
		s = s.uint(5, toolSet)
	}
	return pb{}.msg(7, s)
}

// expanded is one typed input as a test compares it: value is a file's digest ("" where the log
// omits it), a symlink's or a runfiles mapping's target, and "" for a directory or a tree.
type expanded struct {
	kind        execlog.InputKind
	path, value string
	tool        bool
}

func inputsOf(log *execlog.Log, s *execlog.Spawn) []expanded {
	var out []expanded
	for _, in := range log.Inputs(s) {
		e := expanded{kind: in.Kind, path: in.Path, value: in.Target, tool: in.IsTool}
		if in.Digest != nil {
			e.value = in.Digest.Hash
		}
		out = append(out, e)
	}
	return out
}

// sortedExpanded sorts inputs as the key does: by path, then kind, then value.
func sortedExpanded(in []expanded) []expanded {
	out := slices.Clone(in)
	slices.SortFunc(out, func(a, b expanded) int {
		return cmp.Or(strings.Compare(a.path, b.path), strings.Compare(string(a.kind), string(b.kind)), strings.Compare(a.value, b.value))
	})
	return out
}

func TestExpandNestedInputSets(t *testing.T) {
	t.Parallel()
	t.Run("synthetic", func(t *testing.T) {
		t.Parallel()
		const tree = "bazel-out/k8-fastbuild/bin/pkg/tool.sh.runfiles"
		data := encodeLog(t,
			pb{}.msg(2, pb{}.str(1, "SHA-256").str(2, "_main").str(4, "synthetic")),
			fileEntry(1, "a", hexOf("a")),
			fileEntry(2, "b", ""),
			pb{}.uint(1, 3).msg(4, pb{}.str(1, "d").msg(2, pb{}.str(1, "x").msg(2, digestMsg(hexOf("c")))).msg(2, pb{}.str(1, "y/z").msg(2, digestMsg(hexOf("d"))))),
			inputSetEntry(4, []uint64{1}, nil),
			inputSetEntry(5, []uint64{2, 1}, []uint64{4}),
			// Set 4 is reached twice: directly and through set 5.
			inputSetEntry(6, []uint64{3}, []uint64{4, 5}),
			inputSetEntry(7, []uint64{2}, nil),
			spawnEntry("//:nested", 6, 7),
			// A second entry for path a, after set 6 in postorder, so it wins.
			fileEntry(8, "a", hexOf("e")),
			inputSetEntry(9, []uint64{8}, []uint64{6}),
			spawnEntry("//:last_wins", 9, 0),
			fileEntry(10, "bazel-out/k8-fastbuild/bin/pkg/tool.sh", hexOf("f")),
			fileEntry(11, "external/some_repo/lib/l.txt", hexOf("1")),
			inputSetEntry(12, []uint64{10, 11}, nil),
			pb{}.uint(1, 13).msg(9, pb{}.msg(1, pb{}.str(1, "custom/link").uint(2, 1))),
			pb{}.uint(1, 14).msg(10, pb{}.str(1, tree).uint(2, 12).uint(3, 13).str(5, "pkg/__init__.py").msg(6, pb{}.str(1, "_repo_mapping").msg(2, digestMsg(hexOf("2"))))),
			inputSetEntry(15, []uint64{14}, nil),
			spawnEntry("//:runfiles", 15, 0),
			inputSetEntry(16, []uint64{11}, nil),
			pb{}.uint(1, 17).msg(10, pb{}.str(1, "out/ext.runfiles").uint(2, 16)),
			inputSetEntry(18, []uint64{17}, nil),
			spawnEntry("//:external_only", 18, 0),
			// An unresolved symlink and an empty directory.
			pb{}.uint(1, 19).msg(5, pb{}.str(1, "s").str(2, "t")),
			pb{}.uint(1, 20).msg(4, pb{}.str(1, "e")),
			inputSetEntry(21, []uint64{19, 20}, nil),
			spawnEntry("//:typed", 21, 0),
		)
		log, err := execlog.Read(bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		if log.Cut != nil || log.Entries != 27 || len(log.Spawns) != 5 || len(log.Unknown) != 0 {
			t.Fatalf("Cut %v, %d entries, %d spawns, unknown %v; want a whole log of 27 entries and 5 spawns", log.Cut, log.Entries, len(log.Spawns), log.Unknown)
		}
		const (
			file      = execlog.InputFile
			directory = execlog.InputDirectory
			symlink   = execlog.InputSymlink
			rtree     = execlog.InputRunfilesTree
			rartifact = execlog.InputRunfilesArtifact
			rsymlink  = execlog.InputRunfilesSymlink
		)
		want := map[string][]expanded{
			"//:nested": {
				{kind: file, path: "a", value: hexOf("a")},
				{kind: file, path: "b", tool: true},
				{kind: directory, path: "d"},
				{kind: file, path: "d/x", value: hexOf("c")},
				{kind: file, path: "d/y/z", value: hexOf("d")},
			},
			"//:last_wins": {
				{kind: file, path: "a", value: hexOf("e")},
				{kind: file, path: "b"},
				{kind: directory, path: "d"},
				{kind: file, path: "d/x", value: hexOf("c")},
				{kind: file, path: "d/y/z", value: hexOf("d")},
			},
			"//:runfiles": {
				{kind: rtree, path: tree},
				{kind: file, path: tree + "/_main/custom/link", value: hexOf("a")},
				{kind: rsymlink, path: tree + "/_main/custom/link", value: "a"},
				{kind: file, path: tree + "/_main/pkg/__init__.py"},
				{kind: file, path: tree + "/_main/pkg/tool.sh", value: hexOf("f")},
				{kind: rartifact, path: tree + "/_main/pkg/tool.sh", value: "bazel-out/k8-fastbuild/bin/pkg/tool.sh"},
				{kind: file, path: tree + "/_repo_mapping", value: hexOf("2")},
				{kind: file, path: tree + "/some_repo/lib/l.txt", value: hexOf("1")},
				{kind: rartifact, path: tree + "/some_repo/lib/l.txt", value: "external/some_repo/lib/l.txt"},
			},
			"//:external_only": {
				{kind: rtree, path: "out/ext.runfiles"},
				{kind: file, path: "out/ext.runfiles/_main/.runfile"},
				{kind: file, path: "out/ext.runfiles/some_repo/lib/l.txt", value: hexOf("1")},
				{kind: rartifact, path: "out/ext.runfiles/some_repo/lib/l.txt", value: "external/some_repo/lib/l.txt"},
			},
			"//:typed": {
				{kind: directory, path: "e"},
				{kind: symlink, path: "s", value: "t"},
			},
		}
		for i := range log.Spawns {
			s := &log.Spawns[i]
			if got, want := inputsOf(log, s), sortedExpanded(want[s.TargetLabel]); !slices.Equal(got, want) {
				t.Errorf("%s inputs:\n got %+v\nwant %+v", s.TargetLabel, got, want)
			}
		}
	})
	// Bazel's own expanded JSON log of the same spawns, from a second run of the same targets
	// (tools/bazelci/testdata/bazel*/expanded/command.txt): its inputs are the files and
	// unresolved symlinks the typed inputs materialize.
	for _, shape := range []string{"expanded", bazel9 + "expanded"} {
		t.Run("bazel's own expansion "+shape, func(t *testing.T) {
			t.Parallel()
			log := readFixture(t, shape)
			f, err := os.Open(filepath.Join("..", "testdata", "bazel", shape, "execution-log.json"))
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			type pair struct{ Name, Value string }
			type spawnExec struct {
				CommandArgs          []string `json:"commandArgs"`
				EnvironmentVariables []pair   `json:"environmentVariables"`
				Inputs               []struct {
					Path   string `json:"path"`
					Digest *struct {
						Hash string `json:"hash"`
					} `json:"digest"`
					SymlinkTargetPath string `json:"symlinkTargetPath"`
					IsTool            bool   `json:"isTool"`
				} `json:"inputs"`
				TargetLabel string `json:"targetLabel"`
				Mnemonic    string `json:"mnemonic"`
			}
			identity := func(mnemonic, label string, args []string, env []pair) string {
				parts := append([]string{mnemonic, label}, args...)
				for _, e := range env {
					parts = append(parts, e.Name+"="+e.Value)
				}
				return strings.Join(parts, "\x00")
			}
			bazel := map[string][]expanded{}
			dec := json.NewDecoder(f)
			for {
				var s spawnExec
				if err := dec.Decode(&s); errors.Is(err, io.EOF) {
					break
				} else if err != nil {
					t.Fatal(err)
				}
				var ins []expanded
				for _, in := range s.Inputs {
					e := expanded{kind: execlog.InputFile, path: in.Path, tool: in.IsTool}
					switch {
					case in.SymlinkTargetPath != "":
						e.kind, e.value = execlog.InputSymlink, in.SymlinkTargetPath
					case in.Digest != nil:
						e.value = in.Digest.Hash
					}
					ins = append(ins, e)
				}
				bazel[identity(s.Mnemonic, s.TargetLabel, s.CommandArgs, s.EnvironmentVariables)] = ins
			}
			if len(bazel) != len(log.Spawns) || len(bazel) == 0 {
				t.Fatalf("the expanded log has %d spawns and the compact log %d", len(bazel), len(log.Spawns))
			}
			tests := 0
			for i := range log.Spawns {
				s := &log.Spawns[i]
				var env []pair
				for _, e := range s.Env {
					env = append(env, pair{e.Name, e.Value})
				}
				want, ok := bazel[identity(s.Mnemonic, s.TargetLabel, s.Args, env)]
				if !ok {
					t.Errorf("%s %s: no spawn of the expanded log has its mnemonic, label, args and environment", s.Mnemonic, s.TargetLabel)
					continue
				}
				if s.Mnemonic == execlog.TestRunnerMnemonic && !s.IsTestXMLGeneration() {
					tests++
				}
				var got []expanded
				for _, e := range inputsOf(log, s) {
					if e.kind == execlog.InputFile || e.kind == execlog.InputSymlink {
						got = append(got, e)
					}
				}
				if !slices.Equal(got, want) {
					t.Errorf("%s %s inputs differ from Bazel's expansion:\n got %+v\nwant %+v", s.Mnemonic, s.TargetLabel, got, want)
				}
			}
			if tests != 5 {
				t.Errorf("%d test spawns compared, want 5", tests)
			}
		})
	}
}

// control is one pair of structured inputs from the key's controls.
type control struct {
	name          string
	first, second execlog.KeyParts
	// firstKey and secondKey are the keys the encoding gives first and second. An environment
	// entry's value enters the key as its SHA-256, so the key's form holds no raw value.
	firstKey, secondKey string
	equal               bool
}

func TestInputKeyGolden(t *testing.T) {
	t.Parallel()
	empty := execlog.EmptySHA256
	const envModeX = "609160313c9f9b5005deac76a8de5099895da3d74bd9f8fadee28fc4b0274e94"
	controls := []control{
		{
			name:      "argument_environment_boundary",
			first:     execlog.KeyParts{Args: []string{"runner", "MODE=x"}},
			second:    execlog.KeyParts{Args: []string{"runner"}, Env: []execlog.Property{{Name: "MODE", Value: "x"}}},
			firstKey:  "4939e9f57b4bf758aecfe91701d4dc32ee001f866b1b8862111516bb85352fdc",
			secondKey: envModeX,
		},
		{
			name:      "environment_platform_boundary",
			first:     execlog.KeyParts{Args: []string{"runner"}, Env: []execlog.Property{{Name: "MODE", Value: "x"}}},
			second:    execlog.KeyParts{Args: []string{"runner"}, Platform: []execlog.Property{{Name: "MODE", Value: "x"}}},
			firstKey:  envModeX,
			secondKey: "5f0b3675209ac4c2562e8e0b8225e616ef720ba63622afc1bd6ce3057fcda191",
		},
		{
			name:      "platform_input_boundary",
			first:     execlog.KeyParts{Args: []string{"runner"}, Platform: []execlog.Property{{Name: "k", Value: "v\x00" + empty}}},
			second:    execlog.KeyParts{Args: []string{"runner"}, Inputs: []execlog.Input{{Kind: execlog.InputFile, Path: "k=v", Digest: &execlog.Digest{Hash: empty}}}},
			firstKey:  "713685a8827c379e498cc4a9952d85f83793d17b6fc40e3b0c21398fd2293b2a",
			secondKey: "b18e0e70283bbb58d745d49756cde83272bfa35a0b2221fd31a13d60e59c0e61",
		},
		{
			name:      "platform_name_value_boundary",
			first:     execlog.KeyParts{Args: []string{"runner"}, Platform: []execlog.Property{{Name: "k=v", Value: "w"}}},
			second:    execlog.KeyParts{Args: []string{"runner"}, Platform: []execlog.Property{{Name: "k", Value: "v=w"}}},
			firstKey:  "c93660fea6d835b775c04f80da462b49a1eaae4857bd29e9d77483a3d2eabde0",
			secondKey: "c1413661ed0a965cfe3ca73bac9b5d3bce7d347dd35929f15f988a963b6c6721",
		},
		{
			name:      "platform_property_order",
			first:     execlog.KeyParts{Args: []string{"runner"}, Platform: []execlog.Property{{Name: "k", Value: "b"}, {Name: "k", Value: "a"}}},
			second:    execlog.KeyParts{Args: []string{"runner"}, Platform: []execlog.Property{{Name: "k", Value: "a"}, {Name: "k", Value: "b"}}},
			firstKey:  "5f42af4e0b252cd862ebb1587df0e85cda38c7fd64a8eb25ec0263091ca18320",
			secondKey: "5f42af4e0b252cd862ebb1587df0e85cda38c7fd64a8eb25ec0263091ca18320",
			equal:     true,
		},
	}
	for _, c := range controls {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			firstBytes, err := execlog.InputKeyBytes(c.first)
			if err != nil {
				t.Fatal(err)
			}
			secondBytes, err := execlog.InputKeyBytes(c.second)
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Equal(firstBytes, secondBytes) != c.equal {
				t.Errorf("the two inputs' bytes are equal: %v, want %v", !c.equal, c.equal)
			}
			first, err := execlog.InputKey(c.first)
			if err != nil {
				t.Fatal(err)
			}
			second, err := execlog.InputKey(c.second)
			if err != nil {
				t.Fatal(err)
			}
			if first != c.firstKey || second != c.secondKey {
				t.Errorf("keys %s and %s, want the table's %s and %s", first, second, c.firstKey, c.secondKey)
			}
		})
	}
	// The key of each test spawn of the real logs, which every other reader of the input key must
	// compute from the same logs. A spawn's key is the same in each shape that runs it with the
	// same inputs, served or not, with or without a cache; the two attempts of the flaky test have
	// one key, and each shard its own.
	const (
		pass    = "4c61ed773506cf981b7a22d2be97be76dafed1bd13c0e6fc747cc80df79f31ba"
		reports = "5fafcbf5ab744863e60e6e0eb193f5d444aff5b1c4e37097ab5eed90a136d6ee"
		extKey  = "97fc085f5ccf1ea66921bcbb9bf3b197cbc46607c8b4b7a30c111f037fd183a7"
		shard0  = "ccdd1dbb0870713e0e251f21931bfc46b6ec03aa3d6954a2619ac720c7447985"
		shard1  = "f89960390a0d730506e1a2012a6c083483b01b1f131c7ee71ac0eb0ed8c23bed"
		flaky   = "6b1078504f71446c82182b64936a87aa4194d1c685dcd528c4d0858c97d35d19"
	)
	goldens := []struct {
		shape, label, shard string
		// attempt is the spawn's place among the label's test spawns (and shard's), from 0.
		attempt int
		key     string
	}{
		{shape: "cold", label: "//:pass_test", key: pass},
		{shape: "cold", label: "//:reports_test", key: reports},
		{shape: "cold", label: "@@ext+//:ext_test", key: extKey},
		{shape: "disk-hit", label: "//:pass_test", key: pass},
		{shape: "disk-hit", label: "//:reports_test", key: reports},
		{shape: "disk-hit", label: "@@ext+//:ext_test", key: extKey},
		{shape: "remote-hit", label: "//:pass_test", key: pass},
		{shape: "remote-hit", label: "//:reports_test", key: reports},
		{shape: "remote-hit", label: "@@ext+//:ext_test", key: extKey},
		{shape: "failure", label: "//:fail_test", key: "869d302189cca94bcc86fdff996cda67892c41be43472481f93599d1946f008c"},
		{shape: "timeout", label: "//:timeout_test", key: "205851dd2dd83f5b049aefa68278fb93089aad811fbcc271d96f686e1e844d1a"},
		{shape: "sharded", label: "//:sharded_test", shard: "0", key: shard0},
		{shape: "sharded", label: "//:sharded_test", shard: "1", key: shard1},
		{shape: "flaky", label: "//:flaky_test", attempt: 0, key: flaky},
		{shape: "flaky", label: "//:flaky_test", attempt: 1, key: flaky},
		{shape: "audit", label: "//:pass_test", key: pass},
		{shape: "audit", label: "//:reports_test", key: reports},
		{shape: "audit", label: "@@ext+//:ext_test", key: extKey},
		{shape: "expanded", label: "//:pass_test", key: pass},
		{shape: "expanded", label: "//:reports_test", key: reports},
		{shape: "expanded", label: "@@ext+//:ext_test", key: extKey},
		{shape: "expanded", label: "//:sharded_test", shard: "0", key: shard0},
		{shape: "expanded", label: "//:sharded_test", shard: "1", key: shard1},
	}
	for _, g := range goldens {
		log := readFixture(t, g.shape)
		var spawns []*execlog.Spawn
		for _, s := range log.TestSpawns(g.label) {
			if envValue(s, "TEST_SHARD_INDEX") == g.shard {
				spawns = append(spawns, s)
			}
		}
		if g.attempt >= len(spawns) {
			t.Errorf("%s %s shard %q: %d test spawns, and the golden names spawn %d", g.shape, g.label, g.shard, len(spawns), g.attempt)
			continue
		}
		key, err := log.InputKey(spawns[g.attempt])
		if err != nil {
			t.Errorf("%s %s: %v", g.shape, g.label, err)
			continue
		}
		if key != g.key {
			t.Errorf("%s %s shard %q spawn %d: key %s, want %s", g.shape, g.label, g.shard, g.attempt, key, g.key)
		}
	}
}

// onlyKey returns the key of the label's one test spawn.
func onlyKey(t *testing.T, log *execlog.Log, label string) string {
	t.Helper()
	spawns := log.TestSpawns(label)
	if len(spawns) != 1 {
		t.Fatalf("%s has %d test spawns, want 1", label, len(spawns))
	}
	key, err := log.InputKey(spawns[0])
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func TestInputKeySameForColdAndAudit(t *testing.T) {
	t.Parallel()
	cold, audit := readFixture(t, "cold"), readFixture(t, "audit")
	for _, label := range []string{"//:pass_test", "//:reports_test", "@@ext+//:ext_test"} {
		coldKey, auditKey := onlyKey(t, cold, label), onlyKey(t, audit, label)
		if coldKey != auditKey {
			t.Errorf("%s: the cold run's key %s and the audit run's %s differ", label, coldKey, auditKey)
		}
	}
	// The served run's spawn carries the same inputs, so a key computed from it would match too;
	// the upload computes none for a served result, which no index row records, but the equality
	// shows the cache flags leave the spawn's inputs alone.
	served := readFixture(t, "remote-hit")
	if a, b := onlyKey(t, cold, "//:pass_test"), onlyKey(t, served, "//:pass_test"); a != b {
		t.Errorf("//:pass_test: the cold run's key %s and the remote hit's %s differ", a, b)
	}
}

func TestInputKeyShardsDiffer(t *testing.T) {
	t.Parallel()
	log := readFixture(t, "sharded")
	spawns := log.TestSpawns("//:sharded_test")
	if len(spawns) != 2 {
		t.Fatalf("%d test spawns, want 2", len(spawns))
	}
	keys := map[string]string{}
	for _, s := range spawns {
		key, err := log.InputKey(s)
		if err != nil {
			t.Fatal(err)
		}
		keys[envValue(s, "TEST_SHARD_INDEX")] = key
	}
	if len(keys) != 2 || keys["0"] == "" || keys["1"] == "" || keys["0"] == keys["1"] {
		t.Fatalf("keys by shard index: %v, want two that differ", keys)
	}
	// Their arguments, platform and inputs are the same; their environments differ in the shard
	// index, in each shard's own temporary directory, and in the paths of each shard's own testlogs
	// directory.
	a, b := log.KeyParts(spawns[0]), log.KeyParts(spawns[1])
	if !slices.Equal(a.Args, b.Args) || !slices.Equal(a.Platform, b.Platform) || !slices.Equal(a.Inputs, b.Inputs) {
		t.Errorf("the shards differ outside their environments")
	}
	differs := 0
	for i := range a.Env {
		if i >= len(b.Env) || a.Env[i].Name != b.Env[i].Name {
			t.Fatalf("the shards' environments name different variables: %v and %v", a.Env, b.Env)
		}
		if a.Env[i].Value == b.Env[i].Value {
			continue
		}
		differs++
		t.Logf("%s: %q and %q", a.Env[i].Name, a.Env[i].Value, b.Env[i].Value)
		if name := a.Env[i].Name; name != "TEST_SHARD_INDEX" && name != "TEST_TMPDIR" && !strings.Contains(a.Env[i].Value, "/shard_") {
			t.Errorf("%s differs between the shards: %q and %q", name, a.Env[i].Value, b.Env[i].Value)
		}
	}
	if differs == 0 {
		t.Error("the shards' environments are the same")
	}
}

func TestInputKeyMissingDigestIsTheEmptyFile(t *testing.T) {
	t.Parallel()
	// The runfiles tree of capture-ext's test holds no file of capture-ws, so Bazel's log gives it
	// <tree>/_main/.runfile, an empty file with no digest (SpawnLogReconstructor).
	log := readFixture(t, "cold")
	spawns := log.TestSpawns("@@ext+//:ext_test")
	if len(spawns) != 1 {
		t.Fatalf("%d test spawns of @@ext+//:ext_test, want 1", len(spawns))
	}
	spawn := spawns[0]
	inputs := log.Inputs(spawn)
	missing := slices.IndexFunc(inputs, func(in execlog.Input) bool { return in.Kind == execlog.InputFile && in.Digest == nil })
	if missing < 0 || !strings.HasSuffix(inputs[missing].Path, "/_main/.runfile") {
		t.Fatalf("the cold run's @@ext+//:ext_test spawn has no _main/.runfile input with no digest: %+v", inputs)
	}
	withDigest := func(hash string) string {
		p := log.KeyParts(spawn)
		p.Inputs[missing].Digest = &execlog.Digest{Hash: hash}
		key, err := execlog.InputKey(p)
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
	key, err := log.InputKey(spawn)
	if err != nil {
		t.Fatal(err)
	}
	if empty := withDigest(execlog.EmptySHA256); key != empty {
		t.Errorf("the key with the digest omitted is %s, and with the empty file's digest %s", key, empty)
	}
	if other := withDigest(hexOf("a")); key == other {
		t.Errorf("the key does not change when the omitted digest is another file's: %s", key)
	}
}

func TestCutLogReadsWhatItHolds(t *testing.T) {
	t.Parallel()
	cold := readFixture(t, "cold")
	if cold.Cut != nil {
		t.Fatalf("the whole cold log reads as cut: %v", cold.Cut)
	}
	t.Run("cut inside an entry", func(t *testing.T) {
		t.Parallel()
		cut := readFixture(t, "cut")
		if cut.Cut == nil || !errors.Is(cut.Cut, io.ErrUnexpectedEOF) {
			t.Fatalf("Cut = %v, want a cut entry", cut.Cut)
		}
		last := cold.Spawns[len(cold.Spawns)-1]
		if cut.Entries != last.Entry {
			t.Errorf("%d whole entries, want the %d before the cold log's last spawn", cut.Entries, last.Entry)
		}
		if len(cut.Spawns) != len(cold.Spawns)-1 {
			t.Fatalf("%d spawns, want the cold log's %d but its last", len(cut.Spawns), len(cold.Spawns))
		}
		for i, s := range cut.Spawns {
			c := &cold.Spawns[i]
			if s.Entry != c.Entry || s.TargetLabel != c.TargetLabel || s.Mnemonic != c.Mnemonic || !slices.Equal(inputsOf(cut, &cut.Spawns[i]), inputsOf(cold, c)) {
				t.Errorf("spawn %d is %s %s at entry %d, and the cold log's is %s %s at entry %d", i, s.Mnemonic, s.TargetLabel, s.Entry, c.Mnemonic, c.TargetLabel, c.Entry)
			}
			if s.Mnemonic != execlog.TestRunnerMnemonic || s.IsTestXMLGeneration() {
				continue
			}
			got, err := cut.InputKey(&cut.Spawns[i])
			if err != nil {
				t.Fatal(err)
			}
			want, err := cold.InputKey(c)
			if err != nil {
				t.Fatal(err)
			}
			if got != want {
				t.Errorf("%s: key %s in the cut log and %s in the whole one", s.TargetLabel, got, want)
			}
		}
		if cut.Cut.Offset <= 0 {
			t.Errorf("Cut.Offset %d", cut.Cut.Offset)
		}
	})
	t.Run("cut inside the zstd stream", func(t *testing.T) {
		t.Parallel()
		data, err := os.ReadFile(fixture("cold"))
		if err != nil {
			t.Fatal(err)
		}
		log, err := execlog.Read(bytes.NewReader(data[:len(data)/2]))
		if err != nil {
			t.Fatalf("a log cut inside its zstd frame is an error: %v", err)
		}
		if log.Cut == nil || !errors.Is(log.Cut, io.ErrUnexpectedEOF) {
			t.Fatalf("Cut = %v, want a cut", log.Cut)
		}
		if log.Entries > cold.Entries {
			t.Errorf("%d entries from half the log, and the whole log has %d", log.Entries, cold.Entries)
		}
	})
	t.Run("no zstd stream", func(t *testing.T) {
		t.Parallel()
		if _, err := execlog.Read(strings.NewReader("not a zstd stream at all")); err == nil {
			t.Fatal("bytes that are no zstd stream read as a log")
		}
	})
}

// OutputFiles gives each output's size, which the replay (tools/bazelci/cmd/bazel-replay) prices:
// the baseline variant's //:datadir writes one file into its directory output, which
// //:inputs_test reads through its runfiles, and the test's test.xml spawn writes test.xml.
func TestOutputFilesCarryTheirDigests(t *testing.T) {
	t.Parallel()
	log := readFixture(t, "variants/baseline")
	type file struct {
		path string
		size int64
	}
	var datadir, xml, test []file
	for i := range log.Spawns {
		s := &log.Spawns[i]
		var files []file
		for _, o := range s.OutputFiles {
			if o.Digest == nil || o.Kind != execlog.InputFile {
				t.Fatalf("%s %s: output %+v has no file digest", s.TargetLabel, s.Mnemonic, o)
			}
			files = append(files, file{o.Path, o.Digest.SizeBytes})
		}
		switch {
		case s.TargetLabel == "//:datadir":
			datadir = files
		case s.IsTestXMLGeneration():
			xml = files
		default:
			test = files
			if len(s.Outputs) == 0 {
				t.Errorf("the test spawn lists no output")
			}
		}
	}
	want := map[string][]file{
		"datadir":  {{"bazel-out/k8-fastbuild/bin/datadir/one.txt", 8}},
		"test.xml": {{"bazel-out/k8-fastbuild/testlogs/inputs_test/test.xml", 549}},
		// The test spawn lists its outputs by path alone (Bazel moves them after the spawn).
		"test": nil,
	}
	for name, got := range map[string][]file{"datadir": datadir, "test.xml": xml, "test": test} {
		if !slices.Equal(got, want[name]) {
			t.Errorf("%s: output files %v, want %v", name, got, want[name])
		}
	}
}

// variant reads //:inputs_test's test spawn from the variant's real run
// (tools/bazelci/testdata/bazel/variants/<name>, `bazel-capture bazel`), with its log and key.
func variant(t *testing.T, name string) (*execlog.Log, *execlog.Spawn, string) {
	t.Helper()
	log := readFixture(t, "variants/"+name)
	spawns := log.TestSpawns("//:inputs_test")
	if len(spawns) != 1 {
		t.Fatalf("variant %s: %d test spawns of //:inputs_test, want 1", name, len(spawns))
	}
	key, err := log.InputKey(spawns[0])
	if err != nil {
		t.Fatalf("variant %s: %v", name, err)
	}
	return log, spawns[0], key
}

func TestInputKeySameForCachedAndUncachedRun(t *testing.T) {
	t.Parallel()
	// One test, run cold, served by the disk cache after bazel clean, and in the daily audit mode.
	_, _, cold := variant(t, "baseline")
	_, cached, cachedKey := variant(t, "cached")
	_, audit, auditKey := variant(t, "audit")
	if !cached.CacheHit || audit.CacheHit || audit.Digest != nil {
		t.Errorf("the cached run's spawn has cache_hit %v; the audit run's has cache_hit %v and digest %v", cached.CacheHit, audit.CacheHit, audit.Digest)
	}
	if cachedKey != cold || auditKey != cold {
		t.Errorf("keys: cold %s, cached %s, audit %s; want one key", cold, cachedKey, auditKey)
	}
	// The same holds for Bazel 9.3.3's runs of the capture workspace.
	for _, label := range []string{"//:pass_test", "//:reports_test", "@@ext+//:ext_test"} {
		keys := map[string]string{}
		for _, shape := range []string{"cold", "disk-hit", "audit"} {
			keys[shape] = onlyKey(t, readFixture(t, bazel9+shape), label)
		}
		if keys["cold"] != keys["disk-hit"] || keys["cold"] != keys["audit"] {
			t.Errorf("Bazel 9.3.3 %s: keys %v, want one key", label, keys)
		}
	}
}

func TestInputKeyChangesWithEachInput(t *testing.T) {
	t.Parallel()
	baseLog, base, baseKey := variant(t, "baseline")
	baseParts := baseLog.KeyParts(base)
	// Each row is one real run that changes one input of //:inputs_test from the baseline's
	// (testdata/capture-ws/variant.bzl, inputs_test.sh, --test_env): section names the one part of
	// the key that differs, and for an input, the kind and path suffix of a record that changed.
	rows := []struct {
		name, section string
		kind          execlog.InputKind
		suffix        string
	}{
		{"source-content", "inputs", execlog.InputFile, "/_main/inputs_test.sh"},
		{"data-file", "inputs", execlog.InputFile, "/_main/datadir/two.txt"},
		{"empty-directory", "inputs", execlog.InputDirectory, "/_main/emptydir"},
		{"symlink-target", "inputs", execlog.InputSymlink, "/_main/dangling"},
		{"runfiles-mapping", "inputs", execlog.InputRunfilesSymlink, "/_main/mapped.txt"},
		{"empty-file", "inputs", execlog.InputFile, "/_main/empty.txt"},
		{"argument", "args", "", ""},
		{"environment", "env", "", ""},
		{"platform", "platform", "", ""},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			log, s, key := variant(t, row.name)
			if key == baseKey {
				t.Fatalf("the key %s did not change", key)
			}
			parts := log.KeyParts(s)
			differs := map[string]bool{
				"args":     !slices.Equal(parts.Args, baseParts.Args),
				"env":      !slices.Equal(parts.Env, baseParts.Env),
				"platform": !slices.Equal(parts.Platform, baseParts.Platform),
				"inputs":   !slices.Equal(inputsOf(log, s), inputsOf(baseLog, base)),
			}
			for section, d := range differs {
				if d != (section == row.section) {
					t.Errorf("section %s differs: %v, and the run changes only %s", section, d, row.section)
				}
			}
			if row.kind == "" {
				return
			}
			old, changed := map[expanded]bool{}, []expanded{}
			for _, e := range inputsOf(baseLog, base) {
				old[e] = true
			}
			for _, e := range inputsOf(log, s) {
				if !old[e] {
					changed = append(changed, e)
				}
			}
			if !slices.ContainsFunc(changed, func(e expanded) bool { return e.kind == row.kind && strings.HasSuffix(e.path, row.suffix) }) {
				t.Errorf("no %s record at *%s changed; the new records are %+v", row.kind, row.suffix, changed)
			}
		})
	}
}

// Read checks each reference an entry holds as it reads the entry, so a log whose input sets,
// symlink entry sets or spawns name an entry it does not hold before them, or an entry of another
// kind, is an error of Read, before any spawn's inputs are expanded.
func TestReadRefusesADanglingReference(t *testing.T) {
	t.Parallel()
	invocation := pb{}.msg(2, pb{}.str(1, "SHA-256").str(2, "_main").str(4, "dangling"))
	rows := []struct {
		name    string
		entries []pb
		want    string
	}{
		{"an input set's input", []pb{invocation, inputSetEntry(2, []uint64{1}, nil), spawnEntry("//:t", 2, 0)}, "the input 1 it refers to is missing"},
		{"an input set's transitive set", []pb{invocation, fileEntry(1, "a", hexOf("a")), inputSetEntry(3, []uint64{1}, []uint64{2}), spawnEntry("//:t", 3, 0)}, "the input set 2 it refers to is missing"},
		{"an input set no spawn names", []pb{invocation, inputSetEntry(2, []uint64{1}, nil)}, "the input 1 it refers to is missing"},
		{"an input written after the set", []pb{invocation, inputSetEntry(2, []uint64{1}, nil), fileEntry(1, "a", hexOf("a")), spawnEntry("//:t", 2, 0)}, "the input 1 it refers to is missing"},
		{"an input set taken as an input", []pb{invocation, fileEntry(1, "a", hexOf("a")), inputSetEntry(2, []uint64{1}, nil), inputSetEntry(3, []uint64{2}, nil), spawnEntry("//:t", 3, 0)}, "entry 2, which it refers to as an input, is a"},
		{"a spawn's input set", []pb{invocation, fileEntry(1, "a", hexOf("a")), spawnEntry("//:t", 2, 0)}, "the input set 2 it refers to is missing"},
		{"a spawn's tool set", []pb{invocation, fileEntry(1, "a", hexOf("a")), inputSetEntry(2, []uint64{1}, nil), spawnEntry("//:t", 2, 3)}, "the input set 3 it refers to is missing"},
		{"a symlink entry set's target", []pb{invocation, pb{}.uint(1, 2).msg(9, pb{}.msg(1, pb{}.str(1, "link").uint(2, 1)))}, "the input 1 it refers to is missing"},
		{"a symlink entry set's transitive set", []pb{invocation, pb{}.uint(1, 2).msg(9, pb{}.packed(2, 1))}, "the symlink entry set 1 it refers to is missing"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			log, err := execlog.Read(bytes.NewReader(encodeLog(t, row.entries...)))
			if err == nil || !strings.Contains(err.Error(), row.want) {
				t.Fatalf("Read: log %v, error %v; want an error naming %q", log != nil, err, row.want)
			}
		})
	}
}

func TestInputKeyRefusesWhatItDoesNotKnow(t *testing.T) {
	t.Parallel()
	invocation := pb{}.msg(2, pb{}.str(1, "SHA-256").str(2, "_main").str(4, "unknown"))
	rows := []struct {
		name    string
		entries []pb
		// unknown is what the reader must name; "" for a log it knows whole.
		unknown string
	}{
		{"a log it knows", []pb{invocation, fileEntry(1, "a", hexOf("a")), inputSetEntry(2, []uint64{1}, nil), spawnEntry("//:t", 2, 0)}, ""},
		{"an entry type", []pb{invocation, pb{}.uint(1, 1).msg(11, pb{}.str(1, "x")), fileEntry(2, "a", hexOf("a")), inputSetEntry(3, []uint64{2}, nil), spawnEntry("//:t", 3, 0)}, "ExecLogEntry field 11"},
		{"a spawn field", []pb{invocation, fileEntry(1, "a", hexOf("a")), inputSetEntry(2, []uint64{1}, nil), pb{}.msg(7, pb{}.str(1, "run").uint(4, 2).str(7, "//:t").str(8, "Synthetic").str(30, "new"))}, "Spawn field 30"},
		{"a file field", []pb{invocation, pb{}.uint(1, 1).msg(3, pb{}.str(1, "a").str(9, "new")), inputSetEntry(2, []uint64{1}, nil), spawnEntry("//:t", 2, 0)}, "File field 9"},
		{"an output case", []pb{invocation, fileEntry(1, "a", hexOf("a")), inputSetEntry(2, []uint64{1}, nil), pb{}.msg(7, pb{}.str(1, "run").uint(4, 2).str(7, "//:t").str(8, "Synthetic").msg(6, pb{}.str(9, "x")))}, "Output field 9"},
		{"a reserved input set field of an older log", []pb{invocation, fileEntry(1, "a", hexOf("a")), pb{}.uint(1, 2).msg(6, pb{}.packed(5, 1).uint(1, 7)), spawnEntry("//:t", 2, 0)}, "InputSet field 1"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			log, err := execlog.Read(bytes.NewReader(encodeLog(t, row.entries...)))
			if err != nil {
				t.Fatalf("the log does not read: %v", err)
			}
			if len(log.Spawns) == 0 {
				t.Fatal("no spawn")
			}
			for i := range log.Spawns {
				key, err := log.InputKey(&log.Spawns[i])
				switch {
				case row.unknown == "" && err != nil:
					t.Errorf("%s: %v", log.Spawns[i].TargetLabel, err)
				case row.unknown != "" && (err == nil || !strings.Contains(err.Error(), row.unknown)):
					t.Errorf("%s: key %q, error %v; want no key and an error naming %s", log.Spawns[i].TargetLabel, key, err, row.unknown)
				}
			}
		})
	}
}

func TestExecutedDurationUsesCapturedMetricsNotCacheLookup(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		shape string
		want  time.Duration
		timed bool
	}{
		{"cold", 218 * time.Millisecond, true},
		{bazel9 + "cold", 58 * time.Millisecond, true},
		{"disk-hit", 0, false},
		{"remote-hit", 0, false},
	} {
		log := readFixture(t, tc.shape)
		found := false
		for i := range log.Spawns {
			s := &log.Spawns[i]
			if s.TargetLabel != "//:gen" {
				continue
			}
			found = true
			if got, timed := s.ExecutedDuration(); got != tc.want || timed != tc.timed {
				t.Errorf("%s: executed duration %v, measured %v; want %v and %v", tc.shape, got, timed, tc.want, tc.timed)
			}
		}
		if !found {
			t.Fatalf("%s has no genrule", tc.shape)
		}
	}
	// No metrics is not an executed zero; presence of an empty Duration is.
	for _, measured := range []bool{false, true} {
		spawn := pb{}.str(7, "//:t").str(8, "Synthetic")
		if measured {
			spawn = spawn.msg(18, pb{}.msg(1, pb{}))
		}
		log, err := execlog.Read(bytes.NewReader(encodeLog(t, pb{}.msg(7, spawn))))
		if err != nil {
			t.Fatal(err)
		}
		if d, ok := log.Spawns[0].ExecutedDuration(); d != 0 || ok != measured {
			t.Fatalf("measured zero=%v: duration %v, measured %v", measured, d, ok)
		}
	}
}

func TestRunfilesInputsKeepWinningSourceExecPaths(t *testing.T) {
	t.Parallel()
	const tree = "bazel-out/k8-fastbuild/bin/tool.runfiles"
	// Equal bytes cannot identify the winning source. Artifacts replace symlinks, root symlinks
	// replace artifacts, and a directory symlink preserves each child's original exec path.
	data := encodeLog(t,
		pb{}.msg(2, pb{}.str(1, "SHA-256").str(2, "_main").str(4, "sources")),
		fileEntry(1, "symlink-source", hexOf("a")),
		fileEntry(2, "bazel-out/k8-fastbuild/bin/pkg/artifact", hexOf("a")),
		fileEntry(3, "bazel-out/k8-fastbuild/bin/pkg/root", hexOf("a")),
		fileEntry(4, "root-source", hexOf("a")),
		pb{}.uint(1, 5).msg(4, pb{}.str(1, "built-dir").msg(2, pb{}.str(1, "nested/file").msg(2, digestMsg(hexOf("a"))))),
		inputSetEntry(6, []uint64{2, 3}, nil),
		pb{}.uint(1, 7).msg(9, pb{}.
			msg(1, pb{}.str(1, "pkg/artifact").uint(2, 1)).
			msg(1, pb{}.str(1, "pkg/link").uint(2, 1)).
			msg(1, pb{}.str(1, "pkg/dir").uint(2, 5))),
		pb{}.uint(1, 8).msg(9, pb{}.msg(1, pb{}.str(1, "_main/pkg/root").uint(2, 4))),
		pb{}.uint(1, 9).msg(10, pb{}.str(1, tree).uint(2, 6).uint(3, 7).uint(4, 8).
			str(5, "pkg/empty").msg(6, pb{}.str(1, "repo-map-source").msg(2, digestMsg(hexOf("a"))))),
		inputSetEntry(10, []uint64{9}, nil),
		spawnEntry("//:sources", 10, 0),
	)
	log, err := execlog.Read(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		tree + "/_main/pkg/artifact":        "bazel-out/k8-fastbuild/bin/pkg/artifact",
		tree + "/_main/pkg/root":            "root-source",
		tree + "/_main/pkg/link":            "symlink-source",
		tree + "/_main/pkg/dir":             "built-dir",
		tree + "/_main/pkg/dir/nested/file": "built-dir/nested/file",
		tree + "/_main/pkg/empty":           "",
		tree + "/_repo_mapping":             "repo-map-source",
	}
	parts := log.KeyParts(&log.Spawns[0])
	before, err := execlog.InputKeyBytes(parts)
	if err != nil {
		t.Fatal(err)
	}
	for i, in := range parts.Inputs {
		if in.Kind != execlog.InputFile && in.Kind != execlog.InputDirectory && in.Kind != execlog.InputSymlink {
			continue
		}
		source, ok := want[in.Path]
		if !ok || in.Source != source {
			t.Errorf("input %s came from %q, want %q (expected=%v)", in.Path, in.Source, source, ok)
		}
		delete(want, in.Path)
		parts.Inputs[i].Source = "metadata-does-not-enter-the-key"
	}
	if len(want) != 0 {
		t.Errorf("the decoder omitted runfiles inputs %v", want)
	}
	after, err := execlog.InputKeyBytes(parts)
	if err != nil || !bytes.Equal(before, after) {
		t.Errorf("source provenance changed input-key bytes: %v", err)
	}
}

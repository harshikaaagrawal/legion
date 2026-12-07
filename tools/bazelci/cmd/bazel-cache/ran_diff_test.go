package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/sjawhar/legion/tools/bazelci/execlog"
)

// The committed variants hold real compact logs but no build events. Give each the started
// event for its own UUID. ran --diff needs no test reports or target-status events.
func ranVariant(t *testing.T, name string) string {
	t.Helper()
	dir := t.TempDir()
	data, err := os.ReadFile(testdata("bazel", "variants", name, "execution-log.binpb.zst"))
	if err != nil {
		t.Fatal(err)
	}
	log, err := execlog.Read(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "execution-log.binpb.zst"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	started := fmt.Sprintf("{\"id\":{\"started\":{}},\"started\":{\"uuid\":%q}}\n", log.Invocation.ID)
	if err := os.WriteFile(filepath.Join(dir, "bep.json"), []byte(started), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestRanDiffNamesTheDifferingValue(t *testing.T) {
	base := ranVariant(t, "baseline")
	for _, row := range []struct {
		variant, part string
		values        []string
	}{
		{"argument", "argument[", []string{`"--mode=a"`, `"--mode=b"`}},
		{"environment", `environment["CAPTURE_VARIANT"]`, []string{fmt.Sprintf("%x", sha256.Sum256([]byte("a"))), fmt.Sprintf("%x", sha256.Sum256([]byte("b")))}},
		{"platform", `platform["capture-variant"]`, []string{`["capture-variant","a"]`, `["capture-variant","b"]`}},
		{"source-content", "inputs_test.sh", []string{`["file",`}},
		{"symlink-target", "/_main/dangling", []string{`["symlink",`, `"target-a"`, `"target-b"`}},
		{"runfiles-mapping", "/_main/mapped.txt", []string{`["runfiles_symlink",`, `"link_a.txt"`, `"link_b.txt"`}},
		{"data-file", "/_main/datadir/two.txt", []string{`["file",`, "old=null"}},
		{"empty-directory", "/_main/emptydir", []string{`["directory",`, "old=null"}},
		{"empty-file", "/_main/empty.txt", []string{`["file",`, execlog.EmptySHA256, "old=null"}},
	} {
		t.Run(row.variant, func(t *testing.T) {
			current := ranVariant(t, row.variant)
			r := runRan(t, "--diff", base, current)
			r.require(t, 1, "//:inputs_test", "TestRunner")
			var detail string
			for _, line := range strings.Split(r.out, "\n") {
				if strings.Contains(line, row.part) && strings.Contains(line, "old=") && strings.Contains(line, "new=") {
					detail += line + "\n"
				}
			}
			if detail == "" {
				t.Fatalf("no old/new value for %s:\n%s", row.part, r.out)
			}
			for _, value := range row.values {
				if !strings.Contains(detail, value) {
					t.Errorf("the differing %s value omits %q:\n%s", row.part, value, detail)
				}
			}
			if row.variant == "platform" {
				// A record is a [name,value] tuple, so its value stays beside its name whatever Go
				// calls execlog.Property's fields.
				want := `  platform["capture-variant"] old=[["capture-variant","a"]] new=[["capture-variant","b"]]`
				if !slices.Contains(strings.Split(r.out, "\n"), want) {
					t.Errorf("no line is the platform record difference %s:\n%s", want, r.out)
				}
			}
			if row.variant == "source-content" {
				// A changed file must name both content digests, not just its path or action key.
				for _, dir := range []string{base, current} {
					log, err := execlog.ReadFile(filepath.Join(dir, "execution-log.binpb.zst"))
					if err != nil {
						t.Fatal(err)
					}
					for _, in := range log.Inputs(log.TestSpawns("//:inputs_test")[0]) {
						if in.Kind == execlog.InputFile && strings.HasSuffix(in.Path, "/_main/inputs_test.sh") && !strings.Contains(detail, in.Digest.Hash) {
							t.Errorf("the file difference omits content digest %s:\n%s", in.Digest.Hash, detail)
						}
					}
				}
			}
		})
	}
}

func TestRanDiffComparesKeysNotExecutionResults(t *testing.T) {
	base := ranVariant(t, "baseline")
	for _, name := range []string{"cached", "audit"} {
		runRan(t, "--diff", base, ranVariant(t, name)).require(t, 0)
	}
	// Real paired results directories and the native runner layout use the same reader.
	runRan(t, "--diff", onRunner(t, "cold"), testdata("bazel", "remote-hit")).require(t, 0)
	pass, fail := testdata("uploads", "flip-pass", "results"), testdata("uploads", "flip-fail", "results")
	// The test action's key is equal, but Bazel's XML-generation spawn reads a different log
	// and exit code. Comparing every spawn must retain that input difference.
	runRan(t, "--diff", pass, fail).require(t, 1, "test.xml", "test.log", `old="0" new="1"`)
	runRan(t, "--diff", pass, testdata("uploads", "daily-fail", "results")).require(t, 1, "test.log")
}

// A job's downloaded bazel-results-* artifact stands for each invocation directory in it, and the
// job's request record at its root (newJob's s3-requests.jsonl) is no invocation: two jobs'
// artifacts compare their captured invocations and name the differing argument.
func TestRanDiffReadsJobsResultsArtifacts(t *testing.T) {
	job := func(variant string) string {
		j := newJob(t, "shard-x64-0", 1)
		copyDir(t, ranVariant(t, variant), filepath.Join(j.results, "inputs-0000"))
		return j.results
	}
	runRan(t, "--diff", job("baseline"), job("argument")).require(t, 1, `target "//:inputs_test"`, `old="--mode=a" new="--mode=b"`)
}

func TestRanDiffPreservesEverySpawnAndOccurrence(t *testing.T) {
	base, arg := ranVariant(t, "baseline"), ranVariant(t, "argument")
	env, platform := ranVariant(t, "environment"), ranVariant(t, "platform")
	// Directory order cannot pair unrelated same-label actions or change an equal multiset.
	runRan(t, "--diff", base, "--diff", arg, arg, base).require(t, 0)
	// Keeping just the last spawn or one key per label would miss this replaced occurrence.
	runRan(t, "--diff", arg, "--diff", base, base, base).require(t, 1, `"--mode=b"`, `"--mode=a"`)
	missing := runRan(t, "--diff", base, "--diff", base, base)
	missing.require(t, 1, "missing", "count old=1 new=0", "//:inputs_test")
	extra := runRan(t, "--diff", base, base, base)
	extra.require(t, 1, "extra", "count old=0 new=1", "//:inputs_test")
	// Two residual keys for one action have no unique pairing. Name all four unmatched keys.
	ambiguous := runRan(t, "--diff", base, "--diff", arg, env, platform)
	ambiguous.require(t, 1, "missing", "extra", `"--mode=a"`, `"--mode=b"`, "CAPTURE_VARIANT", "capture-variant")
	_, testActions, found := strings.Cut(ambiguous.out, `target "//:inputs_test"`)
	if !found {
		t.Fatal("the comparison omitted the test target")
	}
	testActions, _, _ = strings.Cut(testActions, "\ntarget ")
	if strings.Count(testActions, "missing input_key") != 2 || strings.Count(testActions, "extra input_key") != 2 {
		t.Errorf("the ambiguous test actions were paired or lost:\n%s", testActions)
	}
	// A missing/extra target is a spawn difference, even when the other targets match.
	runRan(t, "--diff", testdata("bazel", "cold"), testdata("bazel", "failure")).require(t, 1, "missing", "extra", "//:pass_test", "//:fail_test")
}

func TestRanDiffKeepsConfigurationsWithTheSameLabel(t *testing.T) {
	base, arg := ranVariant(t, "baseline"), ranVariant(t, "argument")
	second := func(name string) string {
		dir := ranVariant(t, name)
		editRanSpawns(t, dir, func(fields [][]byte) [][]byte {
			// Add a configuration-specific output to each spawn, retaining its captured outputs.
			return append(fields, ranBytesField(6, ranBytesField(4, []byte("bazel-out/second-config/result"))))
		})
		return dir
	}
	other, changed := second("baseline"), second("argument")
	runRan(t, "--diff", base, "--diff", other, other, base).require(t, 0)
	// The unchanged configuration is last on both sides. It must not overwrite the changed one.
	r := runRan(t, "--diff", other, "--diff", base, changed, base)
	r.require(t, 1, "second-config/result", `"--mode=a"`, `"--mode=b"`)
	// Moving an action to another configuration is missing/extra, not an arbitrary value pair.
	runRan(t, "--diff", base, arg, changed).require(t, 1, "missing", "extra", "second-config/result")
}

func TestRanDiffCanonicalOrderAndEnvironmentPrivacy(t *testing.T) {
	base, reordered := ranVariant(t, "baseline"), ranVariant(t, "baseline")
	for _, dir := range []string{base, reordered} {
		editRanSpawns(t, dir, func(fields [][]byte) [][]byte {
			// A second platform property makes property-order changes observable.
			fields = append(fields, ranBytesField(3, ranBytesField(1, append(ranBytesField(1, []byte("second")), ranBytesField(2, []byte("value"))...))))
			return fields
		})
	}
	editRanSpawns(t, reordered, func(fields [][]byte) [][]byte {
		reverseRanNumber(fields, 2) // Environment variables.
		reverseRanNumber(fields, 3) // Platform messages, merged by the protobuf reader.
		return fields
	})
	editRanMessages(t, reordered, 6, func(fields [][]byte) [][]byte {
		for i, field := range fields {
			n, _, tag := protowire.ConsumeTag(field)
			if n != 5 {
				continue
			}
			packed, size := protowire.ConsumeBytes(field[tag:])
			if size < 0 {
				t.Fatal(protowire.ParseError(size))
			}
			var ids [][]byte
			for len(packed) > 0 {
				_, size := protowire.ConsumeVarint(packed)
				if size < 0 {
					t.Fatal(protowire.ParseError(size))
				}
				ids = append(ids, packed[:size])
				packed = packed[size:]
			}
			slices.Reverse(ids)
			fields[i] = ranBytesField(5, bytes.Join(ids, nil))
		}
		return fields
	})
	runRan(t, "--diff", base, reordered).require(t, 0)
	// Arguments remain ordered, even though environment variables and properties do not.
	editRanSpawns(t, reordered, func(fields [][]byte) [][]byte {
		reverseRanNumber(fields, 1)
		return fields
	})
	runRan(t, "--diff", base, reordered).require(t, 1, "argument[")

	const secret = "not-a-real-credential-for-ran-diff"
	private := ranVariant(t, "baseline")
	editRanSpawns(t, private, func(fields [][]byte) [][]byte {
		return append(fields, ranBytesField(2, append(ranBytesField(1, []byte("CACHE_TOKEN")), ranBytesField(2, []byte(secret))...)))
	})
	r := runRan(t, "--diff", ranVariant(t, "baseline"), private)
	r.require(t, 1, `environment["CACHE_TOKEN"]`, fmt.Sprintf("%x", sha256.Sum256([]byte(secret))))
	if strings.Contains(r.out, secret) {
		t.Fatal("the difference disclosed the environment's raw credential")
	}
	// Missing/extra diagnostics must use the same hashed environment representation.
	r = runRan(t, "--diff", private, "--diff", private, ranVariant(t, "baseline"))
	r.require(t, 1, "CACHE_TOKEN")
	if strings.Contains(r.out, secret) {
		t.Fatal("the unmatched-spawn diagnostic disclosed the environment's raw credential")
	}
}

func TestRanDiffRefusesInvalidInvocationsAndKeys(t *testing.T) {
	base := testdata("bazel", "cold")
	cut, two := t.TempDir(), t.TempDir()
	nativePair(t, cut, testdata("bazel", "cold", "bep.json"), testdata("bazel", "cut", "execution-log.binpb.zst"))
	nativePair(t, two, testdata("bazel", "cold", "bep.json"), testdata("bazel", "remote-hit", "execution-log.binpb.zst"))
	for _, bad := range []string{cut, two} {
		for _, args := range [][]string{{"--diff", bad, base}, {"--diff", base, bad}} {
			runRan(t, args...).require(t, 1, bad)
		}
	}
	unknown := ranVariant(t, "baseline")
	editRanSpawns(t, unknown, func(fields [][]byte) [][]byte {
		return append(fields, ranBytesField(30, []byte("new field")))
	})
	runRan(t, "--diff", unknown, unknown).require(t, 1, "Spawn field 30")
	runRan(t, "--diff", base, "--compare", "unused", base).require(t, 2, "--diff", "--compare")
	runRan(t, "--diff", base).require(t, 2)
}

// The helpers below mutate captured protobufs only for order, ambiguity and refusal controls.
// Every command still reads the resulting files through bep.ReadInvocation and execlog.Read.
func editRanSpawns(t *testing.T, dir string, edit func([][]byte) [][]byte) {
	t.Helper()
	editRanMessages(t, dir, 7, edit)
}

func editRanMessages(t *testing.T, dir string, kind protowire.Number, edit func([][]byte) [][]byte) {
	t.Helper()
	path := filepath.Join(dir, "execution-log.binpb.zst")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := dec.DecodeAll(data, nil)
	dec.Close()
	if err != nil {
		t.Fatal(err)
	}
	var out []byte
	for len(raw) > 0 {
		entry, n := protowire.ConsumeBytes(raw)
		if n < 0 {
			t.Fatal(protowire.ParseError(n))
		}
		raw = raw[n:]
		fields := ranWireFields(t, entry)
		for i, f := range fields {
			num, typ, n := protowire.ConsumeTag(f)
			if num != kind || typ != protowire.BytesType {
				continue
			}
			payload, n := protowire.ConsumeBytes(f[n:])
			if n < 0 {
				t.Fatal(protowire.ParseError(n))
			}
			fields[i] = ranBytesField(kind, bytes.Join(edit(ranWireFields(t, payload)), nil))
		}
		out = protowire.AppendBytes(out, bytes.Join(fields, nil))
	}
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer enc.Close()
	if err := os.WriteFile(path, enc.EncodeAll(out, nil), 0o644); err != nil {
		t.Fatal(err)
	}
}

func ranWireFields(t *testing.T, msg []byte) [][]byte {
	t.Helper()
	var fields [][]byte
	for len(msg) > 0 {
		_, _, n := protowire.ConsumeField(msg)
		if n < 0 {
			t.Fatal(protowire.ParseError(n))
		}
		fields = append(fields, msg[:n])
		msg = msg[n:]
	}
	return fields
}

func ranBytesField(n protowire.Number, value []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(nil, n, protowire.BytesType), value)
}

func reverseRanNumber(fields [][]byte, number protowire.Number) {
	var positions []int
	for i, field := range fields {
		n, _, _ := protowire.ConsumeTag(field)
		if n == number {
			positions = append(positions, i)
		}
	}
	for i, j := 0, len(positions)-1; i < j; i, j = i+1, j-1 {
		fields[positions[i]], fields[positions[j]] = fields[positions[j]], fields[positions[i]]
	}
}

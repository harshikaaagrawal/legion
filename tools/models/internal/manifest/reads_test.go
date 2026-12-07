package manifest

//ci:reads tests/models/** TestRepositoryReadsAreCurrent compares the generated reads with the checked-in list.
//ci:reads-set model_validation TestRepositoryReadsAreCurrent checks the manifest paths to compute the generated list.

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestValidationPathsCoverThePathsValidateChecks(t *testing.T) {
	f := newFixture(t)
	lean := f.addLean()
	lean["dir"] = "packages/example/model"
	lean["code"] = []string{"packages/example/code"}
	lean["lean"].(fields)["axioms_script"] = "packages/example/check-axioms.sh"
	lean["inputs"] = []fields{{"path": "packages/example/input", "depth": "ci", "use": "go-test-data"}}
	test := f.addGo(lean, "replay")
	test["module"] = "packages/example"
	test["package"] = "./go-check"
	addComparison(lean, "goAgrees", "replay")
	patch, target := "packages/example/fault.patch", "packages/example/target"
	f.write(target, "old\n")
	f.write(patch, fmt.Sprintf("--- a/%s\n+++ b/%s\n@@ -1 +1 @@\n-old\n+new\n", target, target))
	lean["faults"] = []fields{{"name": "fault", "patch": patch, "violates": "verified"}}
	for _, p := range []string{"packages/example/model/README.md", "packages/example/code", "packages/example/check-axioms.sh", "packages/example/input", "packages/example/go.mod", "packages/example/go-check/keep"} {
		f.write(p, "")
	}
	f.write("packages/example/model/Proofs.lean", "theorem verified : True := by trivial\n")
	f.write(fixtureDir+"/override.qnt", fixtureSource)
	f.depth("deep")["exhaustive"].(fields)["main"] = "override.qnt"
	f.model["quint"].(fields)["tests"] = []string{"fixture.qnt"}
	f.save()
	var checked []string
	m, err := load(t.Context(), f.root, func(path string) {
		if !slices.Contains(checked, path) {
			checked = append(checked, path)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(checked, target) {
		t.Fatalf("validation did not record the fault target %s", target)
	}
	var declared []readPath
	for _, item := range m.models {
		paths, err := validationPaths(t.Context(), item.(object), f.root, true)
		if err != nil {
			t.Fatal(err)
		}
		declared = append(declared, paths...)
	}
	for _, p := range checked {
		if !slices.ContainsFunc(declared, func(d readPath) bool {
			return p == d.path || d.role != goModuleDirectory &&
				fileKind(filepath.Join(f.root, d.path), "directory") && Within(d.path, p)
		}) {
			t.Errorf("undeclared read %s", p)
		}
		// Removing each input must also make validation fail, not merely match a derived glob.
		full := filepath.Join(f.root, p)
		moved := full + ".moved"
		if err := os.Rename(full, moved); err != nil {
			t.Fatal(err)
		}
		_, err := Load(t.Context(), f.root)
		if restore := os.Rename(moved, full); restore != nil {
			t.Fatal(restore)
		}
		if err == nil {
			t.Errorf("validate did not require %s", p)
		}
	}
}

func TestDerivedReadForCreatedTargetUsesNearestExistingDirectory(t *testing.T) {
	f := newFixture(t)
	f.write("packages/example/README.md", "")
	target := "packages/example/new/subdir/file"
	f.write(fixturePatch, fmt.Sprintf("--- /dev/null\n+++ b/%s\n@@ -0,0 +1 @@\n+new\n--- a/%s\n+++ b/%s\n@@ -1 +1 @@\n-new\n+updated\n", target, target, target))
	paths, err := PatchPaths(filepath.Join(f.root, fixturePatch))
	if err != nil || !paths[target] {
		t.Fatalf("created target: %v, %v", paths, err)
	}
	f.valid(1)
	found := readGlobs(t, f.root)
	if !slices.Contains(found, validationRead{"packages/example/**", "fixture", "fault patch target"}) || slices.ContainsFunc(found, func(r validationRead) bool { return r.glob == target }) {
		t.Fatalf("reads: %v", found)
	}
}

func TestFamilyShardTemplateAddsNoCIRead(t *testing.T) {
	f := newFixture(t)
	in := familyInput()
	in["path"] = "uncommitted/shard_{shard}.qnt"
	in["generate"] = []string{"generators/fake", "{shard}"}
	f.write("generators/fake", "generator")
	f.model["inputs"] = []fields{in}
	f.valid(1)
	reads := readGlobs(t, f.root)
	if slices.ContainsFunc(reads, func(r validationRead) bool { return r.glob == "**" || strings.HasPrefix(r.glob, "uncommitted") }) ||
		!slices.Contains(reads, validationRead{"generators/fake", "fixture", "generator program"}) {
		t.Fatalf("reads: %v", reads)
	}
}

// Validation reads a Go test module's go.mod through the walk, which reads a
// linked pin at its target, so the target is a read too, and so is each link
// on the way.
func TestLinkedGoModIsReadAtItsTarget(t *testing.T) {
	f := newFixture(t)
	test := f.addGo(f.model, "replay")
	test["module"], test["package"] = "packages/example", "."
	addComparison(f.model, "goAgrees", "replay")
	f.write("pins/example.mod", "module example.com/example\ngo 1.23\n")
	f.write("packages/example/example_test.go", "package example\n")
	for link, target := range map[string]string{"packages/example/go.mod": "../../pins/mid.mod", "pins/mid.mod": "example.mod"} {
		if err := os.Symlink(target, filepath.Join(f.root, link)); err != nil {
			t.Fatal(err)
		}
	}
	f.save()
	reads := readGlobs(t, f.root)
	for _, want := range []string{"packages/example/go.mod", "pins/mid.mod", "pins/example.mod"} {
		if !slices.ContainsFunc(reads, func(r validationRead) bool { return r.glob == want }) {
			t.Errorf("reads %v lack %s", reads, want)
		}
	}
}

// Validation walks every local replacement of the test's module, so where a
// target does not exist, a change there can make it a module of the
// workspace; like any missing read it is covered by its nearest existing
// directory.
func TestMissingReplacementTargetIsReadAtItsNearestDirectory(t *testing.T) {
	f := newFixture(t)
	test := f.addGo(f.model, "replay")
	test["module"], test["package"] = "packages/example", "."
	addComparison(f.model, "goAgrees", "replay")
	f.write("packages/example/go.mod", "module example.com/example\ngo 1.23\nreplace example.com/lib => ../targets/gone\n")
	f.write("packages/example/example_test.go", "package example\n")
	f.write("packages/targets/README.md", "")
	f.save()
	reads := readGlobs(t, f.root)
	if !slices.Contains(reads, validationRead{"packages/targets/**", "fixture", "Go replacement target"}) {
		t.Errorf("reads %v lack packages/targets/**, where the walk found gone missing", reads)
	}
}

func TestDerivedReadsListAbsentWorkspacePins(t *testing.T) {
	f := newFixture(t)
	test := f.addGo(f.model, "replay")
	test["module"], test["package"] = "packages/example", "."
	addComparison(f.model, "goAgrees", "replay")
	f.write("go.work", "go 1.23\nuse (\n\t./packages/example\n\t./packages/member\n)\nreplace example.com/target => ./packages/target\n")
	f.write("packages/example/go.mod", "module example.com/example\ngo 1.23\n")
	f.write("packages/example/go.sum", "")
	f.write("packages/example/example_test.go", "package example\n")
	f.write("packages/member/go.mod", "module example.com/member\ngo 1.23\n")
	f.write("packages/target/README.md", "")
	f.save()

	got, err := DerivedReads(t.Context(), f.root)
	if err != nil {
		t.Fatal(err)
	}
	globs := strings.Split(got, "\n")
	for _, want := range []string{"packages/member/go.sum", "packages/target/go.mod"} {
		if !slices.Contains(globs, want) {
			t.Errorf("derived reads lack absent pin %s:\n%s", want, got)
		}
	}
}

func readGlobs(t *testing.T, root string) []validationRead {
	t.Helper()
	found, err := manifestReads(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	return found
}

func assertNoReads(t *testing.T, root string) {
	t.Helper()
	found, err := manifestReads(t.Context(), root)
	var refusal *Error
	if !errors.As(err, &refusal) {
		t.Fatalf("expected a manifest refusal, got %v", err)
	}
	if len(found) != 0 {
		t.Fatalf("reads=%v, want none", found)
	}
}

func TestDerivedReadsAreEmptyWhenManifestCannotLoad(t *testing.T) {
	f := newFixture(t)
	assertNoReads(t, f.root)
	f.write(Path, "{not JSON")
	assertNoReads(t, f.root)
}

func TestDerivedReadsAreEmptyWhenManifestIsTooDeep(t *testing.T) {
	f := newFixture(t)
	f.write(Path, strings.Repeat("[", 100000))
	assertNoReads(t, f.root)
}

func TestDerivedReadsAreEmptyWhenAnEntryHasWrongShape(t *testing.T) {
	for _, row := range []struct {
		key   string
		value any
	}{{"id", nil}, {"faults", nil}, {"code", "not-a-list"}, {"faults", fields{}}} {
		t.Run(fmt.Sprintf("%s/%T", row.key, row.value), func(t *testing.T) {
			f := newFixture(t)
			second := maps.Clone(f.model)
			second["id"] = "second"
			if row.value == nil {
				delete(second, row.key)
			} else {
				second[row.key] = row.value
			}
			f.add(second)
			f.save()
			assertNoReads(t, f.root)
		})
	}
}

func TestDerivedReadsUseParentForNonexistentPaths(t *testing.T) {
	f := newFixture(t)
	missing := fixtureDir + "/missing/subdir/mistyped.qnt"
	f.model["code"] = []string{fixtureMain, missing}
	f.save()
	found := readGlobs(t, f.root)
	for _, glob := range []string{fixtureMain, fixtureDir + "/**"} {
		if !slices.Contains(found, validationRead{glob, "fixture", "modelled code path"}) {
			t.Fatalf("missing %s in %v", glob, found)
		}
	}
	if slices.ContainsFunc(found, func(r validationRead) bool { return r.glob == missing }) {
		t.Fatalf("retained missing path: %v", found)
	}
}

func TestDerivedReadsUseParentForNonexistentFaultPatch(t *testing.T) {
	f := newFixture(t)
	f.write("packages/example/README.md", "")
	f.fault()["patch"] = "packages/example/faults/missing.patch"
	f.save()
	found := readGlobs(t, f.root)
	if !slices.Contains(found, validationRead{"packages/example/**", "fixture", "fault patch"}) {
		t.Fatalf("reads: %v", found)
	}
}

func TestDerivedReadsMatchCodePathAfterRename(t *testing.T) {
	f := newFixture(t)
	old := "packages/example/original.go"
	f.write(old, "")
	f.model["code"] = []string{old}
	f.valid(1)
	if err := os.Rename(filepath.Join(f.root, old), filepath.Join(f.root, "packages/example/renamed.go")); err != nil {
		t.Fatal(err)
	}
	found := readGlobs(t, f.root)
	if !slices.Contains(found, validationRead{"packages/example/**", "fixture", "modelled code path"}) {
		t.Fatalf("reads: %v", found)
	}
	f.refused("code[0]", "path does not exist")
}

func TestDerivedReadsUseNearestSafeDirectoryAndDropCoveredPaths(t *testing.T) {
	f := newFixture(t)
	dir := "packages/example/api"
	paths := []string{dir + "/routes/+layout.ts", dir + "/routes/{id}/file.ts",
		dir + "/routes/@name.ts", dir + "/routes/%name.ts", dir + "/routes/ordinary.ts",
		dir + "/outside.ts", fixtureMain}
	for _, path := range paths[:len(paths)-1] {
		f.write(path, "")
	}
	f.model["code"] = paths
	f.save()
	got, err := DerivedReads(t.Context(), f.root)
	if err != nil {
		t.Fatal(err)
	}
	want := ".github/ci-tools.yaml\ngo.work\ngo.work.sum\n" + dir + "/outside.ts\n" + dir + "/routes/**\ntools/go.mod\n"
	if got != want {
		t.Fatalf("reads:\n%s\nwant:\n%s", got, want)
	}
}

// tlcRunCount groups the runs of tlcRuns by kind, which only this test needs.
func tlcRunCount(config, depth object, props []property, faults []fault, stages []string) map[string]int {
	counts := make(map[string]int, len(tlcKinds))
	for _, k := range tlcKinds {
		counts[k] = 0
	}
	for _, run := range tlcRuns(config, depth, props, faults, stages) {
		counts[run.kind]++
	}
	return counts
}

func TestRunCountAndBudgetDependOnStagesAndEntry(t *testing.T) {
	o := func(items fields) object {
		t.Helper()
		result := newObject()
		for key, value := range items {
			result.put(key, value)
		}
		return result
	}
	config := o(fields{"main": "model.qnt", "module": "example"})
	props := []property{{name: "first", kind: "hold"}, {name: "second", kind: "hold"}, {name: "broken", kind: "violate"}, {name: "always", kind: "hold", temporal: true},
		{name: "never", kind: "violate", temporal: true}, {name: "reached", kind: "witness"}, {name: "goOnly", kind: "hold", goTest: true}}
	faults := []fault{{violates: "always"}, {violates: "always"}, {violates: "first"}, {violates: "reached"}, {violates: "goOnly"}}
	// A transpile of the entry, and one for each fault's patched tree, at the transpile bound.
	bounds := o(fields{"timeout": "11s", "timeouts": o(fields{"hold": "2s", "temporal": "5s", "witness": "7s", "fault": "3s", "transpile": "4s"})})
	depth := o(fields{"exhaustive": bounds, "simulate": o(fields{"main": "./model.qnt"})})
	backed := map[string]int{"hold": 1, "violate": 0, "temporal": 2, "witness": 0, "fault": 3, "transpile": 4}
	unbacked := map[string]int{"hold": 1, "violate": 1, "temporal": 2, "witness": 1, "fault": 4, "transpile": 5}
	empty := map[string]int{"hold": 0, "violate": 0, "temporal": 0, "witness": 0, "fault": 0, "transpile": 0}
	check := func(d object, stages []string, want map[string]int, seconds int64) {
		t.Helper()
		if got := tlcRunCount(config, d, props, faults, stages); !maps.Equal(got, want) {
			t.Errorf("counts=%v, want %v", got, want)
		}
		if got := tlcBudget(config, d, props, faults, stages); got.Int64() != seconds*int64(time.Second) {
			t.Errorf("budget=%s, want %ds", got, seconds)
		}
	}
	check(depth, searchStages, backed, 21+4*4)
	check(depth, []string{"exhaustive"}, unbacked, 42+5*4)
	for _, override := range []object{o(fields{"main": "other.qnt"}), o(fields{"module": "other"})} {
		check(o(fields{"exhaustive": bounds, "simulate": override}), searchStages, unbacked, 42+5*4)
	}
	check(depth, []string{"simulate"}, empty, 0)
	check(o(fields{"simulate": newObject()}), searchStages, empty, 0)
}

func TestRepositoryReadsAreCurrent(t *testing.T) {
	root, err := Root(".")
	if err != nil {
		t.Fatal(err)
	}
	have, err := os.ReadFile(filepath.Join(root, readsPath))
	if err != nil {
		t.Fatal(err)
	}
	want, err := DerivedReads(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	if string(have) != want {
		t.Fatalf("%s is stale; from the repository root run: go -C tools run ./models/cmd/models reads > %s", readsPath, readsPath)
	}
	globs := strings.Split(want, "\n")
	for _, path := range []string{"go.work", "go.work.sum", "packages/daemon/go.mod", "packages/daemon/go.sum", "packages/envoy/go.mod", "packages/envoy/go.sum"} {
		if !slices.Contains(globs, path) {
			t.Errorf("repository reads lack workspace pin %s", path)
		}
	}
	for _, path := range []string{"packages/daemon", "packages/daemon/**", "packages/envoy", "packages/envoy/**"} {
		if slices.Contains(globs, path) {
			t.Errorf("repository reads include whole module %s", path)
		}
	}
}

package tables

//ci:reads .dispatch/architecture/** The inventory tests read the architecture notes to resolve module claims.
//ci:reads packages/envoy/internal/dispatch/tables/lint-packages.txt TestTheLintCoversEveryDispatchPackage compares the lint input with the notes.
//ci:reads packages/envoy/internal/dispatch/tables/shared-packages.txt TestEveryDispatchPackageBelongsToOneModule reads the shared-packages list from it.
//ci:reads packages/envoy/** TestEveryDispatchPackageBelongsToOneModule (inventoryProblems) and TestTheLintCoversEveryDispatchPackage walk packages/envoy under -dispatch-root through Set.Packages, read each Go file's name, build constraint and imports and packages/envoy/go.mod's ignore lines, and run go list there.

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const sharedPackagesFile = PackageDir + "/shared-packages.txt"

// dispatchRoot is the repository whose notes and source tree the tests read. go test -args
// -dispatch-root=<checkout> points them at another checkout.
var dispatchRoot = flag.String("dispatch-root", "../../../../..", "the repository whose architecture notes and source tree the tests read")

// outsidePaths are the 19 paths outside internal/dispatch, under packages/envoy: each is held by a
// module or is listed in shared-packages.txt, and not both.
var outsidePaths = []string{
	"going", "dispatchblocks", "dispatchbody", "steprecord",
	"cmd/dispatch-seed", "cmd/dispatch-route-adopt", "cmd/spec-check", "cmd/architecture-check",
	"internal/runnerlog", "loadtest", "loadtest/browsertype", "loadtest/listenerclient",
	"loadtest/cluster", "loadtest/vm", "internal/weborigin", "internal/principal", "internal/pglisten",
	"internal/tests3", "internal/explaintest",
}

// sharedFiles are the Go files of internal/cistore and internal/contracts, under packages/envoy,
// that no module claims. A non-test file is a module's file claim where only that module's
// packages use its exported names, and a test file goes with the file it is named for; each other
// Go file of the two packages is a module's file claim.
var sharedFiles = []string{
	"internal/cistore/cached.go", "internal/cistore/cistore.go", "internal/cistore/combine.go",
	"internal/cistore/loop.go", "internal/cistore/read_requests.go", "internal/cistore/render.go",
	"internal/cistore/verify.go", "internal/cistore/write.go",
	"internal/cistore/burst_test.go", "internal/cistore/cistore_test.go", "internal/cistore/e2e_test.go",
	"internal/cistore/empty_suite_test.go", "internal/cistore/expiry_test.go",
	"internal/cistore/failed_checks_running_test.go", "internal/cistore/grant_test.go",
	"internal/cistore/heap_bound_test.go", "internal/cistore/held_head_test.go", "internal/cistore/legacy_test.go",
	"internal/cistore/loop_test.go", "internal/cistore/read_requests_test.go",
	"internal/cistore/record_bound_test.go", "internal/cistore/record_fields_test.go", "internal/cistore/record_runs_test.go",
	"internal/cistore/render_test.go", "internal/cistore/rewatch_bench_test.go",
	"internal/cistore/settlement_fixture_test.go", "internal/cistore/settlement_size_test.go",
	"internal/cistore/stale_copy_test.go", "internal/cistore/status_event_test.go",
	"internal/cistore/statuses_test.go", "internal/cistore/suite_request_test.go",
	"internal/cistore/summary_bench_test.go", "internal/cistore/summary_helpers_test.go",
	"internal/cistore/summary_loop_test.go", "internal/cistore/verdict_app_suite_test.go",
	"internal/cistore/verify_suite_test.go", "internal/cistore/verify_test.go",
	"internal/cistore/whole_reads_test.go", "internal/cistore/writer_test.go",
	"internal/contracts/dedupe.go", "internal/contracts/dispatch_frame.go",
	"internal/contracts/dispatch_frame_generated.go", "internal/contracts/generated.go",
	"internal/contracts/listenerwire.go", "internal/contracts/message_envelope.go",
	"internal/contracts/normalize.go", "internal/contracts/plan_rating.go", "internal/contracts/step_answers.go",
	"internal/contracts/step_place.go", "internal/contracts/subject_project.go",
	"internal/contracts/ci_observations_test.go", "internal/contracts/dedupe_test.go",
	"internal/contracts/dispatch_frame_test.go", "internal/contracts/envelope_size_test.go",
	"internal/contracts/export_test.go", "internal/contracts/generated_test.go",
	"internal/contracts/golden_test.go", "internal/contracts/message_envelope_test.go",
	"internal/contracts/normalize_test.go", "internal/contracts/parallel_rule_test.go",
	"internal/contracts/plan_rating_test.go", "internal/contracts/push_subject_test.go",
	"internal/contracts/step_answers_test.go", "internal/contracts/subject_project_test.go",
	"internal/contracts/verdict_app_test.go",
}

func TestTheLintCoversEveryDispatchPackage(t *testing.T) {
	t.Run("repository", func(t *testing.T) {
		root := *dispatchRoot
		data, err := os.ReadFile(filepath.Join(root, PackageDir, LintPackagesFile))
		if err != nil {
			t.Fatal(err)
		}
		committed := strings.Fields(string(data))
		generated, err := LintPackages(root)
		if err != nil {
			t.Fatal(err)
		}
		for _, list := range []struct {
			name     string
			patterns []string
		}{{"lint-packages.txt", committed}, {"LintPackages", generated}} {
			if problems := lintListProblems(t, root, list.patterns); len(problems) > 0 {
				t.Errorf("%s; from packages/envoy run go run ./cmd/dispatch-modules write:\n%s", list.name, strings.Join(problems, "\n"))
			}
		}
		for _, pattern := range lintRoots {
			if !slices.Contains(generated, pattern) {
				t.Errorf("LintPackages() = %v, want %s among them", generated, pattern)
			}
		}
		requireEachPatternLoads(t, filepath.Join(root, EnvoyTree), generated)

		for _, dropped := range []struct{ pattern, dir string }{
			{"./internal/cistore/...", EnvoyTree + "/internal/cistore"},
			{"./internal/contracts/...", EnvoyTree + "/internal/contracts"},
		} {
			if problems := lintListProblems(t, root, without(committed, dropped.pattern)); !slices.ContainsFunc(problems, startsWith(dropped.dir+":")) {
				t.Errorf("lint-packages.txt without %s gives %v, want %s named", dropped.pattern, problems, dropped.dir)
			}
		}
		differences, err := SameCoverage(root, without(committed, "./going/..."), generated)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(differences, startsWith(EnvoyTree+"/going:")) {
			t.Errorf("SameCoverage(lint-packages.txt without ./going/..., LintPackages()) = %v, want %s/going named", differences, EnvoyTree)
		}
		swapped := slices.Clone(committed)
		swapped[0], swapped[1] = swapped[1], swapped[0]
		if differences, err := SameCoverage(root, committed, swapped); err != nil || len(differences) > 0 {
			t.Errorf("SameCoverage(lint-packages.txt, the same with two lines swapped) = %v, %v, want none", differences, err)
		}
	})

	t.Run("mixed note", func(t *testing.T) {
		root := t.TempDir()
		if err := os.CopyFS(root, os.DirFS("testdata/lint-packages")); err != nil {
			t.Fatal(err)
		}
		patterns, err := ClaimPatterns(root)
		if err != nil {
			t.Fatal(err)
		}
		if want := []string{"./internal/dispatch/api/...", "./internal/dispatch/api/apicode/..."}; !slices.Equal(patterns, want) {
			t.Fatalf("ClaimPatterns() for the mixed note = %v, want %v", patterns, want)
		}
		patterns, err = LintPackages(root)
		if err != nil {
			t.Fatal(err)
		}
		if want := []string{"./cmd/dispatch/...", "./internal/dispatch/...", "./internal/dispatch/api/...", "./internal/dispatch/api/apicode/..."}; !slices.Equal(patterns, want) {
			t.Fatalf("LintPackages() for the mixed note = %v, want %v", patterns, want)
		}
		t.Setenv("GOWORK", "off") // This temporary module is not a member of the repository workspace.
		requireEachPatternLoads(t, filepath.Join(root, EnvoyTree), patterns)
	})

	t.Run("a claim-to-pattern step that drops a claimed package", func(t *testing.T) {
		root := writeTree(t, lintFixture(map[string]string{
			ArchitectureDir + "/dispatch-going.md": noteText("dispatch-server", nil, EnvoyTree+"/going"),
			EnvoyTree + "/going/going.go":          "package going\n",
		}))
		patterns, err := LintPackages(root)
		if err != nil {
			t.Fatal(err)
		}
		if problems := lintListProblems(t, root, patterns); len(problems) > 0 {
			t.Errorf("LintPackages() = %v gives %v, want nothing", patterns, problems)
		}
		if problems := lintListProblems(t, root, without(patterns, "./going/...")); !slices.ContainsFunc(problems, startsWith(EnvoyTree+"/going:")) {
			t.Errorf("the list without ./going/... gives %v, want %s/going named", problems, EnvoyTree)
		}
	})

	t.Run("a shared subpackage that no module claims", func(t *testing.T) {
		root := writeTree(t, lintFixture(map[string]string{
			ArchitectureDir + "/dispatch-deploys.md":   noteText("dispatch-server", nil, EnvoyTree+"/internal/cistore/reader.go"),
			EnvoyTree + "/internal/cistore/reader.go":  "package cistore\n",
			EnvoyTree + "/internal/cistore/cistore.go": "package cistore\n",
			EnvoyTree + "/internal/cistore/zzsub/z.go": "package zzsub\n",
		}))
		patterns, err := LintPackages(root)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Contains(patterns, "./internal/cistore/...") {
			t.Errorf("LintPackages() = %v, want ./internal/cistore/... among them", patterns)
		}
		if problems := lintListProblems(t, root, patterns); len(problems) > 0 {
			t.Errorf("LintPackages() = %v gives %v, want nothing", patterns, problems)
		}
	})

	t.Run("a pattern of no claim and no fixed root", func(t *testing.T) {
		root := writeTree(t, lintFixture(map[string]string{EnvoyTree + "/internal/pglisten/pglisten.go": "package pglisten\n"}))
		patterns, err := LintPackages(root)
		if err != nil {
			t.Fatal(err)
		}
		if problems := lintListProblems(t, root, append(patterns, "./internal/pglisten/...")); !slices.ContainsFunc(problems, startsWith("./internal/pglisten/...:")) {
			t.Errorf("the list with ./internal/pglisten/... gives %v, want that pattern named", problems)
		}
	})

	claimed := func(dir string, files map[string]string) map[string]string {
		files[ArchitectureDir+"/dispatch-zzmodule.md"] = noteText("dispatch-server", nil, EnvoyTree+"/"+dir)
		return lintFixture(files)
	}
	for _, tc := range []struct {
		name  string
		dir   string
		files map[string]string
	}{
		{"a claim whose only package holds test files alone", "zztests", map[string]string{EnvoyTree + "/zztests/only_test.go": "package zztests\n"}},
		{"a claim whose only file carries go:build ignore", "zzignored", map[string]string{EnvoyTree + "/zzignored/ignored.go": "//go:build ignore\n\npackage zzignored\n"}},
		{"a claimed directory whose only source is in _child", "zzchild", map[string]string{EnvoyTree + "/zzchild/_child/p.go": "package child\n"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pattern := "./" + tc.dir + "/..."
			root := writeTree(t, claimed(tc.dir, tc.files))
			if patterns := claimPatterns(t, root); slices.Contains(patterns, pattern) {
				t.Errorf("ClaimPatterns() = %v, want no %s", patterns, pattern)
			}
		})
	}

	t.Run("the first non-test file of a claim with test files alone", func(t *testing.T) {
		root := writeTree(t, claimed("zztests", map[string]string{
			EnvoyTree + "/zztests/only_test.go": "package zztests\n",
			EnvoyTree + "/zztests/first.go":     "package zztests\n",
		}))
		if patterns := claimPatterns(t, root); !slices.Contains(patterns, "./zztests/...") {
			t.Errorf("ClaimPatterns() = %v, want ./zztests/...", patterns)
		}
	})

	t.Run("OrderProblems refuses the _child directory", func(t *testing.T) {
		files := claimed("zzchild", map[string]string{EnvoyTree + "/zzchild/_child/p.go": "package child\n"})
		problems := loadFixture(t, files).OrderProblems()
		if !hasProblem(problems, EnvoyTree+"/zzchild/_child", "starts with _") {
			t.Errorf("OrderProblems() = %v, want %s/zzchild/_child named", problems, EnvoyTree)
		}
	})

	for _, tc := range []struct {
		name  string
		dir   string
		files map[string]string
		want  []string
	}{
		{"a vendored descendant", "zzv", map[string]string{
			EnvoyTree + "/zzv/ok/ok.go":              "package ok\n",
			EnvoyTree + "/zzv/vendor/zzlib/zzlib.go": "package zzlib\n",
		}, []string{EnvoyTree + "/zzv/ok"}},
		{"a claimed directory whose only source is in a nested module", "zznest", map[string]string{
			EnvoyTree + "/zznest/sub/go.mod": "module example.com/nested\n\ngo 1.26\n",
			EnvoyTree + "/zznest/sub/sub.go": "package sub\n",
		}, nil},
		{"an ignore line over a claimed directory's only package", "zzignore", map[string]string{
			EnvoyTree + "/go.mod":        "module example.com/fixture\n\ngo 1.26\n\nignore ./zzignore\n",
			EnvoyTree + "/zzignore/p.go": "package zzignore\n",
		}, nil},
	} {
		t.Run(tc.name+" is covered as go list loads it", func(t *testing.T) {
			pattern := "./" + tc.dir + "/..."
			root := writeTree(t, claimed(tc.dir, tc.files))
			t.Setenv("GOWORK", "off") // This temporary module is not a member of the repository workspace.
			listed := goListDirs(t, root, pattern)
			if !slices.Equal(listed, tc.want) {
				t.Fatalf("go list %s = %v, want %v", pattern, listed, tc.want)
			}
			if got := coveredDirs(t, root, pattern); !slices.Equal(got, listed) {
				t.Errorf("the coverage rule's packages under %s = %v, want go list's %v", pattern, got, listed)
			}
			if patterns := claimPatterns(t, root); slices.Contains(patterns, pattern) != (len(tc.want) > 0) {
				t.Errorf("ClaimPatterns() = %v, want %s only where go list loads a package", patterns, pattern)
			}
		})
	}

	t.Run("a test file of an unrelated package name", func(t *testing.T) {
		files := claimed("zzpkg", map[string]string{EnvoyTree + "/zzpkg/pkg.go": "package zzpkg\n"})
		before := claimPatterns(t, writeTree(t, files))
		files[EnvoyTree+"/zzpkg/other_test.go"] = "package unrelated\n"
		if after := claimPatterns(t, writeTree(t, files)); !slices.Equal(after, before) || !slices.Contains(before, "./zzpkg/...") {
			t.Errorf("ClaimPatterns() = %v with the test file, %v without, want the same, with ./zzpkg/...", after, before)
		}
	})

	t.Run("a glob claim of test files beside a shared package", func(t *testing.T) {
		files := lintFixture(map[string]string{
			ArchitectureDir + "/dispatch-zzmodule.md":      noteText("dispatch-server", nil, EnvoyTree+"/internal/weborigin/dispatch_*_test.go"),
			EnvoyTree + "/internal/weborigin/weborigin.go": "package weborigin\n",
		})
		root := writeTree(t, files)
		before, beforeLint := claimPatterns(t, root), lintPackages(t, root)
		files[EnvoyTree+"/internal/weborigin/dispatch_x_test.go"] = "package weborigin\n"
		root = writeTree(t, files)
		if after, afterLint := claimPatterns(t, root), lintPackages(t, root); !slices.Equal(after, before) || !slices.Equal(afterLint, beforeLint) || slices.Contains(before, "./internal/weborigin/...") {
			t.Errorf("ClaimPatterns() and LintPackages() = %v and %v with the first matching test file, %v and %v without, want the same, with no ./internal/weborigin/...",
				after, afterLint, before, beforeLint)
		}
	})
}

// lintListProblems names each package that the lint must load and the list does not cover, by
// SameCoverage's rule against the packages themselves, and each pattern of the list that is
// neither a claim's pattern nor one of the lint's fixed roots. A pattern that covers no package is
// no problem: check warns of it.
func lintListProblems(t *testing.T, root string, list []string) []string {
	t.Helper()
	set, tree, err := readLintTree(root)
	if err != nil {
		t.Fatal(err)
	}
	targets, err := set.lintTargets(tree)
	if err != nil {
		t.Fatal(err)
	}
	literal := make([]string, 0, len(targets))
	for _, dir := range targets {
		rel, _ := EnvoyRel(dir)
		literal = append(literal, "./"+rel)
	}
	problems := sameCoverage(targets, list, literal)
	allowed := append(set.claimCandidates(), lintRoots...)
	for _, pattern := range list {
		if !slices.Contains(allowed, pattern) {
			problems = append(problems, pattern+": the pattern is no claim's and no fixed root's")
		}
	}
	return problems
}

// lintFixture is a fixture repository with dispatch-server.md, packages/envoy/go.mod and a package
// under each of the lint's fixed roots, with files added.
func lintFixture(files map[string]string) map[string]string {
	fixture := map[string]string{
		ArchitectureDir + "/dispatch-server.md":    "---\ntitle: Dispatch server\n---\nDispatch.\n",
		EnvoyTree + "/go.mod":                      "module example.com/fixture\n\ngo 1.26\n",
		EnvoyTree + "/cmd/dispatch/main.go":        "package main\n",
		EnvoyTree + "/internal/dispatch/core/c.go": "package core\n",
	}
	for name, data := range files {
		fixture[name] = data
	}
	return fixture
}

func claimPatterns(t *testing.T, root string) []string {
	t.Helper()
	patterns, err := ClaimPatterns(root)
	if err != nil {
		t.Fatal(err)
	}
	return patterns
}

func lintPackages(t *testing.T, root string) []string {
	t.Helper()
	patterns, err := LintPackages(root)
	if err != nil {
		t.Fatal(err)
	}
	return patterns
}

// coveredDirs gives the directories of the packages under pattern that the coverage rule credits:
// the packages that go's ... wildcard loads, by the walk and the claimed files.
func coveredDirs(t *testing.T, root, pattern string) []string {
	t.Helper()
	set, tree, err := readLintTree(root)
	if err != nil {
		t.Fatal(err)
	}
	pkgs, err := set.loadable(tree)
	if err != nil {
		t.Fatal(err)
	}
	var dirs []string
	for _, pkg := range pkgs {
		if rel, _ := EnvoyRel(pkg.Dir); covered(matchers([]string{pattern}), rel) {
			dirs = append(dirs, pkg.Dir)
		}
	}
	return dirs
}

// goListDirs gives the directories, from the repository's root, of the packages that go list
// loads for pattern in a fixture whose module is example.com/fixture.
func goListDirs(t *testing.T, root, pattern string) []string {
	t.Helper()
	pkgs, err := goList(t.Context(), filepath.Join(root, EnvoyTree), []string{"-f", "{{.ImportPath}}", pattern})
	if err != nil {
		t.Fatal(err)
	}
	var dirs []string
	for _, pkg := range pkgs {
		rel, ok := strings.CutPrefix(pkg, "example.com/fixture/")
		if !ok {
			t.Fatalf("go list %s gave %s, outside the fixture's module", pattern, pkg)
		}
		dirs = append(dirs, EnvoyTree+"/"+rel)
	}
	return dirs
}

// requireEachPatternLoads holds that go list finds at least one package for each pattern.
func requireEachPatternLoads(t *testing.T, dir string, patterns []string) {
	t.Helper()
	matches, err := goList(t.Context(), dir, append([]string{"-find", "-f", "{{range .Match}}{{println .}}{{end}}"}, patterns...))
	if err != nil {
		t.Fatal(err)
	}
	for _, pattern := range patterns {
		if !slices.Contains(matches, pattern) {
			t.Errorf("go list finds no package for %s", pattern)
		}
	}
}

func without(list []string, pattern string) []string {
	return slices.DeleteFunc(slices.Clone(list), func(p string) bool { return p == pattern })
}

func startsWith(prefix string) func(string) bool {
	return func(s string) bool { return strings.HasPrefix(s, prefix) }
}

func goList(ctx context.Context, dir string, args []string) ([]string, error) {
	cmd := exec.CommandContext(ctx, "go", append([]string{"list"}, args...)...)
	cmd.Dir = dir
	out, err := cmd.Output()
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return nil, fmt.Errorf("go list: %w: %s", err, exitErr.Stderr)
	}
	if err != nil {
		return nil, fmt.Errorf("go list: %w", err)
	}
	return strings.Fields(string(out)), nil
}

func TestEveryDispatchPackageBelongsToOneModule(t *testing.T) {
	t.Run("repository", func(t *testing.T) {
		set, problems := inventoryProblems(t, os.DirFS(*dispatchRoot), inventoryLists{outside: outsidePaths, shared: sharedFiles})
		problems = append(problems, set.OrderProblems()...)
		if len(problems) > 0 {
			var lines []string
			for _, p := range problems {
				lines = append(lines, p.Message)
			}
			t.Errorf("%d problems:\n%s", len(problems), strings.Join(lines, "\n"))
		}
	})

	t.Run("the GOOS/GOARCH pairs are go tool dist list's", func(t *testing.T) {
		out, err := exec.CommandContext(t.Context(), "go", "tool", "dist", "list").Output()
		if err != nil {
			t.Fatal(err)
		}
		if pairs := strings.Fields(string(out)); !maps.Equal(setOf(pairs...), distPairs) {
			t.Errorf("go tool dist list = %v, want distPairs %v", pairs, distPairs)
		}
	})

	const D = dispatchDir
	type named struct{ path, phrase string }
	for _, tc := range []struct {
		name      string
		files     map[string]string
		outside   []string
		inventory []named  // each is named by the inventory
		order     []named  // each is named by OrderProblems
		notOrder  []string // OrderProblems names none of these paths
		walked    []string // Packages walks each
		notWalked []string // Packages walks none
		exact     bool     // the inventory and OrderProblems name nothing else
	}{
		{name: "the fixture alone", exact: true, walked: []string{D + "/asks", EnvoyTree + "/zzclaimed"}},
		{name: "a package with no claim", files: map[string]string{D + "/zzorphan/orphan.go": "package zzorphan\n"},
			inventory: []named{{D + "/zzorphan", "no Dispatch module claim"}}, exact: true},
		{name: "a package whose one file a build constraint excludes", files: map[string]string{D + "/zzbuilt/built.go": "//go:build ignore\n\npackage zzbuilt\n"},
			inventory: []named{{D + "/zzbuilt", "no Dispatch module claim"}}, exact: true},
		{name: "a package in _newpkg", files: map[string]string{D + "/_newpkg/new.go": "package newpkg\n"},
			inventory: []named{{D + "/_newpkg", "starts with _"}}},
		{name: "a directory zz.v2 that holds only a test file", files: map[string]string{D + "/asks/zz.v2/only_test.go": "package zz\n"},
			inventory: []named{{D + "/asks/zz.v2", "regexp.QuoteMeta"}}, notOrder: []string{D + "/asks/zz.v2"}},
		{name: "an explicit claim of zz.v2 that holds only a test file",
			files: map[string]string{
				ArchitectureDir + "/dispatch-asks.md": noteText("dispatch-server", nil, D+"/asks", D+"/asks/zz.v2"),
				D + "/asks/zz.v2/only_test.go":        "package zz\n",
			},
			inventory: []named{{D + "/asks/zz.v2", "regexp.QuoteMeta"}}, notOrder: []string{D + "/asks/zz.v2"}},
		{name: "an explicit claim of zz.v2 with its first non-test file",
			files: map[string]string{
				ArchitectureDir + "/dispatch-asks.md": noteText("dispatch-server", nil, D+"/asks", D+"/asks/zz.v2"),
				D + "/asks/zz.v2/only_test.go":        "package zz\n",
				D + "/asks/zz.v2/first.go":            "package zz\n",
			},
			inventory: []named{{D + "/asks/zz.v2", "regexp.QuoteMeta"}}, order: []named{{D + "/asks/zz.v2", "regexp.QuoteMeta"}}},
		{name: "a package under an ignore line",
			files: map[string]string{
				EnvoyTree + "/go.mod":  "module example.com/fixture\n\ngo 1.26\n\nignore ./internal/dispatch/scratchpkg\n",
				D + "/scratchpkg/s.go": "package scratchpkg\n",
			},
			inventory: []named{{D + "/scratchpkg", "under the ignore line"}}},
		{name: "a package below vendor and a file whose name holds *",
			files:     map[string]string{D + "/asks/vendor/zzlib/zzlib.go": "package zzlib\n", D + "/asks/zz*.go": "package asks\n"},
			inventory: []named{{D + "/asks/vendor/zzlib", "the element vendor"}, {D + "/asks/zz*.go", "holds * or ?"}}},
		{name: "non-test files that go/build cannot read",
			files: map[string]string{
				D + "/asks/_part.go":              "package asks\n",
				D + "/asks/.part.go":              "package asks\n",
				D + "/asks/zzcgo.go":              "package asks\n\nimport \"C\"\n",
				D + "/asks/part_windows_s390x.go": "package asks\n",
			},
			inventory: []named{{D + "/asks/_part.go", `starts with "_"`}, {D + "/asks/.part.go", `starts with "."`}, {D + "/asks/zzcgo.go", `imports "C"`}, {D + "/asks/part_windows_s390x.go", "windows/s390x"}},
			order:     []named{{D + "/asks/_part.go", `starts with "_"`}, {D + "/asks/.part.go", `starts with "."`}, {D + "/asks/zzcgo.go", `imports "C"`}, {D + "/asks/part_windows_s390x.go", "windows/s390x"}}},
		{name: "test files that go/build cannot read",
			files: map[string]string{
				D + "/asks/_part_test.go":              "package asks\n",
				D + "/asks/.part_test.go":              "package asks\n",
				D + "/asks/zzcgo_test.go":              "package asks\n\nimport \"C\"\n",
				D + "/asks/part_windows_s390x_test.go": "package asks\n",
			},
			inventory: []named{{D + "/asks/_part_test.go", `starts with "_"`}, {D + "/asks/.part_test.go", `starts with "."`}, {D + "/asks/zzcgo_test.go", `imports "C"`}, {D + "/asks/part_windows_s390x_test.go", "windows/s390x"}},
			notOrder:  []string{D + "/asks/_part_test.go", D + "/asks/.part_test.go", D + "/asks/zzcgo_test.go", D + "/asks/part_windows_s390x_test.go"}},
		{name: "a package under a claimed directory outside the fixed roots", files: map[string]string{EnvoyTree + "/zzclaimed/sub/sub.go": "package sub\n"},
			walked: []string{EnvoyTree + "/zzclaimed/sub"}, exact: true},
		{name: "a directory under a fixed root with a go.mod of its own",
			files:     map[string]string{D + "/zznested/go.mod": "module example.com/nested\n\ngo 1.26\n", D + "/zznested/nested.go": "package nested\n"},
			notWalked: []string{D + "/zznested"}, exact: true},
		{name: "an unclaimed wire family", files: map[string]string{WireRoot + "/types/types.go": "package types\n"},
			inventory: []named{{WireRoot + "/types", "the wire family"}}, exact: true},
		{name: "an outside path in neither place and one in both",
			files: map[string]string{
				sharedPackagesFile:                     sharedPackagesText(EnvoyTree+"/internal/pglisten", EnvoyTree+"/going"),
				ArchitectureDir + "/dispatch-going.md": noteText("dispatch-server", nil, EnvoyTree+"/going"),
				EnvoyTree + "/going/going.go":          "package going\n",
			},
			outside:   []string{"internal/runnerlog", "going"},
			inventory: []named{{EnvoyTree + "/internal/runnerlog", "neither held by a module nor listed"}, {EnvoyTree + "/going", "listed as shared"}}, exact: true},
		{name: "a path in shared-packages.txt that does not exist",
			files: map[string]string{
				sharedPackagesFile: sharedPackagesText(EnvoyTree+"/internal/pglisten", EnvoyTree+"/internal/missing"),
			},
			inventory: []named{{EnvoyTree + "/internal/missing", "does not exist"}}, exact: true},
		{name: "a line in shared-packages.txt with no reason",
			files: map[string]string{
				sharedPackagesFile: sharedPackagesText(EnvoyTree+"/internal/pglisten") +
					EnvoyTree + "/internal/cistore\n" +
					EnvoyTree + "/internal/contracts\t\n" +
					EnvoyTree + "/internal/contracts\t   \n",
			},
			inventory: []named{
				{sharedPackagesFile, fmt.Sprintf(":2: %q has no tab and reason", EnvoyTree+"/internal/cistore")},
				{EnvoyTree + "/internal/contracts", fmt.Sprintf(":3: %s has no reason", EnvoyTree+"/internal/contracts")},
				{EnvoyTree + "/internal/contracts", fmt.Sprintf(":4: %s has no reason", EnvoyTree+"/internal/contracts")},
			}, exact: true},
		{name: "new files of internal/cistore and internal/contracts in neither place",
			files: map[string]string{
				EnvoyTree + "/internal/cistore/zz_new.go":        "package cistore\n",
				EnvoyTree + "/internal/cistore/zz_new_test.go":   "package cistore\n",
				EnvoyTree + "/internal/contracts/zz_new_test.go": "package contracts\n",
			},
			inventory: []named{
				{EnvoyTree + "/internal/cistore/zz_new.go", "no module's file claim"},
				{EnvoyTree + "/internal/cistore/zz_new_test.go", "no module's file claim"},
				{EnvoyTree + "/internal/contracts/zz_new_test.go", "no module's file claim"},
			}, exact: true},
		{name: "a claimed file of internal/cistore in the list of shared files",
			files:     map[string]string{ArchitectureDir + "/dispatch-deploys.md": noteText("dispatch-server", nil, EnvoyTree+"/internal/cistore/reader.go", EnvoyTree+"/internal/cistore/cistore.go")},
			inventory: []named{{EnvoyTree + "/internal/cistore/cistore.go", "in the test's list of shared files"}}, exact: true},
		{name: "two conflicting paths and a package with no claim",
			files: map[string]string{
				ArchitectureDir + "/dispatch-zzone.md": noteText("dispatch-server", nil, D+"/zzc1", D+"/zzc2"),
				ArchitectureDir + "/dispatch-zztwo.md": noteText("dispatch-server", nil, D+"/zzc1", D+"/zzc2"),
				D + "/zzc1/a.go":                       "package zzc1\n",
				D + "/zzc2/b.go":                       "package zzc2\n",
				D + "/zzorphan/orphan.go":              "package zzorphan\n",
			},
			inventory: []named{
				{"", fmt.Sprintf("%q is claimed by both dispatch-zzone.md and dispatch-zztwo.md", D+"/zzc1")},
				{"", fmt.Sprintf("%q is claimed by both dispatch-zzone.md and dispatch-zztwo.md", D+"/zzc2")},
				{D + "/zzorphan", "no Dispatch module claim"},
			}, exact: true},
		{name: "a package zz.v2", files: map[string]string{D + "/zz.v2/p.go": "package zz\n"},
			inventory: []named{{D + "/zz.v2", "regexp.QuoteMeta"}}, order: []named{{D + "/zz.v2", "regexp.QuoteMeta"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := inventoryFixture()
			for name, data := range tc.files {
				files[name] = data
			}
			lists := inventoryLists{outside: append([]string{"internal/pglisten"}, tc.outside...), shared: []string{"internal/cistore/cistore.go", "internal/contracts/contracts.go"}}
			set, problems := inventoryProblems(t, os.DirFS(writeTree(t, files)), lists)
			order := set.OrderProblems()
			for _, want := range tc.inventory {
				if !hasProblem(problems, want.path, want.phrase) {
					t.Errorf("the inventory names %v, want %s named with %q", problems, want.path, want.phrase)
				}
			}
			for _, want := range tc.order {
				if !hasProblem(order, want.path, want.phrase) {
					t.Errorf("OrderProblems() = %v, want %s named with %q", order, want.path, want.phrase)
				}
			}
			for _, name := range tc.notOrder {
				if hasProblem(order, name, "") {
					t.Errorf("OrderProblems() = %v, want no line for %s", order, name)
				}
			}
			if tc.exact && (len(problems) != len(tc.inventory) || len(order) != len(tc.order)) {
				t.Errorf("the inventory names %v and OrderProblems %v, want only the rows' own", problems, order)
			}
			pkgs, err := set.Packages()
			if err != nil {
				t.Fatal(err)
			}
			walked := func(dir string) bool { return slices.ContainsFunc(pkgs, func(p Package) bool { return p.Dir == dir }) }
			for _, dir := range tc.walked {
				if !walked(dir) || set.PackageModule(dir) == "" {
					t.Errorf("Packages() = %v, want %s walked and held", pkgs, dir)
				}
			}
			for _, dir := range tc.notWalked {
				if walked(dir) {
					t.Errorf("Packages() = %v, want %s not walked", pkgs, dir)
				}
			}
		})
	}
}

// inventoryFixture is a fixture repository whose inventory names nothing: a module that holds a
// package of internal/dispatch, one that holds a claimed directory outside the fixed roots, one
// that holds the wire root, one that claims a file of internal/cistore, and shared packages.
func inventoryFixture() map[string]string {
	return map[string]string{
		ArchitectureDir + "/dispatch-server.md":        "---\ntitle: Dispatch server\n---\n",
		ArchitectureDir + "/dispatch-lib.md":           noteText("dispatch-server", nil, WireRoot),
		ArchitectureDir + "/dispatch-asks.md":          noteText("dispatch-server", nil, dispatchDir+"/asks"),
		ArchitectureDir + "/dispatch-platform.md":      noteText("dispatch-server", nil, EnvoyTree+"/zzclaimed"),
		ArchitectureDir + "/dispatch-deploys.md":       noteText("dispatch-server", nil, EnvoyTree+"/internal/cistore/reader.go"),
		sharedPackagesFile:                             sharedPackagesText(EnvoyTree + "/internal/pglisten"),
		EnvoyTree + "/go.mod":                          "module example.com/fixture\n\ngo 1.26\n",
		dispatchDir + "/asks/asks.go":                  "package asks\n",
		EnvoyTree + "/zzclaimed/zzclaimed.go":          "package zzclaimed\n",
		EnvoyTree + "/internal/pglisten/p.go":          "package pglisten\n",
		EnvoyTree + "/internal/cistore/reader.go":      "package cistore\n",
		EnvoyTree + "/internal/cistore/cistore.go":     "package cistore\n",
		EnvoyTree + "/internal/contracts/contracts.go": "package contracts\n",
	}
}

// sharedPackagesText is a shared-packages.txt holding one path and reason per line.
func sharedPackagesText(shared ...string) string {
	var b strings.Builder
	for _, name := range shared {
		b.WriteString(name)
		b.WriteString("\ta reason.\n")
	}
	return b.String()
}

type inventoryLists struct {
	outside []string // Paths under packages/envoy, each held by a module or shared, and not both.
	shared  []string // The shared Go files of internal/cistore and internal/contracts, under packages/envoy.
}

// inventoryProblems reads the notes of repo with the reader, keeping every claim that does not
// conflict, and names every problem of the inventory, each once: each claim conflict with both of
// its notes; each package of the walk that no module holds; each package of a wire family that
// neither its own module nor dispatch-lib claims; each directory and Go file that the lint cannot
// read, test files among them; a shared-packages.txt that cannot be read, and each of its lines
// that has no tab and reason, an empty path or no reason, or a path that is listed more than once,
// does not exist or cannot be read; each outside path that is held and shared, or neither; and
// each Go file of internal/cistore and internal/contracts that is a module's file claim and in the
// shared list, or neither. It returns the set for its caller's OrderProblems.
func inventoryProblems(t *testing.T, repo fs.FS, lists inventoryLists) (*Set, []Problem) {
	t.Helper()
	model, err := readArchitectureNotes(repo)
	if err != nil {
		t.Fatal(err)
	}
	set := &Set{}
	var problems []Problem
	if err := set.setModules(repo, model); err != nil {
		joined, ok := err.(interface{ Unwrap() []error })
		if !ok {
			t.Fatal(err)
		}
		for _, err := range joined.Unwrap() {
			problems = append(problems, Problem{Message: err.Error()})
		}
	}
	pkgs, err := set.Packages()
	if err != nil {
		t.Fatal(err)
	}
	for _, pkg := range pkgs {
		if set.PackageModule(pkg.Dir) == "" {
			problems = append(problems, Problem{pkg.Dir, pkg.Dir + " has no Dispatch module claim"})
		}
		// A package below the wire root is held only where dispatch-lib or the module of its
		// family's name claims the family's directory.
		if rest, ok := strings.CutPrefix(pkg.Dir, WireRoot+"/"); ok {
			family, _, _ := strings.Cut(rest, "/")
			root := WireRoot + "/" + family
			if !slices.ContainsFunc(set.claims, func(c claim) bool {
				return c.kind == directoryClaim && c.path == root && (c.module == family || c.module == "lib")
			}) {
				problems = append(problems, Problem{pkg.Dir, fmt.Sprintf("%s: neither dispatch-%s.md nor dispatch-lib.md claims the wire family %s", pkg.Dir, family, root)})
			}
		}
	}
	problems = append(problems, set.treeProblems(true)...)

	shared, sharedProblems := sharedPackages(repo)
	problems = append(problems, sharedProblems...)
	for _, rel := range lists.outside {
		name := EnvoyTree + "/" + rel
		switch module := set.PackageModule(name); {
		case module != "" && shared[name]:
			problems = append(problems, Problem{name, fmt.Sprintf("%s belongs to dispatch-%s and is listed as shared", name, module)})
		case module == "" && !shared[name]:
			problems = append(problems, Problem{name, name + " is neither held by a module nor listed in " + sharedPackagesFile})
		}
	}

	listed := map[string]bool{}
	for _, rel := range lists.shared {
		listed[EnvoyTree+"/"+rel] = true
	}
	for _, dir := range []string{EnvoyTree + "/internal/cistore", EnvoyTree + "/internal/contracts"} {
		entries, err := fs.ReadDir(repo, dir)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") {
				continue
			}
			file := path.Join(dir, entry.Name())
			switch module, err := set.ModuleOf(file); {
			case err != nil:
				problems = append(problems, Problem{file, err.Error()})
			case module != "" && listed[file]:
				problems = append(problems, Problem{file, fmt.Sprintf("%s is a file claim of the module %s and is in the test's list of shared files", file, module)})
			case module == "" && !listed[file]:
				problems = append(problems, Problem{file, file + " has no module's file claim and is not in the test's list of shared files"})
			}
		}
	}
	return set, problems
}

// sharedPackages reads packages/envoy/internal/dispatch/tables/shared-packages.txt (one
// "path\treason" per line) from repo and reports any unreadable file, malformed line, duplicate
// path, or path that does not exist in repo.
func sharedPackages(repo fs.FS) (map[string]bool, []Problem) {
	shared := map[string]bool{}
	data, err := fs.ReadFile(repo, sharedPackagesFile)
	if err != nil {
		return shared, []Problem{{sharedPackagesFile, fmt.Sprintf("%s: %v", sharedPackagesFile, err)}}
	}
	var problems []Problem
	lineNum := 0
	for raw := range strings.Lines(string(data)) {
		lineNum++
		line := strings.TrimSuffix(strings.TrimSuffix(raw, "\n"), "\r")
		at := fmt.Sprintf("%s:%d", sharedPackagesFile, lineNum)
		p, reason, ok := strings.Cut(line, "\t")
		if !ok {
			problems = append(problems, Problem{sharedPackagesFile, fmt.Sprintf("%s: %q has no tab and reason", at, line)})
			continue
		}
		if strings.TrimSpace(p) == "" {
			problems = append(problems, Problem{sharedPackagesFile, fmt.Sprintf("%s: empty path in %q", at, line)})
			continue
		}
		if strings.TrimSpace(reason) == "" {
			problems = append(problems, Problem{p, fmt.Sprintf("%s: %s has no reason", at, p)})
			continue
		}
		if shared[p] {
			problems = append(problems, Problem{p, fmt.Sprintf("%s: %s is listed more than once", at, p)})
			continue
		}
		if _, err := fs.Stat(repo, p); err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				problems = append(problems, Problem{p, fmt.Sprintf("%s: %s does not exist", at, p)})
			} else {
				problems = append(problems, Problem{p, fmt.Sprintf("%s: %s: %v", at, p, err)})
			}
			continue
		}
		shared[p] = true
	}
	return shared, problems
}

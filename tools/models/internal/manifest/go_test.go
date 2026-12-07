package manifest

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestGoParallelMustBePositiveInteger(t *testing.T) {
	for _, value := range []any{0, -1, true, "16", 1.5, nil, 16} {
		f := newFixture(t)
		test := f.addGo(f.model, "replay")
		addComparison(f.model, "agrees", "replay")
		test["parallel"] = value
		if value == 16 {
			if got := f.load().Models()[0].GoTests[0].Parallel; got != 16 {
				t.Fatalf("decoded subtest parallelism = %d, want 16", got)
			}
		} else {
			f.refused("go_tests[0].parallel", "expected a positive integer")
		}
	}
}

// The metadata reads run under the caller's context, so an interrupt or the
// model's limit reaches the go commands they start.
func TestValidationInputsStopOnTheCallersContext(t *testing.T) {
	f := newFixture(t)
	test := f.addGo(f.model, "replay")
	test["module"], test["package"] = "products/app", "checks"
	f.write("products/app/go.mod", "module example.com/app\ngo 1.23\n")
	f.write("products/app/checks/check_test.go", "package checks\n")
	f.save()
	if _, err := ValidationInputs(t.Context(), f.root); err != nil {
		t.Fatalf("control: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := ValidationInputs(ctx, f.root); !errors.Is(err, context.Canceled) {
		t.Errorf("a cancelled context gives %v, want context.Canceled", err)
	}
}

// The reads start no toolchain download: a "go" line newer than the installed
// toolchain is read by the installed one, which needs no network.
func TestWorkspaceReadsStartNoToolchainDownload(t *testing.T) {
	t.Setenv("GOTOOLCHAIN", "auto")
	t.Setenv("GOPROXY", "off")
	root := t.TempDir()
	put(t, root, "app/go.mod", "module example.com/app\ngo 1.99.0\n")
	w, err := Workspace(t.Context(), root, "app")
	if err != nil || w.Go != "1.99.0" {
		t.Errorf("a go.mod at go 1.99.0 reads as %q (%v), want it read by the installed toolchain", w.Go, err)
	}
}

func TestDerivedReadsIncludeReplacementAndWorkspaceInputs(t *testing.T) {
	f := newFixture(t)
	test := f.addGo(f.model, "replay")
	test["module"] = "products/app"
	test["package"] = "checks"
	f.write("go.work", "go 1.23\n\nuse (\n\t./products/app\n\t./products/other\n)\n")
	f.write("products/app/go.mod", "module example.com/app\ngo 1.23\nreplace example.com/lib => ../lib\n")
	f.write("products/app/go.sum", "")
	f.write("products/app/checks/check_test.go", "package checks\n")
	f.write("products/lib/go.mod", "module example.com/lib\ngo 1.23\n")
	f.write("products/lib/lib.go", "package lib\n")
	f.write("products/lib/go.sum", "")
	f.write("products/other/go.mod", "module example.com/other\ngo 1.23\n")
	f.write("products/other/go.sum", "")
	f.write("products/other/README.md", "")
	f.write("products/other/other.go", "package other\n")
	f.save()
	got, err := DerivedReads(t.Context(), f.root)
	if err != nil {
		t.Fatal(err)
	}
	globs := strings.Split(got, "\n")
	for _, path := range []string{
		"go.work", "go.work.sum", "products/app/go.mod", "products/app/go.sum",
		"products/other/go.mod", "products/other/go.sum",
		"products/lib/go.mod", "products/lib/go.sum", "products/app/checks/**",
	} {
		if !slices.Contains(globs, path) {
			t.Errorf("missing %s in:\n%s", path, got)
		}
	}
	t.Run("uncompiled workspace sources are not reads", func(t *testing.T) {
		for _, path := range []string{
			"**", "products/**",
			"products/other", "products/other/**", "products/other/other.go", "products/other/README.md",
			"products/lib", "products/lib/**", "products/lib/lib.go",
		} {
			if slices.Contains(globs, path) {
				t.Errorf("uncompiled workspace source %s is a read:\n%s", path, got)
			}
		}
	})
}

func TestDerivedReadsIncludeReplacementSymlinkChain(t *testing.T) {
	f := newFixture(t)
	test := f.addGo(f.model, "replay")
	test["module"], test["package"] = "products/app", "checks"
	f.write("products/app/go.mod", "module example.com/app\ngo 1.23\nreplace example.com/lib => ../linkedlib\n")
	f.write("products/app/checks/check_test.go", "package checks\n")
	f.write("products/lib/go.mod", "module example.com/lib\ngo 1.23\n")
	if err := os.Symlink("lib", filepath.Join(f.root, "products/choice")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("choice", filepath.Join(f.root, "products/linkedlib")); err != nil {
		t.Fatal(err)
	}
	f.save()
	got, err := DerivedReads(t.Context(), f.root)
	if err != nil {
		t.Fatal(err)
	}
	globs := strings.Split(got, "\n")
	for _, path := range []string{"products/choice", "products/linkedlib", "products/lib/go.mod", "products/lib/go.sum"} {
		if !slices.Contains(globs, path) {
			t.Errorf("replacement path %s missing from read inputs:\n%s", path, got)
		}
	}
	for _, path := range []string{"products/lib", "products/lib/**"} {
		if slices.Contains(globs, path) {
			t.Errorf("whole module %s is a read:\n%s", path, got)
		}
	}
}

// A Go test whose workspace has a member under a symbolic link is refused by
// validation, and by the reads and the walk that callers reach without it,
// naming the member and the link: the test's own module under pk -> real, by
// a relative or an absolute link, and a module the root go.work uses there.
// The same modules under no link validate.
func TestGoTestMemberUnderALinkIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name, module, use string
		absolute, linked  bool
	}{
		{"the test's module, by a relative link", "pk/mod", "", false, true},
		{"the test's module, by an absolute link", "pk/mod", "", true, true},
		{"a module the root go.work uses", "app", "./pk/mod", false, true},
		{"control: the test's module under no link", "real/mod", "", false, false},
		{"control: a used module under no link", "app", "./real/mod", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			test := f.addGo(f.model, "replay")
			test["module"], test["package"] = tc.module, "checks"
			addComparison(f.model, "goAgrees", "replay")
			for _, dir := range []string{"real/mod", "app"} {
				f.write(dir+"/go.mod", "module example.com/"+filepath.Base(dir)+"\ngo 1.23\n")
				f.write(dir+"/checks/check_test.go", "package checks\n")
			}
			if tc.use != "" {
				f.write("go.work", "go 1.23\n\nuse (\n\t./app\n\t"+tc.use+"\n)\n")
			}
			target := "real"
			if tc.absolute {
				root, err := filepath.EvalSymlinks(f.root)
				if err != nil {
					t.Fatal(err)
				}
				target = filepath.Join(root, "real")
			}
			if tc.linked {
				if err := os.Symlink(target, filepath.Join(f.root, "pk")); err != nil {
					t.Fatal(err)
				}
			}
			if !tc.linked {
				f.valid(1)
				if _, err := DerivedReads(t.Context(), f.root); err != nil {
					t.Fatalf("the reads of a workspace under no link: %v", err)
				}
				return
			}
			const reason = "Go module pk/mod is under the symbolic link pk: Go joins"
			f.refused("go_tests[0].module", reason)
			if _, err := DerivedReads(t.Context(), f.root); err == nil || !strings.Contains(err.Error(), reason) {
				t.Errorf("the reads give %v, want the refusal %q", err, reason)
			}
			if _, err := Workspace(t.Context(), f.root, tc.module); err == nil || !strings.Contains(err.Error(), reason) {
				t.Errorf("the walk gives %v, want the refusal %q", err, reason)
			}
		})
	}
}

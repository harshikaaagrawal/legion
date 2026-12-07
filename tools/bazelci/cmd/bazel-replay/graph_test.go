package main

import (
	"slices"
	"strings"
	"testing"
)

func TestGraphReadsTheCapturedQuery(t *testing.T) {
	g := capturedGraph(t)
	if g.Rules != 66 || g.SourceFiles != 53 || g.GeneratedFiles != 0 || g.Others != 1 {
		t.Errorf("%d rules, %d source files, %d generated files, %d others; want 66, 53, 0 and 1 (the dump's types)", g.Rules, g.SourceFiles, g.GeneratedFiles, g.Others)
	}
	// A target reads its own sources and its package's BUILD file; the files of @bazel_tools and
	// the other external repositories it holds are no files of the repository.
	for label, want := range map[string][]string{
		"//:pass_test": {"BUILD.bazel", "pass_test.sh"},
		"//:gen":       {"BUILD.bazel"},
	} {
		got, err := g.Files(label)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, want) {
			t.Errorf("%s reads %v, want %v", label, got, want)
		}
	}
	if class, _, ok := g.Rule("//:pass_test"); !ok || class != "sh_test" {
		t.Errorf("//:pass_test: class %q, found %v", class, ok)
	}
	if _, _, ok := g.Rule("//:pass_test.sh"); ok {
		t.Error("a source file reads as a rule")
	}
	requested := []string{"//:fail_test", "//:flaky_test", "//:gen", "//:pass_test", "//:reports_test", "//:sharded_test", "//:timeout_test"}
	x, err := g.index(requested)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		files []string
		want  string
	}{
		{[]string{"pass_test.sh"}, "//:pass_test"},
		{[]string{"pass_test.sh", "sharded_test.sh"}, "//:pass_test //:sharded_test"},
		// The BUILD file declares every rule; MODULE.bazel is no file of the graph, and every
		// target reads it.
		{[]string{"BUILD.bazel"}, strings.Join(requested, " ")},
		{[]string{"MODULE.bazel"}, strings.Join(requested, " ")},
		{[]string{"defs/rules.bzl"}, strings.Join(requested, " ")},
		// A file no target reads reaches none.
		{[]string{"README.md"}, ""},
	} {
		if got := strings.Join(x.reach(c.files), " "); got != c.want {
			t.Errorf("a change to %v reaches %q, want %q", c.files, got, c.want)
		}
	}
	if _, err := g.index([]string{"//:pass_test.sh"}); err == nil {
		t.Error("a source file is taken as a requested target")
	}
	if _, err := g.index([]string{"//:absent"}); err == nil {
		t.Error("a label the graph does not hold is taken as a requested target")
	}
}

func TestKeysFollowTheContentOfTheFilesATargetReads(t *testing.T) {
	g := capturedGraph(t)
	requested := []string{"//:fail_test", "//:pass_test", "//:timeout_test"}
	x, err := g.index(requested)
	if err != nil {
		t.Fatal(err)
	}
	k := &keyer{index: x, n: len(requested), bases: map[*Tree][]key{}}
	main := &Tree{Commit: "m", Files: map[string]string{"pass_test.sh": "p1", "fail_test.sh": "f1", "README.md": "r1"}}
	// A run over main's tree that edits fail_test.sh, and the same tree written whole.
	over := k.keys(&Run{Base: main, Tree: map[string]string{"fail_test.sh": "f2"}})
	flat := k.keys(&Run{Tree: map[string]string{"pass_test.sh": "p1", "fail_test.sh": "f2", "README.md": "r9"}})
	if !slices.Equal(over, flat) {
		t.Errorf("one content, two keys: %v and %v", over, flat)
	}
	// A run that edits fail_test.sh back to main's content shares main's keys; the base's tree
	// gives 0 to a target whose files it holds unchanged.
	back := k.keys(&Run{Base: main, Tree: map[string]string{"fail_test.sh": "f1"}})
	if !slices.Equal(back, k.keys(&Run{Base: main})) {
		t.Errorf("an edit back to main's content changes a key: %v", back)
	}
	if over[2] != (key{}) || over[0] == (key{}) || over[0] == back[0] || over[1] != back[1] {
		t.Errorf("keys %v and %v: //:timeout_test reads no changed file, //:fail_test's edit changes its key alone", over, back)
	}
	// A global file changes every key.
	global := k.keys(&Run{Base: main, Tree: map[string]string{"MODULE.bazel": "x"}})
	for i := range global {
		if global[i] == k.keys(&Run{Base: main})[i] {
			t.Errorf("MODULE.bazel leaves %s's key", requested[i])
		}
	}
}

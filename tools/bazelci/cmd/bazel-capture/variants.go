package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// variantNames are the values of capture-ws/variant.bzl, in its order, and baselineValues the
// baseline's (the file as the repository holds it).
var (
	variantNames   = []string{"ARGS", "LINK_TARGET", "SYMLINK_TARGET", "TREE_FILES", "EMPTY_DIRECTORY", "EMPTY_FILE", "EXEC_PROPERTIES"}
	baselineValues = map[string]string{
		"ARGS":            `["--mode=a"]`,
		"LINK_TARGET":     `"link_a.txt"`,
		"SYMLINK_TARGET":  `"target-a"`,
		"TREE_FILES":      `["one.txt"]`,
		"EMPTY_DIRECTORY": `False`,
		"EMPTY_FILE":      `False`,
		"EXEC_PROPERTIES": `{"capture-variant": "a"}`,
	}
)

// inputsVariant is one run of //:inputs_test: the baseline, a cached or audit-mode run of it, or a
// run that changes one input.
type inputsVariant struct {
	name, header string
	// values replace the baseline's in variant.bzl.
	values map[string]string
	// source is a line added to inputs_test.sh.
	source string
	// env is --test_env=CAPTURE_VARIANT's value ("a" when empty).
	env string
	// clean runs bazel clean first.
	clean bool
	flags []string
}

var inputsVariants = []inputsVariant{
	{name: "baseline", header: "//:inputs_test with the baseline's inputs, after bazel clean, with a new disk cache.", clean: true},
	{name: "cached", header: "The baseline again after bazel clean: the disk cache serves the test spawn.", clean: true},
	{name: "audit", header: "The baseline after bazel clean in the daily audit mode.", clean: true, flags: []string{"--nocache_test_results", "--noremote_accept_cached"}},
	{name: "source-content", header: "inputs_test.sh with one more line.", source: "# variant: source-content"},
	{name: "data-file", header: "The data directory datadir with a second file.", values: map[string]string{"TREE_FILES": `["one.txt", "two.txt"]`}},
	{name: "empty-directory", header: "The empty directory emptydir in the test's data.", values: map[string]string{"EMPTY_DIRECTORY": `True`}},
	{name: "symlink-target", header: "The unresolved symlink dangling with another target.", values: map[string]string{"SYMLINK_TARGET": `"target-b"`}},
	{name: "runfiles-mapping", header: "The runfiles symlink mapped.txt pointing at link_b.txt, which holds link_a.txt's bytes.", values: map[string]string{"LINK_TARGET": `"link_b.txt"`}},
	{name: "empty-file", header: "The empty file empty.txt in the test's data.", values: map[string]string{"EMPTY_FILE": `True`}},
	{name: "argument", header: "Another argument.", values: map[string]string{"ARGS": `["--mode=b"]`}},
	{name: "environment", header: "Another value of the test's environment variable CAPTURE_VARIANT.", env: "b"},
	{name: "platform", header: "Another exec_properties value, the test spawn's platform property.", values: map[string]string{"EXEC_PROPERTIES": `{"capture-variant": "b"}`}},
}

// captureVariants runs //:inputs_test in a copy of capture-ws (and capture-ext) once per
// variant, each changing one input of the baseline, and keeps each run's compact log in
// bazel/variants/<name>.
func (o *options) captureVariants(ctx context.Context, session *recorder, stderr io.Writer, out, scratch string) (err error) {
	// One Bazel server at a time: the variants' workspace has its own.
	if err := session.expect(ctx, o.bazelCommand("shutdown"), 0); err != nil {
		return err
	}
	root := filepath.Join(scratch, "variants")
	if err := freshDir(root); err != nil {
		return err
	}
	for _, name := range []string{"capture-ws", "capture-ext"} {
		if err := copyTree(filepath.Join(o.testdata, name), filepath.Join(root, name)); err != nil {
			return err
		}
	}
	session.note("copy capture-ws and capture-ext into %s", root)
	ws := filepath.Join(root, "capture-ws")
	script, err := os.ReadFile(filepath.Join(ws, "inputs_test.sh"))
	if err != nil {
		return err
	}
	disk := filepath.Join(root, "disk-cache")
	if err := freshDir(disk); err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, session.expect(context.WithoutCancel(ctx), o.bazelCommandIn(ws, "shutdown"), 0))
	}()
	for _, v := range inputsVariants {
		dir := filepath.Join(out, "variants", v.name)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		r := &recorder{stderr: stderr}
		r.note("variant %s", v.name)
		var bzl strings.Builder
		bzl.WriteString("# Written by bazel-capture for the variant " + v.name + ".\n")
		for _, name := range variantNames {
			value := baselineValues[name]
			if changed, ok := v.values[name]; ok {
				value = changed
			}
			fmt.Fprintf(&bzl, "%s = %s\n", name, value)
		}
		if err := os.WriteFile(filepath.Join(ws, "variant.bzl"), []byte(bzl.String()), 0o644); err != nil {
			return err
		}
		r.note("write variant.bzl: %s", strings.ReplaceAll(strings.TrimSpace(bzl.String()), "\n", "; "))
		src := string(script)
		if v.source != "" {
			src += v.source + "\n"
			r.note("add the line %q to inputs_test.sh", v.source)
		}
		if err := os.WriteFile(filepath.Join(ws, "inputs_test.sh"), []byte(src), 0o755); err != nil {
			return err
		}
		if v.clean {
			if err := r.expect(ctx, o.bazelCommandIn(ws, "clean"), 0); err != nil {
				return err
			}
		}
		env := v.env
		if env == "" {
			env = "a"
		}
		flags := invocationFlags(dir)
		for i, f := range flags {
			if strings.HasPrefix(f, "--build_event_json_file=") {
				flags[i] = "--build_event_json_file=" + filepath.Join(root, v.name+".bep.json")
			}
		}
		args := append([]string{"test"}, flags...)
		args = append(args, "--disk_cache="+disk, "--test_env=CAPTURE_VARIANT="+env)
		args = append(args, v.flags...)
		args = append(args, "//:inputs_test")
		err := r.expect(ctx, o.bazelCommandIn(ws, args...), 0)
		session.lines = append(session.lines, r.lines...)
		if err != nil {
			return fmt.Errorf("variant %s: %w", v.name, err)
		}
		if err := r.write(dir, v.header); err != nil {
			return err
		}
	}
	return nil
}

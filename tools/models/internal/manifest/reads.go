package manifest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode"
)

// PatchPaths maps the paths in a -p1 unified diff to whether the patch creates them.
func PatchPaths(path string) (map[string]bool, error) {
	data, err := ReadSource(path)
	if err != nil {
		return nil, err
	}
	lines := slices.Collect(Lines(string(data)))
	paths := make(map[string]bool)
	for i := 0; i+2 < len(lines); i++ {
		old, new := lines[i], lines[i+1]
		if !strings.HasPrefix(old, "--- ") || !strings.HasPrefix(new, "+++ ") || !strings.HasPrefix(lines[i+2], "@@ ") {
			continue
		}
		old, _, _ = strings.Cut(old[4:], "\t")
		new, _, _ = strings.Cut(new[4:], "\t")
		for j, name := range []string{old, new} {
			if name == "/dev/null" {
				continue
			}
			trimmed, ok := strings.CutPrefix(name, []string{"a/", "b/"}[j])
			if !ok || !relative(trimmed) {
				return nil, errors.New("diff paths must use a/<path> and b/<path>")
			}
			paths[trimmed] = paths[trimmed] || old == "/dev/null"
		}
	}
	if len(paths) == 0 {
		return nil, errors.New("expected a unified diff with a/<path> and b/<path> headers")
	}
	return paths, nil
}

// AbsoluteLinkRefusal says why a fault must not patch one of the paths it
// names, or "" when it may patch each of them. A fault may retarget only a
// relative link: a scratch tree copies no absolute link, and the preimage of
// such a patch is a path of the machine that wrote it.
func AbsoluteLinkRefusal(root string, paths map[string]bool) string {
	for _, name := range slices.Sorted(maps.Keys(paths)) {
		path := filepath.Clean(name)
		full := filepath.Join(root, path)
		info, err := os.Lstat(full)
		if err != nil || info.Mode()&os.ModeSymlink == 0 {
			continue
		}
		target, err := os.Readlink(full)
		if err != nil || !filepath.IsAbs(target) {
			continue
		}
		return fmt.Sprintf("retargets %s, a symlink whose target %s is absolute; a fault may retarget only a relative link", path, target)
	}
	return ""
}

type readPath struct{ path, role string }
type validationRead struct{ glob, model, role string }

const goModuleDirectory = "Go module directory"

func nearestExistingParent(root, path string) string {
	for parent := filepath.Dir(path); ; parent = filepath.Dir(parent) {
		if parent == "." || fileKind(filepath.Join(root, parent), "directory") {
			return parent
		}
	}
}

func faultPatchPaths(model object) ([]readPath, error) {
	var paths []readPath
	faults, ok := model.get("faults").([]any)
	if !ok {
		return nil, errors.New("expected an array of faults")
	}
	for _, item := range faults {
		f, ok := item.(object)
		if !ok || !relative(f.get("patch")) {
			return nil, errors.New("expected a fault with a relative patch path")
		}
		paths = append(paths, readPath{filepath.Clean(f.text("patch")), "fault patch"})
	}
	return paths, nil
}

func validationPaths(ctx context.Context, m object, root string, forCopy bool) ([]readPath, error) {
	var paths []readPath
	add := func(value any, role string) error {
		if !relative(value) {
			return fmt.Errorf("bad %s", role)
		}
		paths = append(paths, readPath{filepath.Clean(value.(string)), role})
		return nil
	}
	if err := add(m.get("dir"), "model directory"); err != nil {
		return nil, err
	}
	code, ok := m.get("code").([]any)
	if !ok {
		return nil, errors.New("expected an array of code paths")
	}
	for _, p := range code {
		if err := add(p, "modelled code path"); err != nil {
			return nil, err
		}
	}
	patches, err := faultPatchPaths(m)
	if err != nil {
		return nil, err
	}
	for _, p := range patches {
		paths = append(paths, p)
		full := filepath.Join(root, p.path)
		if !fileKind(full, "file") {
			continue
		}
		resolved, err := filepath.EvalSymlinks(full)
		if err != nil || !Within(root, resolved) {
			return nil, errors.New("fault patch leaves the repository")
		}
		targets, err := PatchPaths(full)
		if err != nil {
			return nil, err
		}
		for _, name := range slices.Sorted(maps.Keys(targets)) {
			path := filepath.Clean(name)
			if targets[name] && !fileKind(filepath.Join(root, path), "path") {
				path = nearestExistingParent(root, path)
			}
			paths = append(paths, readPath{path, "fault patch target"})
		}
	}
	inputs, ok := m.get("inputs").([]any)
	if !ok {
		return nil, errors.New("expected an array of inputs")
	}
	for _, item := range inputs {
		in, ok := item.(object)
		if !ok {
			return nil, errors.New("expected an input object")
		}
		if !in.has("family") {
			if err := add(in.get("path"), "input path"); err != nil {
				return nil, err
			}
			continue
		}
		if !relative(in.get("path")) {
			return nil, errors.New("bad input path")
		}
		if args, _ := in.get("generate").([]any); len(args) != 0 {
			program, _ := args[0].(string)
			pin := generatorPins[program]
			if pin.path != "" {
				paths = append(paths, readPath{pin.path, "generator tool pin"})
			}
			if relative(program) && !GeneratorIsTool(root, program) {
				paths = append(paths, readPath{filepath.Clean(program), "generator program"})
			}
		}
	}
	if !m.has("kind") {
		return nil, errors.New("missing model kind")
	}
	if m.text("kind") == "lean" {
		c := m.obj("lean")
		if !relative(c.get("proofs")) {
			return nil, errors.New("bad Lean proofs file")
		}
		paths = append(paths, readPath{filepath.Join(m.text("dir"), c.text("proofs")), "Lean proofs file"})
		if err := add(c.get("axioms_script"), "Lean axioms script path"); err != nil {
			return nil, err
		}
	}
	tests, err := (validator{}).optionalArray(m, "go_tests", "go_tests")
	if err != nil {
		return nil, err
	}
	for _, item := range tests {
		test, ok := item.(object)
		if !ok || !relative(test.get("module")) || !relative(test.get("package")) {
			return nil, errors.New("bad Go test path")
		}
		module := filepath.Clean(test.text("module"))
		modFile := filepath.Join(module, "go.mod")
		hasModule := RegularFile(filepath.Join(root, modFile))
		paths = append(paths, readPath{module, goModuleDirectory})
		if forCopy || !hasModule {
			paths = append(paths, readPath{modFile, "Go module file"})
		}
		paths = append(paths, readPath{filepath.Join(module, test.text("package")), "Go package directory"})
		if hasModule {
			workspace, err := Workspace(ctx, root, module)
			if err != nil {
				return nil, err
			}
			if forCopy {
				// Nested commands need the full modules to validate every
				// model. Copy the targets of linked go.mod files too.
				for _, local := range workspace.Directories[1:] {
					paths = append(paths, readPath{local, "Go workspace module"})
				}
				for _, local := range workspace.Directories {
					pin := filepath.Join(local, "go.mod")
					read, err := workspace.Resolve(pin)
					if err != nil {
						return nil, err
					}
					if read != pin {
						paths = append(paths, readPath{read, "Go module file"})
					}
				}
			} else {
				// The CI gate lists the compiled packages separately. The
				// workspace walk adds metadata, not module source trees.
				pins, err := workspace.ModulePins()
				if err != nil {
					return nil, err
				}
				for _, pin := range pins {
					paths = append(paths, readPath{pin, "Go module pin"})
				}
			}
			for _, input := range workspace.Inputs {
				if forCopy || workspace.links[input] != "" {
					paths = append(paths, readPath{input, "Go replacement path"})
				}
			}
			for _, missing := range workspace.Missing {
				role := "Go replacement target"
				if filepath.Base(missing) == "go.mod" {
					role = "Go module pin"
				}
				paths = append(paths, readPath{missing, role})
			}
		}
	}
	return paths, nil
}

// ValidationInputs lists the source paths a nested command needs to load the
// complete manifest before it applies model selection.
func ValidationInputs(ctx context.Context, root string) ([]string, error) {
	m, err := read(root)
	if err != nil {
		return nil, err
	}
	var inputs []string
	for _, item := range m.models {
		model, ok := item.(object)
		if !ok {
			return nil, errors.New("expected a model object")
		}
		paths, err := validationPaths(ctx, model, root, true)
		if err != nil {
			return nil, err
		}
		for _, path := range paths {
			if path.role != goModuleDirectory && !(path.role == "fault patch target" && path.path == ".") {
				inputs = append(inputs, path.path)
			}
		}
	}
	return inputs, nil
}

// A path's first unspellable component and everything below it are covered by
// a directory glob for the nearest existing directory above that component.
func globSpelling(root, path string) string {
	for i, r := range path {
		if unicode.IsLetter(r) || unicode.IsNumber(r) || strings.ContainsRune("_./ -", r) {
			continue
		}
		return filepath.Join(nearestExistingParent(root, path[:i]), "**")
	}
	return path
}

// manifestReads reads just enough of the manifest to derive paths, without validation or output.
func manifestReads(ctx context.Context, root string) ([]validationRead, error) {
	root, err := filepath.EvalSymlinks(root)
	if err != nil {
		return nil, err
	}
	m, err := read(root)
	if err != nil {
		return nil, err
	}
	var found []validationRead
	for i, item := range m.models {
		model, ok := item.(object)
		v := modelValidator(i, model)
		if !ok {
			return nil, v.error("model", "expected an object")
		}
		id, ok := model.get("id").(string)
		if !ok {
			return nil, v.error("id", "expected a model id")
		}
		paths, err := validationPaths(ctx, model, root, false)
		if err != nil {
			return nil, v.error("", err.Error())
		}
		for _, p := range paths {
			// The module's existence is checked, but its directory is not
			// a source input.
			if p.role == goModuleDirectory {
				continue
			}
			path := p.path
			full := filepath.Join(root, path)
			switch {
			case p.role == "Go replacement path":
			case p.role == "Go module pin":
				// Keep the pin even when absent; the CI reader covers it
				// at its nearest existing parent until it is created.
			case fileKind(full, "file"):
			case !fileKind(full, "path"):
				path = filepath.Join(nearestExistingParent(root, path), "**")
			case fileKind(full, "directory"):
				path = filepath.Join(path, "**")
			default:
				continue
			}
			spelling := strings.TrimSuffix(path, "/**")
			if safe := globSpelling(root, spelling); safe != spelling {
				path = safe
			}
			found = append(found, validationRead{path, id, p.role})
		}
	}
	return found, nil
}

// DerivedReads returns the sorted, deduplicated glob file consumed by the text-checks gate.
func DerivedReads(ctx context.Context, root string) (string, error) {
	entries, err := manifestReads(ctx, root)
	if err != nil {
		return "", err
	}
	globs := make(set, len(entries)+len(rootMarkers))
	for _, path := range rootMarkers {
		globs[path] = true
	}
	for _, entry := range entries {
		globs[entry.glob] = true
	}
	if globs["**"] {
		return "**\n", nil
	}
	delete(globs, "tests/models/**")
	for glob := range globs {
		for dir := filepath.Dir(glob); dir != "."; dir = filepath.Dir(dir) {
			if dir == "tests/models" || globs[filepath.Join(dir, "**")] && glob != filepath.Join(dir, "**") {
				delete(globs, glob)
				break
			}
		}
	}
	return strings.Join(slices.Sorted(maps.Keys(globs)), "\n") + "\n", nil
}

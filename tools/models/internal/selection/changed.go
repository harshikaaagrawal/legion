package selection

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sjawhar/legion/tools/models/internal/checker"
	"github.com/sjawhar/legion/tools/models/internal/manifest"
)

var globalPaths = []string{manifest.Path, "tools/models", "tools/go.mod", "tools/go.sum", manifest.ToolRows, ".github/scripts/ci-tools.sh",
	"go.work", "go.work.sum", ".github/actions/go-test-events-upload", ".github/workflows/ci.yaml", ".github/workflows/ci-job-formal-models.yaml"}

// Git runs git at the repository root and returns its stdout.
func Git(ctx context.Context, root string, args ...string) (string, error) {
	out := checker.Capture(ctx, checker.Command{Args: append([]string{"git"}, args...), Dir: root, Timeout: 30 * time.Second, SplitStderr: true})
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if out.Incomplete() {
		return "", fmt.Errorf("git: %s", out.Problem)
	}
	if out.Code != 0 {
		return "", &Error{"git: " + manifest.OneLine(out.Stderr)}
	}
	return out.Text, nil
}

func ChangedPaths(ctx context.Context, root, rev string) ([]string, error) {
	base, err := Git(ctx, root, "rev-parse", "--verify", "--end-of-options", rev+"^{commit}")
	if err != nil {
		return nil, err
	}
	diff, err := Git(ctx, root, "diff", "--name-only", "-z", "--no-renames", strings.TrimSpace(base), "HEAD", "--")
	if err != nil || diff == "" {
		return nil, err
	}
	return strings.Split(strings.TrimSuffix(diff, "\x00"), "\x00"), nil
}

type ListPackages func(context.Context, manifest.GoTest) (map[string][]string, error)

func Changed(ctx context.Context, root string, models []Model, changed []string, list ListPackages, stderr io.Writer) []Model {
	if len(changed) == 0 {
		return nil
	}
	parents, paths := map[string]bool{}, map[string]bool{}
	for _, p := range changed {
		if slices.ContainsFunc(globalPaths, func(global string) bool { return manifest.Within(global, p) }) {
			return models
		}
		parents[filepath.Dir(p)], paths[filepath.Clean(p)] = true, true
	}
	var selected []Model
	for _, model := range models {
		if ctx.Err() != nil {
			break
		}
		keys := append([]string{model.Dir}, model.Code...)
		for _, f := range model.Faults {
			keys = append(keys, f.Patch)
		}
		for _, input := range model.Inputs {
			if input.Family == "" {
				keys = append(keys, input.Path)
			} else {
				for _, path := range input.GeneratorFiles {
					if !strings.Contains(path, manifest.ShardToken) {
						keys = append(keys, path)
					}
				}
			}
		}
		switch model.Kind {
		case "lean":
			keys = append(keys, model.Lean.AxiomsScript, ".github/actions/install-elan")
		case "quint":
			keys = append(keys, ".github/actions/install-model-tools")
		}
		if model.usesPinnedBun {
			keys = append(keys, ".bun-version", ".github/actions/setup-bun")
		}
		for _, test := range model.GoTests {
			keys = append(keys, filepath.Join(test.Module, "go.mod"), filepath.Join(test.Module, "go.sum"), filepath.Join(test.Module, test.Package))
			if test.Postgres {
				// The settings script reads a Postgres service's settings back, and it
				// fetches the workflow revision it holds the server to through
				// fetch-depth-if-shallow.sh, so a change to either selects the model.
				keys = append(keys, ".github/scripts/postgres-service-settings.sh", ".github/scripts/fetch-depth-if-shallow.sh")
			}
		}
		keys = append(keys, model.LinkTargets(keys)...)
		keys = append(keys, model.NestedLinkTargets()...)
		matched := slices.ContainsFunc(changed, func(p string) bool {
			return slices.ContainsFunc(keys, func(key string) bool { return pathsOverlap(key, p) })
		})
		if !matched {
			matched = slices.ContainsFunc(model.Inputs, func(input manifest.Input) bool {
				return input.Family != "" && familyChanged(input, changed)
			})
		}
		if !matched {
			matched = slices.ContainsFunc(model.GoTests, func(test manifest.GoTest) bool {
				workspace, err := manifest.Workspace(ctx, root, test.Module)
				if err != nil {
					noteUnknown(stderr, model.ID, err)
					return true
				}
				// The go.mod and go.sum of every module of the workspace, the
				// test's own, each one the root go.work uses and each one a
				// local replacement in the root go.work or in one of those
				// modules' go.mod files names, at any version, are read as
				// part of the test's build list. Go decides which of those
				// replacements apply, so a target Go never reads selects the
				// model too: a selection too many, never one missed. Go reads
				// no replacement in the go.mod of a module it reached through
				// one, so a replacement there selects nothing. No member of
				// the workspace is under a linked directory: validation refuses
				// one, so select and run stop before selection, and the walk
				// refuses one where selection runs without validation. The rule
				// covers members only; a replacement target may be reached
				// through links. A pin may be a link too, which Go reads at its
				// target: that target selects the model too, with each link on
				// the way, which Resolve adds to the inputs.
				pins, err := workspace.ModulePins()
				if err != nil {
					noteUnknown(stderr, model.ID, err)
					return true
				}
				if slices.ContainsFunc(workspace.Inputs, func(input string) bool { return paths[input] }) {
					return true
				}
				// A target the checkout does not hold as a module is left out
				// of the build, so a change that makes it one, at or under
				// the path the walk found missing, selects the model.
				if slices.ContainsFunc(workspace.Missing, func(missing string) bool {
					return slices.ContainsFunc(changed, func(p string) bool { return manifest.Within(missing, p) })
				}) {
					return true
				}
				if slices.ContainsFunc(changed, func(p string) bool {
					return slices.ContainsFunc(pins, func(key string) bool { return manifest.Within(key, p) || manifest.Within(p, key) })
				}) {
					return true
				}
				// A fault's patch may make the workspace reach modules this one
				// does not, as the runner's fault tree reads it: the same walk
				// over the patched workspace (FaultWorkspace). A change to one
				// of those changes what the fault's test builds, so a change
				// under one, under a target that walk found missing, or to a
				// path it read on the way selects the model. The walk reads only
				// the go.work, each module's go.mod where Resolve leads (the
				// pins) and the paths on the way (Inputs), so a patch that
				// changes none of those, and creates or deletes no go.mod or
				// go.work, leaves the patched walk where this one is, and the
				// listing below decides which of its modules' files the test
				// compiles. A patch that changes one may make Go build a module
				// this walk only copies, such as a target the root go.work
				// stands over, which the listing does not name, so then a change
				// under any module of the patched walk selects the model.
				for _, fault := range model.Faults {
					if !slices.ContainsFunc(model.Properties, func(p manifest.Property) bool { return p.Name == fault.Violates && p.GoTest == test.Name }) {
						continue
					}
					patched, err := workspace.FaultWorkspace(ctx, fault.Patch)
					if ctx.Err() != nil {
						return false
					}
					var touched map[string]bool
					if err == nil {
						touched, err = manifest.PatchPaths(filepath.Join(root, fault.Patch))
					}
					if err != nil {
						noteUnknown(stderr, model.ID, fmt.Errorf("the workspace of fault %s: %w", fault.Name, err))
						return true
					}
					rewired := false
					for name := range touched {
						name = filepath.Clean(name)
						base := filepath.Base(name)
						rewired = rewired || base == "go.mod" || base == "go.work" || slices.Contains(pins, name) || slices.Contains(workspace.Inputs, name)
					}
					reached := append(slices.Clone(patched.Directories), patched.Missing...)
					if !rewired {
						reached = slices.DeleteFunc(reached, func(local string) bool {
							return slices.Contains(workspace.Directories, local) || slices.Contains(workspace.Missing, local)
						})
					}
					if slices.ContainsFunc(patched.Inputs, func(input string) bool { return paths[input] }) || slices.ContainsFunc(reached, func(local string) bool {
						return slices.ContainsFunc(changed, func(p string) bool { return manifest.Within(local, p) })
					}) {
						return true
					}
				}
				if !slices.ContainsFunc(workspace.Directories, func(directory string) bool {
					return slices.ContainsFunc(changed, func(p string) bool { return manifest.Within(directory, p) })
				}) {
					return false
				}
				packages, err := list(ctx, test)
				if ctx.Err() != nil {
					return false
				}
				if err != nil {
					noteUnknown(stderr, model.ID, err)
					return true
				}
				for directory, embeds := range packages {
					if parents[directory] || slices.ContainsFunc(embeds, func(file string) bool { return paths[filepath.Join(directory, file)] }) {
						return true
					}
				}
				return false
			})
		}
		if matched {
			selected = append(selected, model)
		}
	}
	return selected
}

func pathsOverlap(a, b string) bool {
	return manifest.Within(a, b) || manifest.Within(b, a)
}

func familyChanged(input manifest.Input, changed []string) bool {
	if shardTemplateChanged(input.Path, input.Shards, changed) {
		return true
	}
	for i := 1; i < len(input.Generate); i++ {
		if shardTemplateChanged(input.Generate[i], input.Shards, changed) {
			return true
		}
	}
	return false
}

func shardTemplateChanged(template string, shards int, changed []string) bool {
	if !strings.Contains(template, manifest.ShardToken) || !manifest.RelativePath(template) {
		return false
	}
	prefix, suffix, _ := strings.Cut(filepath.Clean(template), manifest.ShardToken)
	const sep = string(filepath.Separator)
	ending, tail, _ := strings.Cut(suffix, sep)
	return slices.ContainsFunc(changed, func(path string) bool {
		path = filepath.Clean(path)
		if path == "." || strings.HasPrefix(prefix, path+sep) {
			return true
		}
		rest, ok := strings.CutPrefix(path, prefix)
		if !ok {
			return false
		}
		// The shard number can only be in the component that holds the token.
		component, pathTail, _ := strings.Cut(rest, sep)
		digits, ok := strings.CutSuffix(component, ending)
		if !ok || digits == "" || digits[0] < '0' || digits[0] > '9' || (len(digits) > 1 && digits[0] == '0') {
			return false
		}
		n, err := strconv.Atoi(digits)
		return err == nil && n < shards && pathsOverlap(tail, pathTail)
	})
}

type Packages struct {
	Root   string
	mu     sync.Mutex
	Run    checker.Run
	listed map[string]map[string][]string
}

func GoPackage(pkg string) string {
	pkg = filepath.Clean(pkg)
	if pkg == "." {
		return pkg
	}
	return "./" + filepath.ToSlash(pkg)
}

func GoTags(tags []string) []string {
	if len(tags) == 0 {
		return nil
	}
	return []string{"-tags", strings.Join(tags, ",")}
}

// List returns repository-local dependencies and their source, test, and external test embeds.
func (p *Packages) List(ctx context.Context, test manifest.GoTest) (map[string][]string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	pkg := GoPackage(test.Package)
	key := filepath.Clean(test.Module) + "\x00" + pkg + "\x00" + strings.Join(test.Tags, ",")
	if packages, ok := p.listed[key]; ok {
		return packages, nil
	}
	root, err := filepath.EvalSymlinks(p.Root)
	if err != nil {
		return nil, err
	}
	root, err = filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	workspace, err := manifest.Workspace(ctx, root, test.Module)
	if err != nil {
		return nil, err
	}
	module := filepath.Join(root, test.Module)
	work, err := os.MkdirTemp("", "model-go-work-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(work)
	if err := workspace.Write(work, root); err != nil {
		return nil, err
	}
	if data, err := os.ReadFile(filepath.Join(root, "go.work.sum")); err == nil {
		if err := os.WriteFile(filepath.Join(work, "go.work.sum"), data, 0o600); err != nil {
			return nil, err
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	const template = `{{if not .Standard}}{{.Dir}}{{range .EmbedFiles}}{{"\t"}}{{.}}{{end}}{{range .TestEmbedFiles}}{{"\t"}}{{.}}{{end}}{{range .XTestEmbedFiles}}{{"\t"}}{{.}}{{end}}{{end}}`
	args := append([]string{"go", "list"}, GoTags(test.Tags)...)
	args = append(args, "-deps", "-test", "-f", template, pkg)
	env := checker.Environment()
	env["GOWORK"] = filepath.Join(work, "go.work")
	out := p.Run(ctx, checker.Command{Args: args, Dir: module, Env: env, Timeout: 5 * time.Minute, SplitStderr: true})
	if out.Incomplete() {
		return nil, fmt.Errorf("go list: %s", out.Problem)
	}
	if out.Code != 0 {
		if detail := manifest.OneLine(out.Stderr); detail != "" {
			return nil, fmt.Errorf("%s", detail)
		}
		return nil, fmt.Errorf("go list exited %d", out.Code)
	}
	packages := map[string][]string{}
	for line := range manifest.Lines(out.Text) {
		if line == "" {
			continue
		}
		parts := strings.Split(line, "\t")
		directory := parts[0]
		if !filepath.IsAbs(directory) || !manifest.Within(root, directory) {
			continue
		}
		// Go names a replacement's packages under the path the replacement
		// names, which may pass through links, so each is taken where the
		// kernel reads it, as the walk resolves it.
		local, err := filepath.Rel(root, directory)
		if err == nil {
			local, err = workspace.Resolve(local)
		}
		if err != nil {
			return nil, err
		}
		if !slices.ContainsFunc(workspace.Directories, func(module string) bool { return manifest.Within(module, local) }) {
			continue
		}
		packages[local] = append(packages[local], parts[1:]...)
	}
	if len(packages) == 0 {
		return nil, fmt.Errorf("go list named no package of %s for %s", test.Module, test.Package)
	}
	for dir, embeds := range packages {
		slices.Sort(embeds)
		packages[dir] = slices.Compact(embeds)
	}
	if p.listed == nil {
		p.listed = map[string]map[string][]string{}
	}
	p.listed[key] = packages
	return packages, nil
}

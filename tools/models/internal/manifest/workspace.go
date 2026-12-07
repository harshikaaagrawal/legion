package manifest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/version"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
)

// GoWorkspace is the repository-local module closure needed by a Go check.
// Directories are repository-relative; Go is the highest go line of the root
// go.work and the members.
// Directories holds the members, the modules the caller named and those the
// root go.work uses, and each module a local replacement names in the root
// go.work or in a member's go.mod, at any version. Go itself decides which of
// those replacements a build applies, so a module listed here may be one Go
// never reads: a copy and a selection too many, never a module missing.
type GoWorkspace struct {
	Directories []string
	Inputs      []string
	// Missing holds, for each local replacement target that is not a module
	// here, the first path the walk found missing on the way to it or its
	// go.mod. No module is read there, so Directories leaves the target out.
	// Its declared path is still in Inputs, which a Go tree carries as a
	// manifest-validation input, so a directory there that holds no go.mod
	// is copied. Either way the tree holds what the checkout holds, and Go
	// reports the target in both exactly when it reads it.
	Missing      []string
	Go           string
	members      []string            // the use lines, in the order Go looks replacements up in
	workReplaces []goReplacement     // the root go.work's own replacements
	rewrites     map[string][]goEdit // per member, each replace line of a module whose absolute local replacement the tree's copy must rewrite
	links        map[string]string
	left         map[string]bool
	root         string
	original     string
	fill         func(string) ([]string, error)
	roots        []string
}

// modVersion is Go's JSON shape for a module path and version.
type modVersion struct{ Path, Version string }

type goReplacement struct {
	path, version string     // the module replaced; an empty version replaces every version
	directory     string     // the repository-relative directory a local replacement names
	text          string     // a local replacement's path as the go.work writes it
	module        modVersion // the module version it is replaced by, when not local
}

// goEdit is one replace line of a member's go.mod as Mirror writes it back in
// the tree's copy. to holds the replacement text to write. directory is
// nonempty only for an absolute local path and holds its validated location.
type goEdit struct {
	path, version string
	to, directory string
}

// old is the left side as go mod edit takes it, by the line's exact key.
func (e goEdit) old() string {
	if e.version == "" {
		return e.path
	}
	return e.path + "@" + e.version
}

// goCommand runs a go metadata command at dir and returns its output. GOWORK=off
// reads the file named on the command line alone, and GOTOOLCHAIN=local keeps
// a newer "go" line from starting a download; env goes over both.
func goCommand(ctx context.Context, dir string, args []string, env ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "go", args...)
	cmd.Dir = dir
	cmd.Env = append(append(os.Environ(), "GOWORK=off", "GOTOOLCHAIN=local"), env...)
	data, err := cmd.Output()
	if err != nil {
		if exit, ok := err.(*exec.ExitError); ok {
			return nil, fmt.Errorf("go %s: %s", strings.Join(args, " "), OneLine(string(exit.Stderr)))
		}
		return nil, err
	}
	return data, nil
}

func goJSON(ctx context.Context, dir string, args []string, value any) error {
	data, err := goCommand(ctx, dir, args)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, value); err != nil {
		return fmt.Errorf("go %s: %w", strings.Join(args, " "), err)
	}
	return nil
}

// Workspace reads Go's own JSON, not a second parser for go.mod or go.work.
// It follows every local replacement of the root go.work and of the members'
// go.mod files, whether or not Go applies it; a replacement in the go.mod of
// a module Go reached through one is not followed, since Go reads none there.
func Workspace(ctx context.Context, root string, modules ...string) (GoWorkspace, error) {
	return workspace(ctx, root, "", nil, nil, modules...)
}

// InTree reads patched metadata, relocating original absolute replacements
// before resolving them so discovery never reads the original module's files.
// The copy plan came from the checkout before the patch, so a patched file may
// name a module the tree holds only part of, or none of: fill copies each
// module the patched workspace reaches and w did not, from the checkout the
// tree was copied from, and the walk reads the module there. A pin the patch
// names is copied before the patch, so a module's go.mod in the tree does not
// say the tree holds the module. fill copies each link it meets as a link and
// returns those links, which the walk then follows, so that what each leads to
// is copied too and CopyLinks makes the link as the kernel reads it.
func (w GoWorkspace) InTree(ctx context.Context, tree string, fill func(path string) ([]string, error)) (GoWorkspace, error) {
	return workspace(ctx, tree, w.root, w.Directories, fill, w.roots...)
}

// One lookup follows at most this many links, as Linux does (MAXSYMLINKS);
// filepath.EvalSymlinks would follow 255.
const maxReplacementLinks = 40

// components splits path text into its parts, keeping each "..". A link's text
// is followed one part at a time, so a ".." in it goes up from where the parts
// before it point, which is where the kernel goes up from.
func components(path string) []string {
	var parts []string
	for _, part := range strings.Split(path, string(filepath.Separator)) {
		if part != "" && part != "." {
			parts = append(parts, part)
		}
	}
	return parts
}

func outside(path string) error {
	return fmt.Errorf("Go module %s is outside the repository", path)
}

// linkOn returns the first symbolic link, repository-relative, among the
// components of path, an absolute path, or "" when it passes through none,
// leaves root or names nothing there.
func linkOn(root, path string) (string, error) {
	local, err := filepath.Rel(root, filepath.Clean(path))
	if err != nil || !filepath.IsLocal(local) {
		return "", nil
	}
	current := root
	for _, part := range components(local) {
		current = filepath.Join(current, part)
		info, err := os.Lstat(current)
		if errors.Is(err, fs.ErrNotExist) {
			return "", nil
		}
		if err != nil {
			return "", err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return filepath.Rel(root, current)
		}
	}
	return "", nil
}

// memberUnderLink refuses a member of a Go test's workspace whose path, as
// the manifest, the runner or the root go.work names it, passes through a
// symbolic link. Go joins a member's relative replacement paths to that path,
// while a scratch tree's go.work names the member where the link leads, so
// the two could build different modules.
func memberUnderLink(member, link string) error {
	return fmt.Errorf("Go module %s is under the symbolic link %s: Go joins a workspace module's relative replacement paths to the path that names it, and a scratch tree names the module where the link leads, so the two could build different modules", member, link)
}

// linkedMember refuses a Go test whose workspace has a member under a
// symbolic link (see memberUnderLink): its module, the tools module where the
// repository has one, which the runner adds, and each module the root go.work
// uses. uses reads the root go.work's use paths.
func linkedMember(root, module string, uses func() ([]string, error)) error {
	members := []string{module}
	if RegularFile(filepath.Join(root, "tools", "go.mod")) {
		members = append(members, "tools")
	}
	used, err := uses()
	if err != nil {
		return err
	}
	for _, member := range append(members, used...) {
		full := member
		if !filepath.IsAbs(full) {
			full = filepath.Join(root, full)
		}
		link, err := linkOn(root, full)
		if err != nil {
			return err
		}
		if link != "" {
			name, _ := filepath.Rel(root, filepath.Clean(full))
			return memberUnderLink(name, link)
		}
	}
	return nil
}

// workUses reads the use paths of the go.work at root, if it has one.
func workUses(ctx context.Context, root string) ([]string, error) {
	if !RegularFile(filepath.Join(root, "go.work")) {
		return nil, nil
	}
	var work struct{ Use []struct{ DiskPath string } }
	if err := goJSON(ctx, root, []string{"work", "edit", "-json", filepath.Join(root, "go.work")}, &work); err != nil {
		return nil, err
	}
	var uses []string
	for _, use := range work.Use {
		uses = append(uses, use.DiskPath)
	}
	return uses, nil
}

// materialise copies a path the tree does not hold from the checkout it was
// copied from, and says whether it copied one. A tree copied before a fault's
// patch holds no file of a module the patch names.
func (w *GoWorkspace) materialise(path string) (bool, error) {
	if w.fill == nil {
		return false, nil
	}
	name, err := filepath.Rel(w.root, path)
	if err != nil {
		return false, err
	}
	return true, w.fillFrom(name)
}

// fillFrom copies name from the checkout and follows each link the copy made,
// which copies what the link leads to and records it for CopyLinks. A link
// that leads nowhere stays one, as in the checkout.
func (w *GoWorkspace) fillFrom(name string) error {
	links, err := w.fill(name)
	if err != nil {
		return err
	}
	for _, link := range links {
		if _, err := w.resolve(filepath.Join(w.root, link)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return nil
}

// relocate maps a path of the original checkout into this workspace's root,
// and refuses one outside the repository.
func (w *GoWorkspace) relocate(path string) (string, error) {
	if w.original != "" && filepath.IsAbs(path) && Within(w.original, path) {
		local, err := filepath.Rel(w.original, path)
		if err != nil {
			return "", err
		}
		path = filepath.Join(w.root, local)
	}
	if !Within(w.root, filepath.Clean(path)) {
		return "", outside(path)
	}
	return path, nil
}

// resolve follows a path one component at a time, as the kernel and
// filepath.EvalSymlinks do: a link's text stands in place of the link, and
// the components after it are read from where that text leads. Joining the
// text instead would clean away a ".." before the link it follows and read
// another module. As in the kernel, no component may follow one that is not
// a directory (ENOTDIR), and one lookup follows at most 40 links (ELOOP).
// Every link passed through is an input of the model, and so is every
// directory a ".." goes up from, since the kernel reads it, and
// every step stays inside the repository. An absolute target is measured
// against the repository boundary as text, which cleans a ".." in it, so a
// ".." there is refused rather than read where the kernel would follow a
// link.
func (w *GoWorkspace) resolve(path string) (string, error) {
	if w.links == nil {
		w.links, w.left = map[string]string{}, map[string]bool{}
	}
	path, err := w.relocate(path)
	if err != nil {
		return "", err
	}
	local, err := filepath.Rel(w.root, path)
	if err != nil {
		return "", err
	}
	current, rest := w.root, components(local)
	for followed := 0; len(rest) > 0; {
		part := rest[0]
		rest = rest[1:]
		if part == ".." {
			if left, _ := filepath.Rel(w.root, current); left != "." {
				w.Inputs = append(w.Inputs, left)
				w.left[left] = true
			}
			current = filepath.Dir(current)
			if !Within(w.root, current) {
				return "", outside(current)
			}
			continue
		}
		next := filepath.Join(current, part)
		info, err := os.Lstat(next)
		if errors.Is(err, fs.ErrNotExist) {
			if filled, fillErr := w.materialise(next); fillErr != nil {
				return "", fillErr
			} else if filled {
				info, err = os.Lstat(next)
			}
		}
		if err != nil {
			return "", err
		}
		link, _ := filepath.Rel(w.root, next)
		if info.Mode()&os.ModeSymlink == 0 {
			if !info.IsDir() && len(rest) > 0 {
				return "", fmt.Errorf("Go replacement path %s: %s: %w", local, link, syscall.ENOTDIR)
			}
			current = next
			continue
		}
		followed++
		if followed > maxReplacementLinks {
			return "", fmt.Errorf("Go replacement path %s: symlink %s is past the kernel's limit of %d links: %w", local, link, maxReplacementLinks, syscall.ELOOP)
		}
		target, err := os.Readlink(next)
		if err != nil {
			return "", err
		}
		destination, from := target, filepath.Dir(next)
		if filepath.IsAbs(target) {
			if slices.Contains(components(target), "..") {
				return "", fmt.Errorf("Go replacement symlink %s has an absolute target with a \"..\" component (%s); an absolute link target must hold none", link, target)
			}
			if target, err = w.relocate(target); err != nil {
				return "", err
			}
			if destination, err = filepath.Rel(from, target); err != nil {
				return "", err
			}
			if target, err = filepath.Rel(w.root, target); err != nil {
				return "", err
			}
			from = w.root
		}
		w.Inputs = append(w.Inputs, link)
		w.links[link] = destination
		current, rest = from, append(components(target), rest...)
	}
	return current, nil
}

// Resolve returns the repository-relative path the kernel reads name from,
// name being repository-relative too, and records each link it passes through
// and each directory a ".." goes up from, so a copy of the workspace leads
// where the kernel reads.
func (w *GoWorkspace) Resolve(name string) (string, error) {
	resolved, err := w.resolve(filepath.Join(w.root, name))
	if err != nil {
		return "", err
	}
	return filepath.Rel(w.root, resolved)
}

// ModulePins lists each workspace module's go.mod and go.sum, including
// absent pins and the targets of linked pins. Resolve records the links
// themselves in Inputs.
func (w *GoWorkspace) ModulePins() ([]string, error) {
	pins := make([]string, 0, 2*len(w.Directories))
	for _, dir := range w.Directories {
		for _, name := range [...]string{"go.mod", "go.sum"} {
			pin := filepath.Join(dir, name)
			read, err := w.Resolve(pin)
			if err != nil && !errors.Is(err, fs.ErrNotExist) {
				return nil, err
			}
			pins = append(pins, pin)
			if err == nil && read != pin {
				pins = append(pins, read)
			}
		}
	}
	return pins, nil
}

// workspace walks the closure of modules at root. For a tree, original is the
// checkout it was copied from and reached the directories the walk reached
// there, whose copies the tree holds as the copy plan made them.
func workspace(ctx context.Context, root, original string, reached []string, fill func(string) ([]string, error), modules ...string) (GoWorkspace, error) {
	result := GoWorkspace{rewrites: map[string][]goEdit{}, links: map[string]string{}, left: map[string]bool{}, fill: fill, roots: modules}
	root, err := filepath.Abs(root)
	if err != nil {
		return result, err
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		return result, err
	}
	result.root, result.original = root, original
	resolve, relocate := result.resolve, result.relocate
	newest := func(v string) {
		if v != "" && (result.Go == "" || version.Compare("go"+v, "go"+result.Go) > 0) {
			result.Go = v
		}
	}
	var work struct {
		Go      string
		Use     []struct{ DiskPath string }
		Replace []struct{ Old, New modVersion }
	}
	if RegularFile(filepath.Join(root, "go.work")) {
		if err := goJSON(ctx, root, []string{"work", "edit", "-json", filepath.Join(root, "go.work")}, &work); err != nil {
			return result, err
		}
		newest(work.Go)
	}
	type goMod struct {
		Module  struct{ Path string }
		Go      string
		Replace []struct{ Old, New modVersion }
	}
	mods := map[string]goMod{}
	// fillModule copies, once, a module the walk before the patch did not
	// reach. The tree holds at most part of it, copied for another reason,
	// but not the module the patch now names; it may hold no go.mod there.
	filled := map[string]bool{}
	fillModule := func(local string) error {
		if fill == nil || filled[local] || slices.Contains(reached, local) {
			return nil
		}
		filled[local] = true
		return result.fillFrom(local)
	}
	// module reads the module at resolved once, filling it first, and adds it
	// to Directories. It reads the go.mod by its exact path: from the
	// directory alone, go mod edit would read an enclosing module's go.mod
	// where resolved holds none. A replacement target's go.mod is resolved
	// first, so that a target without one is found missing.
	module := func(resolved string, target bool) (string, error) {
		local, err := filepath.Rel(root, resolved)
		if err != nil {
			return "", err
		}
		if _, ok := mods[resolved]; ok {
			return local, nil
		}
		if err := fillModule(local); err != nil {
			return "", err
		}
		if target {
			if _, err := resolve(filepath.Join(resolved, "go.mod")); err != nil {
				return "", err
			}
		}
		var mod goMod
		if err := goJSON(ctx, resolved, []string{"mod", "edit", "-json", filepath.Join(resolved, "go.mod")}, &mod); err != nil {
			return "", err
		}
		mods[resolved] = mod
		result.Directories = append(result.Directories, local)
		return local, nil
	}
	// missing says whether err is a lookup that found a path missing, and
	// records that path.
	missing := func(err error) bool {
		var lookup *fs.PathError
		if !errors.Is(err, fs.ErrNotExist) || !errors.As(err, &lookup) {
			return false
		}
		local, err := filepath.Rel(root, lookup.Path)
		if err != nil || !filepath.IsLocal(local) {
			return false
		}
		result.Missing = append(result.Missing, local)
		return true
	}
	// target reads the module a local replacement names, from the directory
	// of the file that declares it, and returns the declared path, which is
	// an input. Go reads a target only when a build needs it, so one that is
	// not a module here is left out of Directories (see Missing), and Go
	// reports it in a tree exactly when it would in the checkout.
	target := func(from, path string) (string, error) {
		full := path
		if !filepath.IsAbs(full) {
			full = filepath.Join(from, full)
		}
		full, err := relocate(full)
		if err != nil {
			return "", err
		}
		declared, err := filepath.Rel(root, full)
		if err != nil {
			return "", err
		}
		result.Inputs = append(result.Inputs, declared)
		resolved, err := resolve(full)
		if err == nil {
			_, err = module(resolved, true)
		}
		if err != nil && !missing(err) {
			return "", err
		}
		return declared, nil
	}
	// member reads a module of the workspace and follows, once, the local
	// replacements of its go.mod, which Go applies to the build. A module
	// reached first as a target is followed when it is reached as a member.
	// Go reads a replacement by a module version from the member's go.mod,
	// which a tree copies, so the walk has nothing to read for one. A member
	// under a symbolic link is refused (see memberUnderLink); the check comes
	// after the lookup, which fills a fault's tree with what the patch names.
	followed := map[string]bool{}
	member := func(directory string) (string, error) {
		full := directory
		if !filepath.IsAbs(full) {
			full = filepath.Join(root, full)
		}
		lexical, err := relocate(full)
		if err != nil {
			return "", err
		}
		resolved, err := resolve(lexical)
		if err != nil {
			return "", err
		}
		if link, err := linkOn(root, lexical); err != nil {
			return "", err
		} else if link != "" {
			name, _ := filepath.Rel(root, filepath.Clean(lexical))
			return "", memberUnderLink(name, link)
		}
		local, err := module(resolved, false)
		if err != nil || followed[local] {
			return local, err
		}
		followed[local] = true
		// Go needs the go.work's go line at least each member's, and no
		// higher for a replacement target (measured: a target at go 1.26
		// builds under a 1.22 go.work), so a target's line, which may be one
		// Go never reads, raises nothing.
		newest(mods[resolved].Go)
		replaces := mods[resolved].Replace
		rewritten := map[string]bool{}
		declared := make([]string, len(replaces))
		for i, replace := range replaces {
			if replace.New.Version != "" {
				continue
			}
			if declared[i], err = target(resolved, replace.New.Path); err != nil {
				return "", err
			}
			if filepath.IsAbs(replace.New.Path) {
				rewritten[replace.Old.Path] = true
			}
		}
		// go mod edit -replace of a path without a version rewrites every
		// line of that path, so each line of a rewritten path is recorded:
		// Mirror drops them all and writes each back by its exact key.
		for i, replace := range replaces {
			if !rewritten[replace.Old.Path] {
				continue
			}
			edit := goEdit{path: replace.Old.Path, version: replace.Old.Version, to: replace.New.Path}
			switch {
			case replace.New.Version != "":
				edit.to += "@" + replace.New.Version
			case filepath.IsAbs(replace.New.Path):
				edit.directory = declared[i]
			}
			result.rewrites[local] = append(result.rewrites[local], edit)
		}
		return local, nil
	}
	var named []string
	for _, module := range modules {
		local, err := member(module)
		if err != nil {
			return result, err
		}
		named = append(named, local)
	}
	// The root workspace's own modules come after the requested ones, so
	// Directories[0] stays the module the caller named.
	for _, use := range work.Use {
		local, err := member(use.DiskPath)
		if err != nil {
			return result, err
		}
		if !slices.Contains(result.members, local) {
			result.members = append(result.members, local)
		}
	}
	// Go looks a module version up member by member, in the order of the use
	// lines, and the order decides which replacement applies, or whether two
	// conflict. So the members keep the root go.work's order, and a module
	// the caller named that it does not use comes after them.
	added := map[string]string{}
	for _, local := range named {
		if !slices.Contains(result.members, local) {
			result.members = append(result.members, local)
			added[local] = mods[filepath.Join(root, local)].Module.Path
		}
	}
	for _, replace := range work.Replace {
		entry := goReplacement{path: replace.Old.Path, version: replace.Old.Version, module: replace.New}
		if replace.New.Version == "" {
			declared, err := target(root, replace.New.Path)
			if err != nil {
				return result, err
			}
			// Go refuses a workspace module the go.work replaces at every
			// version. A module the caller adds, such as tools, may be one
			// the root go.work replaces so with its own directory without
			// using it; the line is left out, since the member builds that
			// directory anyway. Any other such line stays, and Go refuses.
			if read, err := result.Resolve(declared); err == nil && replace.Old.Version == "" && added[read] == replace.Old.Path {
				continue
			}
			entry = goReplacement{path: replace.Old.Path, version: replace.Old.Version, directory: declared, text: replace.New.Path}
		}
		result.workReplaces = append(result.workReplaces, entry)
	}
	if result.Go == "" {
		result.Go = "1.21"
	}
	slices.Sort(result.Inputs)
	result.Inputs = slices.Compact(result.Inputs)
	slices.Sort(result.Missing)
	result.Missing = slices.Compact(result.Missing)
	return result, nil
}

// CopyLinks preserves immediate link targets and relative link text. Absolute
// targets are re-rooted into the copy without flattening replacement chains.
// It creates each directory a ".." goes up from, which no copied module holds,
// so the copied links lead where the kernel reads. Each link replaces what the
// tree holds at its path, which for a copy that follows no link is at most
// the link itself.
func (w GoWorkspace) CopyLinks(tree string) error {
	for _, name := range slices.Sorted(maps.Keys(w.left)) {
		if err := os.MkdirAll(filepath.Join(tree, name), 0o755); err != nil {
			return err
		}
	}
	for _, name := range slices.Sorted(maps.Keys(w.links)) {
		link := filepath.Join(tree, name)
		target := w.links[name]
		if err := os.MkdirAll(filepath.Dir(link), 0o755); err != nil {
			return err
		}
		if err := os.RemoveAll(link); err != nil {
			return err
		}
		if err := os.Symlink(target, link); err != nil {
			return err
		}
	}
	return nil
}

// Write places a workspace at tree, naming each module directory under base:
// the tree's own copies for a scratch tree, the source modules for a caller
// that reads the repository in place, such as the Go package listing. Its use
// lines are the members, in the root go.work's order, and its replace lines
// the root go.work's own, so Go itself applies them, and the replacements of
// the members' go.mod files, which a scratch tree copies (see Mirror), by its
// own rules: the go.work's over the go.mod files', and which member's applies
// or whether two conflict by the order of the use lines.
//
// In a scratch tree each replace line keeps the checkout's spelling: only
// the root prefix of an absolute path changes. Go compares replacement
// paths as text, so cleaning the suffix could introduce or hide a conflict.
// Go also puts a replacement's path as written into a test main's
// build information, whose compile action ID hashes it, so a test that
// imports a module through an absolute replacement compiles its test main
// again in each tree; a relative one gives every tree the same text. The use
// lines name directories inside the tree relative to it: Go reads a member's
// directory as an absolute path whatever its form.
func (w GoWorkspace) Write(tree, base string) error {
	name := func(directory string) string {
		full := filepath.Join(base, directory)
		if local, err := filepath.Rel(tree, full); err == nil && filepath.IsLocal(local) {
			return localPath(local)
		}
		return filepath.ToSlash(full)
	}
	var text strings.Builder
	fmt.Fprintf(&text, "go %s\n\nuse (\n", w.Go)
	for _, member := range w.members {
		fmt.Fprintf(&text, "\t%s\n", strconv.Quote(name(member)))
	}
	text.WriteString(")\n")
	for _, replace := range w.workReplaces {
		fmt.Fprintf(&text, "\nreplace %s", strconv.Quote(replace.path))
		if replace.version != "" {
			fmt.Fprintf(&text, " %s", replace.version)
		}
		switch {
		case replace.directory == "":
			fmt.Fprintf(&text, " => %s %s\n", strconv.Quote(replace.module.Path), replace.module.Version)
		case filepath.IsAbs(replace.text):
			path, err := w.absoluteReplacement(replace.text, replace.directory, base)
			if err != nil {
				return err
			}
			fmt.Fprintf(&text, " => %s\n", strconv.Quote(filepath.ToSlash(path)))
		case base == tree:
			fmt.Fprintf(&text, " => %s\n", strconv.Quote(replace.text))
		default:
			fmt.Fprintf(&text, " => %s\n", strconv.Quote(filepath.ToSlash(filepath.Join(base, replace.directory))))
		}
	}
	return os.WriteFile(filepath.Join(tree, "go.work"), []byte(text.String()), 0o600)
}

// absoluteReplacement changes only the root prefix. The walk's cleaned
// directory still decides what to copy and checks that the new text names it.
func (w GoWorkspace) absoluteReplacement(path, directory, base string) (string, error) {
	source := w.root
	if w.original != "" && Within(w.original, path) {
		source = w.original
	}
	if source == base {
		return path, nil
	}
	suffix, ok := strings.CutPrefix(path, source)
	if ok && (suffix == "" || os.IsPathSeparator(suffix[0])) {
		rebased := base + suffix
		if filepath.Clean(rebased) == filepath.Join(base, directory) {
			return rebased, nil
		}
	}
	return "", fmt.Errorf("cannot relocate Go replacement %q without changing its spelling relative to %q", path, source)
}

// localPath writes a relative path as Go reads a local directory: "." and
// ".." as they are, any other with "./" or "../" in front, slash-separated.
func localPath(relative string) string {
	relative = filepath.ToSlash(relative)
	if relative == "." || relative == ".." || strings.HasPrefix(relative, "../") {
		return relative
	}
	return "./" + relative
}

// Mirror points a scratch tree's copies of the members' go.mod files at the
// tree. Go reads a relative replacement path from the member's directory,
// which the tree holds where the checkout does, so the copy keeps its text and
// leads where the checkout does. For an absolute path, Mirror changes only
// the root prefix. Go compares raw paths for an exact version across members.
// An unversioned go mod edit -replace rewrites every line for that module,
// including exact versions. Mirror drops them all and writes them back by
// exact key, starting with the unversioned line. It clears GOFLAGS because
// an entry such as -json would print the go.mod instead of writing it.
func (w GoWorkspace) Mirror(ctx context.Context, tree string) error {
	for _, member := range slices.Sorted(maps.Keys(w.rewrites)) {
		edits := slices.Clone(w.rewrites[member])
		slices.SortStableFunc(edits, func(a, b goEdit) int {
			return strings.Compare(a.version, b.version)
		})
		args := []string{"mod", "edit"}
		for _, edit := range edits {
			args = append(args, "-dropreplace="+edit.old())
		}
		for _, edit := range edits {
			to := edit.to
			if edit.directory != "" {
				var err error
				to, err = w.absoluteReplacement(to, edit.directory, tree)
				if err != nil {
					return err
				}
			}
			args = append(args, "-replace="+edit.old()+"="+to)
		}
		directory := filepath.Join(tree, member)
		if _, err := goCommand(ctx, directory, append(args, filepath.Join(directory, "go.mod")), "GOFLAGS="); err != nil {
			return err
		}
	}
	return nil
}

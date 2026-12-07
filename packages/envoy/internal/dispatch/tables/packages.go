package tables

import (
	"errors"
	"fmt"
	"go/build"
	"io"
	"io/fs"
	"os"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// packageRoots are the Dispatch roots that the walk always reads, whatever the notes claim, so a
// package that no note claims is still walked. cmd/dispatch* is a glob.
var packageRoots = []string{
	EnvoyTree + "/internal/dispatch", EnvoyTree + "/cmd/dispatch*", EnvoyTree + "/dispatchwire",
	EnvoyTree + "/dispatchblocks", EnvoyTree + "/dispatchbody", EnvoyTree + "/steprecord", EnvoyTree + "/going",
	EnvoyTree + "/loadtest", EnvoyTree + "/internal/tests3",
}

// lintRoots are the lint's fixed roots, ./cmd/dispatch/... and ./internal/dispatch/..., which
// LintPackages adds to the notes' patterns.
var lintRoots = []string{"./cmd/dispatch/...", "./internal/dispatch/..."}

// Package is a directory of the source tree that holds a .go file outside testdata.
type Package struct {
	// Dir is the repository-relative directory.
	Dir string
	// Files are the names of its .go files, test files among them, sorted.
	Files []string
}

// Packages walks the source tree for the Dispatch packages, sorted by directory: each directory
// that holds a .go file, outside testdata, under the fixed roots (packages/envoy/internal/dispatch,
// each packages/envoy/cmd/dispatch*, packages/envoy/dispatchwire, dispatchblocks, dispatchbody,
// steprecord, going, loadtest and internal/tests3) and under each directory in packages/envoy that
// a module claims. It stops at a directory that holds a go.mod of its own, another Go module, and
// applies no ignore line of packages/envoy/go.mod; it walks a directory whose name starts with . or
// _, and one that a build constraint empties, which go's ... wildcard leaves out, so that the
// inventory and OrderProblems can refuse them. It runs no go list.
func (s *Set) Packages() ([]Package, error) {
	var roots []string
	for _, root := range packageRoots {
		matches, err := fs.Glob(s.repo, root)
		if err != nil {
			return nil, err
		}
		for _, name := range matches {
			if info, err := fs.Stat(s.repo, name); err == nil && info.IsDir() {
				roots = append(roots, name)
			}
		}
	}
	for _, c := range s.claims {
		if _, ok := EnvoyRel(c.path); ok && c.kind == directoryClaim && c.exists {
			nested, err := s.inNestedModule(c.path)
			if err != nil {
				return nil, err
			}
			if !nested {
				roots = append(roots, c.path)
			}
		}
	}
	slices.Sort(roots)
	seen := map[string]bool{}
	var pkgs []Package
	for _, root := range slices.Compact(roots) {
		if err := walkPackages(s.repo, root, seen, &pkgs); err != nil {
			return nil, err
		}
	}
	slices.SortFunc(pkgs, func(a, b Package) int { return strings.Compare(a.Dir, b.Dir) })
	return pkgs, nil
}

func walkPackages(repo fs.FS, dir string, seen map[string]bool, pkgs *[]Package) error {
	if seen[dir] {
		return nil
	}
	seen[dir] = true
	entries, err := fs.ReadDir(repo, dir)
	if err != nil {
		return err
	}
	var files, dirs []string
	for _, entry := range entries {
		switch name := entry.Name(); {
		case entry.IsDir():
			if name != "testdata" {
				dirs = append(dirs, name)
			}
		case name == "go.mod" && dir != EnvoyTree:
			return nil // Another Go module.
		case strings.HasSuffix(name, ".go"):
			files = append(files, name)
		}
	}
	if len(files) > 0 {
		*pkgs = append(*pkgs, Package{Dir: dir, Files: files})
	}
	for _, name := range dirs {
		if err := walkPackages(repo, dir+"/"+name, seen, pkgs); err != nil {
			return err
		}
	}
	return nil
}

// inNestedModule says whether dir, under packages/envoy, is in or under a directory below
// packages/envoy that holds a go.mod of its own.
func (s *Set) inNestedModule(dir string) (bool, error) {
	for ; dir != EnvoyTree && dir != "."; dir = path.Dir(dir) {
		_, err := fs.Stat(s.repo, dir+"/go.mod")
		if err == nil {
			return true, nil
		}
		if !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, fs.ErrInvalid) {
			return false, err
		}
	}
	return false, nil
}

// EnvoyRel gives dir's path under packages/envoy, "" for packages/envoy itself, and false where dir,
// a repository-relative path, is not at or under packages/envoy.
func EnvoyRel(dir string) (string, bool) {
	if dir == EnvoyTree {
		return "", true
	}
	rel, ok := strings.CutPrefix(dir, EnvoyTree+"/")
	return rel, ok
}

// claimedFiles returns each existing file that a module's file claim names or glob claim matches.
func (s *Set) claimedFiles() ([]string, error) {
	var files []string
	for _, c := range s.claims {
		switch c.kind {
		case fileClaim:
			files = append(files, c.path)
		case globClaim:
			matches, err := fs.Glob(s.repo, c.path)
			if err != nil {
				return nil, fmt.Errorf("%s.md: expand claim %q: %w", c.note, c.path, err)
			}
			for _, name := range matches {
				if info, err := fs.Stat(s.repo, name); err == nil && !info.IsDir() {
					files = append(files, name)
				}
			}
		}
	}
	return files, nil
}

// sourceTree reads the tree as go's ... wildcard does: the ignore lines of packages/envoy/go.mod, and
// build.Default's choice of files, read through the repository's file system.
type sourceTree struct {
	ignore []string
	build  build.Context
}

func newSourceTree(repo fs.FS) (*sourceTree, error) {
	ignore, err := readIgnoreLines(repo)
	if err != nil {
		return nil, err
	}
	tree := &sourceTree{ignore: ignore, build: build.Default}
	tree.build.JoinPath = path.Join
	tree.build.OpenFile = func(name string) (io.ReadCloser, error) { return repo.Open(name) }
	return tree, nil
}

// loads says whether go's ... wildcard loads the package: a directory under packages/envoy, with no
// element that starts with . or _ or is testdata, no element vendor but its last, that no ignore
// line matches and that holds a non-test .go file that build.Default.MatchFile accepts (Go 1.27.3's
// cmd/go/internal/modload walkFromIndex and cmd/internal/pkgpattern). A package in a nested module
// is never one of the walk's.
func (t *sourceTree) loads(pkg Package) bool {
	rel, ok := EnvoyRel(pkg.Dir)
	if !ok {
		return false
	}
	if rel != "" {
		elems := strings.Split(rel, "/")
		for i, elem := range elems {
			if strings.HasPrefix(elem, ".") || strings.HasPrefix(elem, "_") || elem == "testdata" || elem == "vendor" && i < len(elems)-1 {
				return false
			}
		}
		if _, ignored := ignoredBy(t.ignore, rel); ignored {
			return false
		}
	}
	for _, name := range pkg.Files {
		if !IsNonTestGo(name) {
			continue
		}
		// go keeps a directory whose file it cannot read, and fails to build it: so does the lint.
		if matched, err := t.build.MatchFile(pkg.Dir, name); matched || err != nil {
			return true
		}
	}
	return false
}

// loadable returns the packages that go's ... wildcard loads, sorted by directory: of the walk, and
// the directories of the existing Go files that the claims name.
func (s *Set) loadable(tree *sourceTree) ([]Package, error) {
	pkgs, err := s.Packages()
	if err != nil {
		return nil, err
	}
	walked := map[string]bool{}
	for _, pkg := range pkgs {
		walked[pkg.Dir] = true
	}
	files, err := s.claimedFiles()
	if err != nil {
		return nil, err
	}
	for _, file := range files {
		dir := path.Dir(file)
		if _, ok := EnvoyRel(dir); !ok || walked[dir] || !strings.HasSuffix(file, ".go") {
			continue
		}
		walked[dir] = true
		nested, err := s.inNestedModule(dir)
		if err != nil {
			return nil, err
		}
		if nested {
			continue
		}
		entries, err := fs.ReadDir(s.repo, dir)
		if err != nil {
			return nil, err
		}
		pkg := Package{Dir: dir}
		for _, entry := range entries {
			if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".go") {
				pkg.Files = append(pkg.Files, entry.Name())
			}
		}
		pkgs = append(pkgs, pkg)
	}
	pkgs = slices.DeleteFunc(pkgs, func(pkg Package) bool { return !tree.loads(pkg) })
	slices.SortFunc(pkgs, func(a, b Package) int { return strings.Compare(a.Dir, b.Dir) })
	return pkgs, nil
}

// lintTargets returns the directories of the packages that the lint must load, sorted: each
// package that go's ... wildcard loads and that holds a non-test file that a module claims, by a
// directory claim or a file claim, or that lies under one of the lint's fixed roots,
// ./cmd/dispatch/... and ./internal/dispatch/....
func (s *Set) lintTargets(tree *sourceTree) ([]string, error) {
	pkgs, err := s.loadable(tree)
	if err != nil {
		return nil, err
	}
	roots := matchers(lintRoots)
	var targets []string
	for _, pkg := range pkgs {
		if rel, _ := EnvoyRel(pkg.Dir); covered(roots, rel) || s.holdsClaimedFile(pkg) {
			targets = append(targets, pkg.Dir)
		}
	}
	return targets, nil
}

func (s *Set) holdsClaimedFile(pkg Package) bool {
	if s.PackageModule(pkg.Dir) != "" {
		return true
	}
	return slices.ContainsFunc(pkg.Files, func(name string) bool {
		if !IsNonTestGo(name) {
			return false
		}
		module, err := s.ModuleOf(path.Join(pkg.Dir, name))
		return module != "" || err != nil // Two notes' globs on one file claim it too.
	})
}

// claimCandidates gives, in the claims' order, the pattern of each directory claim in
// packages/envoy and of the directory of each existing non-test .go file that a file claim names or
// a glob claim matches. A claim of another kind of file gives none.
func (s *Set) claimCandidates() []string {
	var candidates []string
	add := func(dir string) {
		if rel, ok := EnvoyRel(dir); ok {
			candidates = append(candidates, treePattern(rel))
		}
	}
	for _, c := range s.claims {
		switch c.kind {
		case directoryClaim:
			add(c.path)
		case fileClaim:
			if IsNonTestGo(c.path) {
				add(path.Dir(c.path))
			}
		case globClaim:
			matches, _ := fs.Glob(s.repo, c.path) // A glob claim holds no [ or \, so it is well formed.
			for _, name := range matches {
				if info, err := fs.Stat(s.repo, name); err == nil && !info.IsDir() && IsNonTestGo(name) {
					add(path.Dir(name))
				}
			}
		}
	}
	return candidates
}

func treePattern(rel string) string {
	if rel == "" {
		return "./..."
	}
	return "./" + rel + "/..."
}

func (s *Set) claimPatterns(tree *sourceTree) ([]string, error) {
	pkgs, err := s.loadable(tree)
	if err != nil {
		return nil, err
	}
	var patterns []string
	for _, pattern := range s.claimCandidates() {
		if slices.Contains(patterns, pattern) {
			continue
		}
		match := matchers([]string{pattern})
		if slices.ContainsFunc(pkgs, func(pkg Package) bool { rel, _ := EnvoyRel(pkg.Dir); return covered(match, rel) }) {
			patterns = append(patterns, pattern)
		}
	}
	slices.Sort(patterns)
	return patterns, nil
}

func readLintTree(root string) (*Set, *sourceTree, error) {
	repo := os.DirFS(root)
	set, err := ReadModules(repo)
	if err != nil {
		return nil, nil, err
	}
	tree, err := newSourceTree(repo)
	if err != nil {
		return nil, nil, err
	}
	return set, tree, nil
}

// ClaimPatterns reads the module notes and the tree in the repository at root and returns the
// sorted patterns of the notes' claims: ./<dir>/... for each directory claim in packages/envoy and
// for the directory of each existing non-test .go file that a file claim names or a glob claim
// matches, each kept only where it covers a package that go's ... wildcard loads. It drops no
// pattern as covered by another, so each claim keeps its own pattern, and it runs no go list.
func ClaimPatterns(root string) ([]string, error) {
	set, tree, err := readLintTree(root)
	if err != nil {
		return nil, err
	}
	return set.claimPatterns(tree)
}

// LintPackages returns the sorted Go package patterns of the Dispatch lint, from packages/envoy:
// ClaimPatterns and the lint's fixed roots, ./cmd/dispatch/... and ./internal/dispatch/....
func LintPackages(root string) ([]string, error) {
	patterns, err := ClaimPatterns(root)
	if err != nil {
		return nil, err
	}
	patterns = append(patterns, lintRoots...)
	slices.Sort(patterns)
	return slices.Compact(patterns), nil
}

// SameCoverage reads the module notes and the tree in the repository at root and compares two
// lists of patterns, from packages/envoy, by the packages that the lint must load that each covers:
// each package that go's ... wildcard loads and that holds a non-test file that a module claims, or
// that lies under ./internal/dispatch/... or ./cmd/dispatch/.... It names each such package that one
// list covers and the other does not, so two lists that differ only in order, in a pattern another
// covers, or in a pattern that covers no such package give none. It runs no go list.
func SameCoverage(root string, a, b []string) ([]string, error) {
	set, tree, err := readLintTree(root)
	if err != nil {
		return nil, err
	}
	targets, err := set.lintTargets(tree)
	if err != nil {
		return nil, err
	}
	return sameCoverage(targets, a, b), nil
}

func sameCoverage(targets, a, b []string) []string {
	inA, inB := matchers(a), matchers(b)
	var differences []string
	for _, dir := range targets {
		rel, _ := EnvoyRel(dir)
		switch coveredA, coveredB := covered(inA, rel), covered(inB, rel); {
		case coveredA && !coveredB:
			differences = append(differences, dir+": the first list covers it and the second does not")
		case coveredB && !coveredA:
			differences = append(differences, dir+": the second list covers it and the first does not")
		}
	}
	return differences
}

// matchers compiles each pattern of a list, read from packages/envoy, as go's ... wildcard matches
// a package that it loads: ./x/... matches x and each directory below it, ./... every directory,
// and ./x x alone. A pattern that does not start with ./ matches no directory.
func matchers(patterns []string) []*regexp.Regexp {
	var compiled []*regexp.Regexp
	for _, pattern := range patterns {
		rest, ok := strings.CutPrefix(pattern, "./")
		if !ok {
			continue
		}
		re := regexp.QuoteMeta(rest)
		if trimmed, ok := strings.CutSuffix(re, `/\.\.\.`); ok {
			re = trimmed + `(/\.\.\.)?`
		}
		compiled = append(compiled, regexp.MustCompile("^"+strings.ReplaceAll(re, `\.\.\.`, ".*")+"$"))
	}
	return compiled
}

func covered(patterns []*regexp.Regexp, rel string) bool {
	return slices.ContainsFunc(patterns, func(pattern *regexp.Regexp) bool { return pattern.MatchString(rel) })
}

// readIgnoreLines returns the paths of the ignore lines of packages/envoy/go.mod, or none where the
// file is absent.
func readIgnoreLines(repo fs.FS) ([]string, error) {
	data, err := fs.ReadFile(repo, EnvoyTree+"/go.mod")
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var lines []string
	add := func(value string) error {
		if strings.HasPrefix(value, `"`) {
			unquoted, err := strconv.Unquote(value)
			if err != nil {
				return fmt.Errorf("%s/go.mod: ignore line %s: %w", EnvoyTree, value, err)
			}
			value = unquoted
		}
		lines = append(lines, value)
		return nil
	}
	block := false
	for line := range strings.Lines(string(data)) {
		code, _, _ := strings.Cut(line, "//")
		code = strings.TrimSpace(code)
		if block {
			if code == ")" {
				block = false
			} else if code != "" {
				if err := add(code); err != nil {
					return nil, err
				}
			}
			continue
		}
		rest, ok := strings.CutPrefix(code, "ignore")
		if !ok || rest != "" && !strings.ContainsRune(" \t(", rune(rest[0])) {
			continue
		}
		if rest = strings.TrimSpace(rest); rest == "(" {
			block = true
		} else if rest != "" {
			if err := add(rest); err != nil {
				return nil, err
			}
		}
	}
	return lines, nil
}

// ignoredBy returns the ignore line that matches rel, a directory under packages/envoy, as Go
// 1.27.3's cmd/go/internal/search.IgnorePatterns does: ./x matches x and each directory below it,
// and x each directory named x, with all below it, anywhere in the module.
func ignoredBy(ignore []string, rel string) (string, bool) {
	if rel == "" {
		return "", false
	}
	dir := "/" + rel + "/"
	for _, line := range ignore {
		pattern, relative := strings.CutPrefix(line, "./")
		if !strings.HasPrefix(pattern, "/") {
			pattern = "/" + pattern
		}
		if !strings.HasSuffix(pattern, "/") {
			pattern += "/"
		}
		if relative && strings.HasPrefix(dir, pattern) || !relative && strings.Contains(dir, pattern) {
			return line, true
		}
	}
	return "", false
}

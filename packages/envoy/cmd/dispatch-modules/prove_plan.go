package main

import (
	"fmt"
	"go/build"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"unicode"

	"github.com/sjawhar/envoy/internal/dispatch/tables"
)

// The proof's scratch layout.
const (
	// scratchRoot holds each module's scratch claim, scratchRoot/<module>p: no real claim holds it,
	// and no claim's last element ends in test, so tables.IsTestSupport is false for it.
	scratchRoot = tables.EnvoyTree + "/internal/dispatch/zzprove"
	// scratchNotePrefix names the scratch note under each module note that holds its scratch claim.
	scratchNotePrefix = "zzprove-"
	// targetFile is the one file of a fixture package that imports nothing.
	targetFile = "zzprove.go"
	// fileOnlyModule is run 2's scratch module note, dispatch-zzfileonly, whose one claim is its
	// events file: a module whose only source is a claimed file.
	fileOnlyModule = "zzfileonly"
)

// scratchDir is module m's scratch claim.
func scratchDir(m string) string { return scratchRoot + "/" + m + "p" }

// proofPlanner plans the proof's rows over the checkout: its notes, its walk and its package
// clauses.
type proofPlanner struct {
	repo      repository
	fsys      fs.FS
	set       *tables.Set
	modules   []string
	claims    []tables.ModuleClaim
	dirClaims map[string]string
	closures  map[string][]string
	// pkgs are the walk's packages, by directory.
	pkgs map[string]tables.Package
	// targets are the real targets, each a package that Go can import (a non-test .go file and a
	// package clause other than main), with its package name.
	targets map[string]string
	// targetDirs are the directories of targets, sorted.
	targetDirs []string
	// notTargets give the reason that a walked package is no target.
	notTargets map[string]string
	// includes caches whether a target holds a non-test file that a build context includes.
	includes map[string]bool
	runs     [2]*proofRun
	leftOut  []leftOut
	problems []string
}

func newProofPlanner(repo repository) (*proofPlanner, error) {
	fsys := os.DirFS(repo.root)
	set, err := tables.ReadModules(fsys)
	if err != nil {
		return nil, fmt.Errorf("read the module notes: %w", err)
	}
	pkgs, err := set.TreePackages()
	if err != nil {
		return nil, fmt.Errorf("walk %s: %w", tables.EnvoyTree, err)
	}
	pl := &proofPlanner{repo: repo, fsys: fsys, set: set, claims: set.ModuleClaims(), closures: map[string][]string{},
		pkgs: map[string]tables.Package{}, targets: map[string]string{}, notTargets: map[string]string{}, includes: map[string]bool{}}
	pl.dirClaims = directoryClaims(pl.claims)
	for _, m := range set.Modules {
		pl.modules = append(pl.modules, m.ID)
	}
	for _, pkg := range pkgs {
		pl.pkgs[pkg.Dir] = pkg
		name, ok := pl.packageName(pkg)
		switch {
		case !ok:
			pl.notTargets[pkg.Dir] = "holds test files only, and Go imports no such directory"
		case name == "main":
			pl.notTargets[pkg.Dir] = "is a main package, and Go imports no command"
		default:
			pl.targets[pkg.Dir] = name
		}
	}
	pl.targetDirs = slices.Sorted(maps.Keys(pl.targets))
	for _, dir := range slices.Sorted(maps.Keys(pl.notTargets)) {
		if pl.holder(dir) != "" {
			pl.leftOut = append(pl.leftOut, leftOut{dir, pl.notTargets[dir]})
		}
	}
	for i := range pl.runs {
		pl.runs[i] = &proofRun{Number: i + 1, Writes: map[string]*proofWrite{}, Notes: map[string]string{}}
	}
	return pl, nil
}

// plan plans every row of both runs, the scratch notes and the fixture targets: run 1's pairs,
// nests, packages below a claim and paths that start another, then the named rows of both runs,
// run 2's file claims and its baseline row; then a fixture package with no import for each scratch
// target, and a zz_prove.go for each real target that a row's build context leaves with no file.
func (pl *proofPlanner) plan() {
	for _, run := range pl.runs {
		for _, m := range pl.modules {
			pl.scratchNote(run.Number, m)
		}
	}
	pl.pairs()
	pl.nests()
	pl.below()
	pl.starts()
	pl.planNamed()
	pl.fileClaims()
	pl.baseline()
	for _, run := range pl.runs {
		for _, m := range pl.modules {
			pl.target(run.Number, scratchDir(m))
		}
	}
	pl.fixtureTargets()
}

// pairs plans run 1's row for each ordered pair of modules: A's fixture imports B's scratch target.
func (pl *proofPlanner) pairs() {
	for _, a := range pl.modules {
		for _, b := range pl.modules {
			if a != b {
				pl.row(1, kindPair, "pair "+a+" to "+b, pl.fixture(a, "zzpairs"), []string{pl.importPath(scratchDir(b))}, nil)
			}
		}
	}
}

// scratchNote adds module m's scratch claim to a run's notes, as a note under m's note, with any
// more claims that the run gives m.
func (pl *proofPlanner) scratchNote(run int, m string, more ...string) {
	name := scratchNotePrefix + m + ".md"
	claims := append([]string{scratchDir(m)}, more...)
	if text, ok := pl.runs[run-1].Notes[name]; ok {
		claims = append(noteClaims(text), more...)
	}
	pl.runs[run-1].Notes[name] = proofNote("dispatch-"+m, nil, claims)
}

// proofNote is a note's text with its parent, depends_on and claims, each claim quoted.
func proofNote(parent string, dependsOn, claims []string) string {
	text := "---\ntitle: A scratch note of dispatch-modules prove\nparent: " + parent + "\n"
	if len(dependsOn) > 0 {
		text += "depends_on: [" + strings.Join(dependsOn, ", ") + "]\n"
	}
	text += "paths:\n"
	for _, c := range claims {
		text += "  - '" + strings.ReplaceAll(c, "'", "''") + "'\n"
	}
	return text + "---\nThe proof's scratch claims.\n"
}

// noteClaims reads back the claims that proofNote wrote.
func noteClaims(text string) []string {
	var claims []string
	for line := range strings.Lines(text) {
		if c, ok := strings.CutPrefix(strings.TrimSpace(line), "- '"); ok {
			claims = append(claims, strings.ReplaceAll(strings.TrimSuffix(c, "'"), "''", "'"))
		}
	}
	return claims
}

// row plans one row, merged into the run's write of its file.
func (pl *proofPlanner) row(run int, kind, name, file string, imports []string, want map[string][]string) *proofRow {
	r := &proofRow{Run: run, Kind: kind, Name: name, File: file, Imports: imports, Want: want}
	r.GOOS, r.GOARCH = tables.FileContext(path.Base(file))
	pl.write(run, file).add(r)
	pl.runs[run-1].Rows = append(pl.runs[run-1].Rows, r)
	return r
}

// write gives the run's write of file, made with the file's package clause where it is new.
func (pl *proofPlanner) write(run int, file string) *proofWrite {
	writes := pl.runs[run-1].Writes
	if w, ok := writes[file]; ok {
		return w
	}
	w := &proofWrite{File: file, Package: pl.packageFor(run, file)}
	writes[file] = w
	return w
}

// target makes a fixture package with no import at dir in a run, where dir is no real target and
// no write of the run is in it.
func (pl *proofPlanner) target(run int, dir string) {
	if _, ok := pl.targets[dir]; ok || pl.writesIn(run, dir) {
		return
	}
	pl.write(run, dir+"/"+targetFile)
}

func (pl *proofPlanner) writesIn(run int, dir string) bool {
	for file := range pl.runs[run-1].Writes {
		if path.Dir(file) == dir {
			return true
		}
	}
	return false
}

// packageFor gives the package clause of a file that a run writes: the file's own where it exists,
// else that of the run's other writes in its directory, else the directory's package, else its last
// element as an identifier.
func (pl *proofPlanner) packageFor(run int, file string) string {
	if name, err := pl.clause(file); err == nil {
		return name
	}
	dir := path.Dir(file)
	for _, w := range pl.runs[run-1].Writes {
		if path.Dir(w.File) == dir {
			return w.Package
		}
	}
	if name, ok := pl.targets[dir]; ok {
		return name
	}
	if pkg, ok := pl.pkgs[dir]; ok {
		if name, ok := pl.packageName(pkg); ok {
			return name
		}
	}
	return identifier(path.Base(dir))
}

// fixture is the one file of module m's fixture package group, under m's scratch claim.
func (pl *proofPlanner) fixture(m, group string) string {
	return scratchDir(m) + "/" + group + "/" + group + ".go"
}

func (pl *proofPlanner) importPath(dir string) string {
	return envoyImportPath(pl.repo.modulePath, dir)
}

func (pl *proofPlanner) holder(dir string) string { return packageHolder(pl.set, pl.dirClaims, dir) }

func (pl *proofPlanner) closure(m string) []string {
	closure, ok := pl.closures[m]
	if !ok {
		closure = pl.set.Closure(m)
		pl.closures[m] = closure
	}
	return closure
}

// reaches says whether module m may import the packages of module n: n is m or in m's closure.
func (pl *proofPlanner) reaches(m, n string) bool { return m == n || slices.Contains(pl.closure(m), n) }

func (pl *proofPlanner) problem(format string, args ...any) {
	pl.problems = append(pl.problems, fmt.Sprintf(format, args...))
}

// packageName gives the package clause of a walked package's non-test files, preferring a file
// that build.Default includes, and false where it holds test files only.
func (pl *proofPlanner) packageName(pkg tables.Package) (string, bool) {
	first := ""
	for _, name := range pkg.Files {
		if !tables.IsNonTestGo(name) {
			continue
		}
		clause, err := pl.clause(pkg.Dir + "/" + name)
		if err != nil {
			continue
		}
		if first == "" {
			first = clause
		}
		if ok, err := build.Default.MatchFile(filepath.Join(pl.repo.root, filepath.FromSlash(pkg.Dir)), name); err == nil && ok {
			return clause, true
		}
	}
	return first, first != ""
}

// clause reads the package clause of a Go file of the checkout.
func (pl *proofPlanner) clause(file string) (string, error) {
	return packageClause(pl.fsys, file)
}

// packageClause reads the package clause of a Go file.
func packageClause(fsys fs.FS, file string) (string, error) {
	data, err := fs.ReadFile(fsys, file)
	if err != nil {
		return "", err
	}
	parsed, err := parser.ParseFile(token.NewFileSet(), file, data, parser.PackageClauseOnly)
	if err != nil {
		return "", err
	}
	return parsed.Name.Name, nil
}

// identifier makes a package name of a directory's last element.
func identifier(name string) string {
	var b strings.Builder
	for _, r := range name {
		if r == '_' || unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
		}
	}
	id := b.String()
	if id == "" || unicode.IsDigit(rune(id[0])) {
		id = "p" + id
	}
	if token.IsKeyword(id) {
		id += "_"
	}
	return id
}

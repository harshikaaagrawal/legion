package main

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/sjawhar/envoy/internal/dispatch/tables"
	"github.com/sjawhar/envoy/programfile"
)

// makeProof plans the proof over the checkout, plants each run in a scratch tree under scratch,
// which it must not share with the checkout, and gives each row its expected set from Refusals over
// its tree. It returns an error where a tree cannot be made; each problem of the proof itself is in
// the proof's problems.
func makeProof(repo repository, scratch string) (*proof, error) {
	pl, err := newProofPlanner(repo)
	if err != nil {
		return nil, err
	}
	pl.plan()
	p := &proof{repo: repo, moduleIDs: pl.modules, runs: pl.runs, leftOut: pl.leftOut, problems: pl.problems}
	for _, run := range p.runs {
		run.Root = filepath.Join(scratch, fmt.Sprintf("run%d", run.Number))
		if err := p.plant(run); err != nil {
			return nil, fmt.Errorf("run %d: %w", run.Number, err)
		}
	}
	for _, run := range p.runs {
		problems, err := p.check(run)
		if err != nil {
			return nil, fmt.Errorf("run %d: %w", run.Number, err)
		}
		p.problems = append(p.problems, problems...)
	}
	p.problems = append(p.problems, p.coverage()...)
	return p, nil
}

// plant makes the run's scratch tree: a copy of the notes and of every tracked file of
// packages/envoy, the run's scratch notes, its writes and its baseline line; then the file that each
// use case's and each contract's rule gets, for each such name of Rules over the tree; then write's
// own outputs over the tree.
func (p *proof) plant(run *proofRun) error {
	if err := copyTree(p.repo, run.Root); err != nil {
		return err
	}
	for _, name := range slices.Sorted(maps.Keys(run.Notes)) {
		if err := putFile(run.Root, tables.ArchitectureDir+"/"+name, run.Notes[name]); err != nil {
			return err
		}
	}
	for _, file := range slices.Sorted(maps.Keys(run.Writes)) {
		if err := putFile(run.Root, file, run.Writes[file].content()); err != nil {
			return err
		}
	}
	if run.BaselineLine != "" {
		file := filepath.Join(run.Root, tables.EnvoyTree, filepath.FromSlash(baselineFile))
		data, err := os.ReadFile(file)
		if err != nil {
			return err
		}
		if len(data) > 0 && !bytes.HasSuffix(data, []byte("\n")) {
			data = append(data, '\n')
		}
		if err := os.WriteFile(file, append(data, run.BaselineLine+"\n"...), 0o644); err != nil {
			return err
		}
	}
	if err := p.plantRuleFiles(run); err != nil {
		return err
	}
	treeRepo, err := findRepository(filepath.Join(run.Root, tables.EnvoyTree))
	if err != nil {
		return err
	}
	outputs, err := writeOutputs(treeRepo)
	if err != nil {
		return fmt.Errorf("write over the scratch tree: %w", err)
	}
	for _, out := range outputs {
		if err := os.WriteFile(filepath.Join(treeRepo.envoy, filepath.FromSlash(out.name)), out.data, 0o644); err != nil {
			return err
		}
	}
	return nil
}

// plantRuleFiles writes, for each dispatch-usecase-<op> name of Rules over the run's tree, a file
// zz_pgx.go in that use case's package that imports pgx, and for each dispatch-contract-<module>
// name a file zz_http.go in that contract package that imports net/http: the findings are per file,
// so the other rows' files keep their expected sets.
func (p *proof) plantRuleFiles(run *proofRun) error {
	pol, err := p.treePolicy(run)
	if err != nil {
		return err
	}
	for _, dir := range slices.Sorted(maps.Keys(pol.importable)) {
		for _, file := range []struct {
			name, kind, rule, imp string
		}{
			{"zz_pgx.go", kindUsecasePgx, usecasePrefix + pol.usecase(dir), "github.com/jackc/pgx/v5"},
			{"zz_http.go", kindContractHTTP, contractPrefix + pol.contractModule(dir), "net/http"},
		} {
			if file.rule == usecasePrefix || file.rule == contractPrefix {
				continue
			}
			name, err := dirPackage(pol.fsys, dir)
			if err != nil {
				return err
			}
			r := &proofRow{Run: run.Number, Kind: file.kind, Name: file.name + " of " + file.rule, File: dir + "/" + file.name, Imports: []string{file.imp}}
			w := &proofWrite{File: r.File, Package: name}
			w.add(r)
			run.Rows = append(run.Rows, r)
			run.Writes[r.File] = w
			if err := putFile(run.Root, r.File, w.content()); err != nil {
				return err
			}
		}
	}
	return nil
}

// treePolicy reads the notes of the run's tree and gives the policy over the tree.
func (p *proof) treePolicy(run *proofRun) (*policy, error) {
	fsys := os.DirFS(run.Root)
	set, err := tables.ReadModules(fsys)
	if err != nil {
		return nil, fmt.Errorf("read the scratch tree's notes: %w", err)
	}
	return newPolicy(set, fsys, p.repo.modulePath)
}

// check reads the run's tree: it gives each row its Refused and Dropped sets from Refusals and the
// tree's baseline, and names each problem: a rule that Rules names and write did not make, or the
// reverse; a planted file that lacks a row's import; a row whose import is no importable package of
// the tree; a dropped finding that no exclusion of the tree's lint file drops; and a named row whose
// literal disagrees with Refusals.
func (p *proof) check(run *proofRun) ([]string, error) {
	pol, err := p.treePolicy(run)
	if err != nil {
		return nil, err
	}
	var problems []string
	fail := func(format string, args ...any) {
		problems = append(problems, fmt.Sprintf("run %d: ", run.Number)+fmt.Sprintf(format, args...))
	}

	run.Rules = pol.Rules()
	data, err := os.ReadFile(filepath.Join(run.Root, tables.EnvoyTree, lintFile))
	if err != nil {
		return nil, err
	}
	sections, err := readSections(lintFile, data)
	if err != nil {
		return nil, err
	}
	run.WriteRules = nil
	for _, r := range sections.rules {
		run.WriteRules = append(run.WriteRules, r.Name)
	}
	slices.Sort(run.WriteRules)
	for _, name := range run.Rules {
		if !slices.Contains(run.WriteRules, name) {
			fail("Rules names the rule %s, and write made no such rule in the tree's %s", name, lintFile)
		}
	}
	for _, name := range run.WriteRules {
		if !slices.Contains(run.Rules, name) {
			fail("write made the rule %s in the tree's %s, and Rules does not name it", name, lintFile)
		}
	}

	lines, err := readBaseline(filepath.Join(run.Root, tables.EnvoyTree), pol.set)
	if err != nil {
		return nil, err
	}
	held := map[refusedPair]bool{}
	for _, line := range lines {
		held[refusedPair{line.Importer, baselineImportPath(pol.fsys, p.repo.modulePath, line.Imported), line.Rule}] = true
	}
	exclusions := compileExclusions(sections.exclusions, func(e exclusion, err error) {
		fail("the tree's exclusion of %s for %s does not compile: %v", e.Path, e.Text, err)
	})

	planted := map[string][]string{}
	packages := map[string]string{}
	for _, r := range run.Rows {
		got, ok := planted[r.File]
		if !ok {
			if got, err = fileImports(pol.fsys, r.File); err != nil {
				fail("the row %q: %v", r.Name, err)
			}
			planted[r.File] = got
		}
		r.Refused, r.Dropped = map[string][]string{}, map[string][]string{}
		importer, _ := tables.EnvoyRel(path.Dir(r.File))
		rel, _ := tables.EnvoyRel(r.File)
		for _, imp := range r.Imports {
			if !slices.Contains(got, imp) {
				fail("the row %q: %s does not import %s", r.Name, r.File, imp)
			}
			if dir, own := pol.packageDir(imp); own {
				name, known := packages[dir]
				if !known {
					name, _ = dirPackage(pol.fsys, dir)
					packages[dir] = name
				}
				if !pol.importable[dir] || name == "main" {
					fail("the row %q imports %s, which is no package that Go can import in the tree", r.Name, imp)
				}
			}
			refused, err := pol.Refusals(r.File, imp)
			if err != nil {
				fail("the row %q: %v", r.Name, err)
			}
			r.Refused[imp] = refused
			for _, rule := range refused {
				if !held[refusedPair{importer, imp, rule}] {
					continue
				}
				r.Dropped[imp] = append(r.Dropped[imp], rule)
				message := depguardMessage(imp, rule)
				if !excluded(exclusions, rel, message) {
					fail("the row %q: a line of the tree's baseline holds %s's import of %s under %s, and no exclusion of the tree's %s drops the finding %q in %s",
						r.Name, importer, imp, rule, lintFile, message, rel)
				}
			}
			if r.Want == nil {
				continue
			}
			want := slices.Sorted(slices.Values(r.Want[imp]))
			if got := r.Expected(imp); !slices.Equal(got, want) {
				fail("the row %q: Refusals over the tree gives %s for its import of %s, and the row's literal is %s", r.Name, verdict(got), imp, verdict(want))
			}
		}
	}
	return problems, nil
}

// coverage names each rule that Rules names over a run's tree and that no row refuses an import by,
// in a run whose Rules names it.
func (p *proof) coverage() []string {
	var problems []string
	seen := map[string]bool{}
	for _, run := range p.runs {
		for _, name := range run.Rules {
			if seen[name] {
				continue
			}
			seen[name] = true
			if !slices.ContainsFunc(p.rows(), func(r *proofRow) bool {
				return slices.Contains(p.runs[r.Run-1].Rules, name) && slices.ContainsFunc(r.Imports, func(imp string) bool { return slices.Contains(r.Expected(imp), name) })
			}) {
				problems = append(problems, fmt.Sprintf("no row's expected set holds a refusal by the rule %s, which Rules names", name))
			}
		}
	}
	return problems
}

// verdict writes a set of refusals in a problem: a pass, or a refusal by its rules.
func verdict(rules []string) string {
	if len(rules) == 0 {
		return "a pass"
	}
	return "a refusal by " + strings.Join(rules, ", ")
}

// dirPackage gives the package clause of a directory's first non-test Go file, or "" where it
// holds none.
func dirPackage(fsys fs.FS, dir string) (string, error) {
	entries, err := fs.ReadDir(fsys, dir)
	if err != nil {
		return "", err
	}
	for _, entry := range entries {
		if !entry.IsDir() && tables.IsNonTestGo(entry.Name()) {
			return packageClause(fsys, dir+"/"+entry.Name())
		}
	}
	return "", nil
}

// putFile writes a file of a tree, repository-relative, making its directory.
func putFile(root, name, text string) error {
	file := filepath.Join(root, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		return err
	}
	return os.WriteFile(file, []byte(text), 0o644)
}

// copyTree copies the checkout's notes and every tracked file of its packages/envoy to root, which
// it makes: the scratch tree has the repository's layout, and it shares no file with the checkout.
func copyTree(repo repository, root string) error {
	var files [][2]string // source, destination
	notes := filepath.Join(repo.root, filepath.FromSlash(tables.ArchitectureDir))
	if err := filepath.WalkDir(notes, func(file string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		rel, err := filepath.Rel(repo.root, file)
		files = append(files, [2]string{file, filepath.Join(root, rel)})
		return err
	}); err != nil {
		return err
	}
	tracked, err := trackedFiles(repo.envoy)
	if err != nil {
		return err
	}
	for _, name := range tracked {
		files = append(files, [2]string{filepath.Join(repo.envoy, filepath.FromSlash(name)), filepath.Join(root, tables.EnvoyTree, filepath.FromSlash(name))})
	}
	dirs := map[string]bool{}
	for _, f := range files {
		if dir := filepath.Dir(f[1]); !dirs[dir] {
			dirs[dir] = true
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return err
			}
		}
	}
	work := make(chan [2]string)
	errs := make(chan error, 1)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for f := range work {
				if err := copyFile(f[0], f[1]); err != nil {
					select {
					case errs <- err:
					default:
					}
				}
			}
		})
	}
	for _, f := range files {
		work <- f
	}
	close(work)
	wg.Wait()
	select {
	case err := <-errs:
		return err
	default:
		return nil
	}
}

// copyFile copies a regular file with its mode, by programfile.Write since a copied file may be a
// program that a process runs, or a symbolic link as a link; a file that git tracks and the working
// copy lacks, or a directory (a submodule), is passed over.
func copyFile(source, destination string) error {
	info, err := os.Lstat(source)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		return err
	case info.Mode()&fs.ModeSymlink != 0:
		target, err := os.Readlink(source)
		if err != nil {
			return err
		}
		return os.Symlink(target, destination)
	case !info.Mode().IsRegular():
		return nil
	}
	in, err := os.Open(source)
	if err != nil {
		return err
	}
	defer in.Close()
	return programfile.Write(destination, os.O_EXCL, info.Mode().Perm(), in)
}

// trackedFiles lists the files of dir and below that git tracks, and those it would track (not
// ignored), relative to dir, so that a file of the working copy that the index does not hold yet is
// copied too.
func trackedFiles(dir string) ([]string, error) {
	cmd := exec.Command("git", "ls-files", "-z", "--cached", "--others", "--exclude-standard")
	cmd.Dir = dir
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("list the tracked files of %s with git ls-files: %w: %s", dir, err, strings.TrimSpace(stderr.String()))
	}
	var files []string
	for name := range strings.SplitSeq(string(out), "\x00") {
		if name != "" {
			files = append(files, name)
		}
	}
	slices.Sort(files)
	return slices.Compact(files), nil
}

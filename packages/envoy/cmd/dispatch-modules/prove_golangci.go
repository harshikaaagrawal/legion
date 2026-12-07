package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/sjawhar/envoy/internal/dispatch/tables"
)

// This file runs the proof's rows: it finds golangci-lint at the pinned release, checks that each
// planted file loads, runs depguard over each run's fixture packages, and holds the report to each
// row's expected set.

// golangciPinFile holds GolangciVersion, the release of golangci-lint that the repository pins.
const golangciPinFile = "tools/quality/internal/tools/golangci.go"

// golangciName is the executable that prove takes from PATH where no --golangci-lint names one.
const golangciName = "golangci-lint"

var (
	// golangciPinLine is the line of golangciPinFile that the lint step reads.
	golangciPinLine = regexp.MustCompile(`(?m)^const GolangciVersion = "(v[0-9]+\.[0-9]+\.[0-9]+)"$`)
	// releaseNumber reads the release number of what version --short prints: 2.15.0, v2.15.0, or
	// a build of it such as custom-gcl's v2.15.0-custom-gcl-<hash>.
	releaseNumber = regexp.MustCompile(`^v?([0-9]+\.[0-9]+\.[0-9]+)(?:[-+].*)?$`)
	// depguardText is depguard's finding for a refused import, with the desc that may follow.
	depguardText = regexp.MustCompile(`(?s)^import '([^']*)' is not allowed from list '([^']*)'(?:: .*)?$`)
)

// golangci is the executable that runs the proof's lint, and the version that it printed.
type golangci struct {
	path, version string
}

// golangciPin reads GolangciVersion from the checkout's golangciPinFile, by the line that the lint
// step reads: const GolangciVersion = "v<version>".
func golangciPin(root string) (string, error) {
	data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(golangciPinFile)))
	if err != nil {
		return "", fmt.Errorf("read the pin of golangci-lint: %w", err)
	}
	m := golangciPinLine.FindSubmatch(data)
	if m == nil {
		return "", fmt.Errorf("%s holds no line const GolangciVersion = \"v<version>\", which pins golangci-lint's release", golangciPinFile)
	}
	return string(m[1]), nil
}

// findGolangci takes the executable that flagPath names, relative to packages/envoy where it is
// relative, and with no flag golangci-lint from pathList, a PATH; it runs <executable> version
// --short and refuses an executable that fails, or whose release number is not the pin's, naming
// both.
func findGolangci(repo repository, flagPath, pathList string) (golangci, error) {
	pin, err := golangciPin(repo.root)
	if err != nil {
		return golangci{}, err
	}
	exe := flagPath
	switch {
	case exe == "":
		if exe, err = lookPath(golangciName, pathList); err != nil {
			return golangci{}, fmt.Errorf("%w; prove runs golangci-lint at the release that %s pins, %s: put it on PATH or name it with --golangci-lint <path>", err, golangciPinFile, pin)
		}
	case !filepath.IsAbs(exe):
		exe = filepath.Join(repo.envoy, exe)
	}
	stdout, stderr, exit, err := command(repo.envoy, nil, exe, "version", "--short")
	if err != nil {
		return golangci{}, fmt.Errorf("golangci-lint at %s fails: %w", exe, err)
	}
	if exit != 0 {
		return golangci{}, fmt.Errorf("golangci-lint at %s fails: %s version --short exited %d: %s", exe, exe, exit, lastLines(string(stderr), 20))
	}
	version := strings.TrimSpace(string(stdout))
	m := releaseNumber.FindStringSubmatch(version)
	if m == nil {
		return golangci{}, fmt.Errorf("golangci-lint at %s prints the version %q, which holds no release number, and %s pins %s", exe, version, golangciPinFile, pin)
	}
	if m[1] != strings.TrimPrefix(pin, "v") {
		return golangci{}, fmt.Errorf("golangci-lint at %s is the release %s (it prints %q), and %s pins %s: prove runs the pinned release", exe, m[1], version, golangciPinFile, pin)
	}
	return golangci{path: exe, version: version}, nil
}

// lookPath finds an executable file name in the absolute directories of pathList, as
// exec.LookPath does in PATH.
func lookPath(name, pathList string) (string, error) {
	for _, dir := range filepath.SplitList(pathList) {
		if !filepath.IsAbs(dir) {
			continue
		}
		file := filepath.Join(dir, name)
		if info, err := os.Stat(file); err == nil && info.Mode().IsRegular() && info.Mode().Perm()&0o111 != 0 {
			return file, nil
		}
	}
	return "", fmt.Errorf("no %s on PATH (%s), and no --golangci-lint <path> names one", name, pathList)
}

// lintProof runs the proof's lint over the run's tree: the load check in each build context of its
// rows, then in each context golangci-lint's depguard, whose report it reads and holds to the rows'
// expected sets. It returns each problem it finds.
func (p *proof) lintProof(run *proofRun, exe string) ([]string, error) {
	problems, err := p.loadCheck(run)
	if err != nil {
		return nil, err
	}
	for _, rows := range contextRows(run.Rows) {
		linted, err := p.lintContext(run, exe, rows[0].GOOS, rows[0].GOARCH, rows)
		if err != nil {
			return nil, err
		}
		problems = append(problems, linted...)
	}
	return problems, nil
}

// loadCheck is the load check over each build context of the run's rows.
func (p *proof) loadCheck(run *proofRun) ([]string, error) {
	var problems []string
	for _, rows := range contextRows(run.Rows) {
		loaded, err := p.loadContext(run, rows[0].GOOS, rows[0].GOARCH, rows)
		if err != nil {
			return nil, err
		}
		problems = append(problems, loaded...)
	}
	return problems, nil
}

// contextRows groups rows by the build context that their files' names set, the default context
// first; a group keeps the rows' order.
func contextRows(rows []*proofRow) [][]*proofRow {
	groups := map[string][]*proofRow{}
	for _, r := range rows {
		groups[r.context()] = append(groups[r.context()], r)
	}
	var out [][]*proofRow
	for _, key := range slices.Sorted(maps.Keys(groups)) {
		out = append(out, groups[key])
	}
	return out
}

// contextEnv is the environment that the proof's go list and golangci-lint run under in a build
// context: GOWORK=off, since packages/envoy builds alone, and the context's GOOS and GOARCH.
func contextEnv(goos, goarch string) []string {
	return append([]string{"GOWORK=off"}, contextVars(goos, goarch)...)
}

// contextLabel names a build context in a problem: "" for the default one.
func contextLabel(goos, goarch string) string {
	if c := contextName(goos, goarch); c != "" {
		return " under " + c
	}
	return ""
}

// fixturePatterns are the package patterns of the rows' files, relative to packages/envoy, sorted.
func fixturePatterns(rows []*proofRow) []string {
	var patterns []string
	for _, r := range rows {
		rel, _ := tables.EnvoyRel(path.Dir(r.File))
		pattern := "./" + rel
		if rel == "" {
			pattern = "."
		}
		if !slices.Contains(patterns, pattern) {
			patterns = append(patterns, pattern)
		}
	}
	slices.Sort(patterns)
	return patterns
}

// command runs a command in dir with env added to the process's, and returns its standard output,
// its standard error and its exit status; an error is a command that did not start or did not exit.
func command(dir string, env []string, name string, args ...string) ([]byte, []byte, int, error) {
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	cmd.Env = append(cmd.Environ(), env...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	var exitErr *exec.ExitError
	switch {
	case err == nil:
		return stdout.Bytes(), stderr.Bytes(), 0, nil
	case errors.As(err, &exitErr) && exitErr.Exited():
		return stdout.Bytes(), stderr.Bytes(), exitErr.ExitCode(), nil
	default:
		return nil, nil, 0, fmt.Errorf("run %s %s in %s: %w", name, strings.Join(args, " "), dir, err)
	}
}

// loadContext is the load check of rows, all of one build context: go list -e -json -deps over
// their packages in the run's packages/envoy, which depguard's syntax-mode load does not do, read by
// loadProblems.
func (p *proof) loadContext(run *proofRun, goos, goarch string, rows []*proofRow) ([]string, error) {
	envoy := filepath.Join(run.Root, tables.EnvoyTree)
	args := append([]string{"list", "-e", "-json", "-deps"}, fixturePatterns(rows)...)
	label := contextLabel(goos, goarch)
	out, stderr, exit, err := command(envoy, contextEnv(goos, goarch), "go", args...)
	if err != nil {
		return nil, err
	}
	if exit != 0 {
		return runProblems(run, fmt.Sprintf("go list -e -json -deps%s over the run's fixture packages exited %d: %s", label, exit, lastLines(string(stderr), 20))), nil
	}
	problems, err := loadProblems(p.repo.modulePath, label, rows, out)
	if err != nil {
		return runProblems(run, err.Error()), nil
	}
	return runProblems(run, problems...), nil
}

// runProblems gives each problem of a run with the run's number before it.
func runProblems(run *proofRun, problems ...string) []string {
	for i := range problems {
		problems[i] = fmt.Sprintf("run %d: ", run.Number) + problems[i]
	}
	return problems
}

// goListPackage is what the load check reads of a package that go list -e -json prints.
type goListPackage struct {
	ImportPath     string
	Incomplete     bool
	GoFiles        []string
	IgnoredGoFiles []string
	Error          *goListError
	DepsErrors     []*goListError
}

// goListError is go list's PackageError: the import stack from the listed package and the error.
type goListError struct {
	ImportStack []string
	Err         string
}

// broken says whether go list loads the package incomplete or with an error.
func (pkg *goListPackage) broken() bool {
	return pkg.Incomplete || pkg.Error != nil || len(pkg.DepsErrors) > 0
}

// errors gives the package's own error and its dependencies', each on one line.
func (pkg *goListPackage) errors() []string {
	var errs []string
	if pkg.Error != nil {
		errs = append(errs, oneLine(pkg.Error.Err))
	}
	for _, e := range pkg.DepsErrors {
		errs = append(errs, oneLine(e.Err))
	}
	return errs
}

// loadProblems reads the output of go list -e -json -deps over the packages of rows, in the build
// context that label names, and names each row that does not load: one whose package go list
// does not print; one whose file is not among the package's GoFiles, so that the build leaves it
// out; one whose import does not load, by the imported package's errors or by an error among
// DepsErrors that names it; and each row of a package that is Incomplete or holds an error that
// none of the rows' imports explains. modulePath is the module that packages/envoy holds.
func loadProblems(modulePath, label string, rows []*proofRow, out []byte) ([]string, error) {
	pkgs := map[string]*goListPackage{}
	for dec := json.NewDecoder(bytes.NewReader(out)); ; {
		var pkg goListPackage
		if err := dec.Decode(&pkg); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return nil, fmt.Errorf("go list -e -json -deps%s printed what does not parse: %w", label, err)
		}
		pkgs[pkg.ImportPath] = &pkg
	}
	byPackage := map[string][]*proofRow{}
	for _, r := range rows {
		importPath := envoyImportPath(modulePath, path.Dir(r.File))
		byPackage[importPath] = append(byPackage[importPath], r)
	}
	var problems []string
	fail := func(r *proofRow, format string, args ...any) {
		problems = append(problems, fmt.Sprintf("the row %q: ", r.Name)+fmt.Sprintf(format, args...))
	}
	for _, importPath := range slices.Sorted(maps.Keys(byPackage)) {
		pkgRows := byPackage[importPath]
		pkg := pkgs[importPath]
		if pkg == nil {
			for _, r := range pkgRows {
				fail(r, "go list%s prints no package %s, which holds %s", label, importPath, r.File)
			}
			continue
		}
		for _, r := range pkgRows {
			name := path.Base(r.File)
			switch {
			case slices.Contains(pkg.GoFiles, name):
			case slices.Contains(pkg.IgnoredGoFiles, name):
				fail(r, "the build%s leaves out %s: go list puts it among %s's IgnoredGoFiles, not its GoFiles %v", label, r.File, importPath, pkg.GoFiles)
			default:
				fail(r, "go list%s gives %s no file %s among its GoFiles %v", label, importPath, name, pkg.GoFiles)
			}
		}
		explained := false
		for _, r := range pkgRows {
			for _, imp := range r.Imports {
				if reason := importFailure(pkg, pkgs[imp], imp); reason != "" {
					explained = true
					fail(r, "its import of %s does not load%s: %s", imp, label, reason)
				}
			}
		}
		if !explained && pkg.broken() {
			for _, r := range pkgRows {
				fail(r, "go list%s loads its package %s incomplete: %s", label, importPath, strings.Join(pkg.errors(), "; "))
			}
		}
	}
	return problems, nil
}

// importFailure says why pkg's import of imp does not load, or "": the errors of imp's own package
// where go list loads it incomplete, or an error among pkg's DepsErrors that names imp.
func importFailure(pkg, dep *goListPackage, imp string) string {
	if dep != nil && dep.broken() {
		if errs := dep.errors(); len(errs) > 0 {
			return strings.Join(errs, "; ")
		}
		return "go list loads it incomplete"
	}
	for _, e := range pkg.DepsErrors {
		if slices.Contains(e.ImportStack[min(1, len(e.ImportStack)):], imp) || slices.Contains(strings.FieldsFunc(e.Err, func(r rune) bool {
			return strings.ContainsRune(" \t\n\"'`:;,()", r)
		}), imp) {
			return oneLine(e.Err)
		}
	}
	return ""
}

// oneLine writes an error of go list on one line, so that a problem is one line of prove's list.
func oneLine(text string) string { return strings.Join(strings.Fields(text), " ") }

// lintContext runs golangci-lint over the packages of rows, all of one build context, in the run's
// packages/envoy with GOWORK=off, depguard alone, and the JSON report in a file; reads the report;
// and holds it to the rows.
func (p *proof) lintContext(run *proofRun, exe, goos, goarch string, rows []*proofRow) ([]string, error) {
	report, err := os.CreateTemp(filepath.Dir(run.Root), fmt.Sprintf("run%d-golangci-lint-*.json", run.Number))
	if err != nil {
		return nil, err
	}
	reportPath, err := filepath.Abs(report.Name())
	if err := errors.Join(err, report.Close()); err != nil {
		return nil, err
	}
	defer os.Remove(reportPath)
	args := append([]string{"run", "-c", lintFile, "--enable-only", "depguard", "--output.json.path", reportPath, "--output.text.path", "stderr"}, fixturePatterns(rows)...)
	_, stderr, exit, err := command(filepath.Join(run.Root, tables.EnvoyTree), contextEnv(goos, goarch), exe, args...)
	if err != nil {
		return nil, err
	}
	var data []byte
	if exit == 0 || exit == 1 {
		if data, err = os.ReadFile(reportPath); err != nil {
			return nil, err
		}
	}
	label := contextLabel(goos, goarch)
	findings, err := readReport(exit, data, stderr, run.WriteRules)
	if err != nil {
		return runProblems(run, fmt.Sprintf("golangci-lint%s: %v", label, err)), nil
	}
	return runProblems(run, compareReport(label, rows, findings)...), nil
}

// reportFinding is one depguard finding of the report: the file, repository-relative, the import
// and the rule.
type reportFinding struct {
	File, Import, Rule string
}

// readReport reads golangci-lint's exit status, JSON report and standard error as golangciParse
// (tools/quality/internal/tools/golangci.go) reads them: an exit other than 0 (no finding) or 1
// (findings), a report that does not parse or holds no Issues list, a file outside packages/envoy
// and a finding of typecheck each fail the proof. It keeps each depguard finding of a rule that
// rules names, the rules that write made, reading the import and the rule from depguard's message,
// and fails on a depguard finding whose message it cannot read. The report names each file
// relative to packages/envoy (run.relative-path-mode: cfg).
func readReport(exit int, report, stderr []byte, rules []string) ([]reportFinding, error) {
	if exit != 0 && exit != 1 {
		return nil, fmt.Errorf("golangci-lint exited %d: %s", exit, lastLines(string(stderr), 20))
	}
	var parsed struct {
		Issues *[]struct {
			FromLinter string
			Text       string
			Pos        struct {
				Filename string
				Line     int
			}
		}
	}
	if err := json.Unmarshal(report, &parsed); err != nil {
		return nil, fmt.Errorf("golangci-lint's JSON report does not parse: %w", err)
	}
	if parsed.Issues == nil {
		return nil, errors.New("golangci-lint's JSON report holds no Issues list")
	}
	var findings []reportFinding
	var typecheck []string
	for _, issue := range *parsed.Issues {
		name := path.Clean(filepath.ToSlash(issue.Pos.Filename))
		if filepath.IsAbs(issue.Pos.Filename) || name == ".." || strings.HasPrefix(name, "../") {
			return nil, fmt.Errorf("golangci-lint named the file %s, which is outside %s", issue.Pos.Filename, tables.EnvoyTree)
		}
		file := path.Join(tables.EnvoyTree, name)
		switch issue.FromLinter {
		case "typecheck":
			typecheck = append(typecheck, fmt.Sprintf("%s:%d: %s", file, issue.Pos.Line, strings.TrimSpace(issue.Text)))
			continue
		case "depguard":
		default:
			continue
		}
		m := depguardText.FindStringSubmatch(issue.Text)
		if m == nil {
			return nil, fmt.Errorf("depguard's finding %q at %s:%d is not of the form import '<package>' is not allowed from list '<rule>'", issue.Text, file, issue.Pos.Line)
		}
		if slices.Contains(rules, m[2]) {
			findings = append(findings, reportFinding{File: file, Import: m[1], Rule: m[2]})
		}
	}
	if len(typecheck) > 0 {
		return nil, errors.New("golangci-lint could not type-check its input: " + strings.Join(typecheck, "; "))
	}
	return findings, nil
}

// compareReport holds the findings to rows, all of one build context that label names: for each
// fixture file, the set of (import, rule) that the findings hold against the union of its rows'
// expected sets. It names each row whose expected refusal the report lacks, and each row that
// plants an import the report refuses by a rule that the row does not expect (each row of the
// file, where none plants it). A finding in a file that no row plants is no row's.
func compareReport(label string, rows []*proofRow, findings []reportFinding) []string {
	type refusal struct{ imp, rule string }
	byFile := map[string][]*proofRow{}
	for _, r := range rows {
		byFile[r.File] = append(byFile[r.File], r)
	}
	got := map[string]map[refusal]bool{}
	for _, f := range findings {
		if _, fixture := byFile[f.File]; !fixture {
			continue
		}
		if got[f.File] == nil {
			got[f.File] = map[refusal]bool{}
		}
		got[f.File][refusal{f.Import, f.Rule}] = true
	}
	var problems []string
	for _, file := range slices.Sorted(maps.Keys(byFile)) {
		fileRows := byFile[file]
		expected := map[refusal]bool{}
		for _, r := range fileRows {
			for _, imp := range r.Imports {
				for _, rule := range r.Expected(imp) {
					expected[refusal{imp, rule}] = true
					if !got[file][refusal{imp, rule}] {
						problems = append(problems, fmt.Sprintf("the row %q: the report%s holds no refusal of %s by %s in %s", r.Name, label, imp, rule, file))
					}
				}
			}
		}
		for _, f := range slices.SortedFunc(maps.Keys(got[file]), func(a, b refusal) int {
			return strings.Compare(a.imp+" "+a.rule, b.imp+" "+b.rule)
		}) {
			if expected[f] {
				continue
			}
			planting := slices.DeleteFunc(slices.Clone(fileRows), func(r *proofRow) bool { return !slices.Contains(r.Imports, f.imp) })
			if len(planting) == 0 {
				planting = fileRows
			}
			for _, r := range planting {
				problems = append(problems, fmt.Sprintf("the row %q: the report%s refuses %s by %s in %s, and the row expects %s for it", r.Name, label, f.imp, f.rule, file, verdict(r.Expected(f.imp))))
			}
		}
	}
	return problems
}

// lastLines gives the last n lines of text, trimmed.
func lastLines(text string, n int) string {
	lines := strings.Split(strings.TrimSpace(text), "\n")
	return strings.Join(lines[max(0, len(lines)-n):], "\n")
}

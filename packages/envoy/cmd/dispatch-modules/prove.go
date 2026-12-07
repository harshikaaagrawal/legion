package main

import (
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
)

// prove plants an import for each row of the proof in two scratch trees, each a copy of the module
// notes and of every tracked file of packages/envoy, makes each tree's rules with write's own code,
// and gives each row its expected set from Refusals over its tree. Then it checks that each planted
// file loads, runs golangci-lint's depguard over each tree's fixture packages, and holds the report
// to each row's expected set (prove_golangci.go). prove --rows stops before the load check and
// prints the rows.

// The kinds of row.
const (
	kindPair         = "pair"
	kindNest         = "nest"
	kindBelow        = "below a claim"
	kindBelowSupport = "below a claim, from test support"
	kindStarts       = "path that starts another"
	kindLegacy       = "legacy order"
	kindLibPlatform  = "lib and platform"
	kindWireKit      = "wire kit"
	kindFamily       = "wire family"
	kindEvents       = "events package"
	kindFileClaim    = "file claim"
	kindSibling      = "file claim's sibling"
	kindControl      = "file claim's control"
	kindBraced       = "braced file claim"
	kindFileOnly     = "module of one claimed file"
	kindBaseline     = "baseline"
	kindCipher       = "cipher"
	kindTestSupport  = "test support"
	kindUsecase      = "use case"
	kindContract     = "contract"
	kindGenerated    = "generated file"
	kindUsecasePgx   = "use case's zz_pgx.go"
	kindContractHTTP = "contract's zz_http.go"
)

// proofRow is one row of the proof: a file that it plants in one run's tree, the imports it plants
// there, and the refusals that each import must get.
type proofRow struct {
	// Run is the run whose tree holds the row: 1 or 2.
	Run  int
	Kind string
	// Name names the row, uniquely in the proof.
	Name string
	// File is the planted file, repository-relative.
	File string
	// GOOS and GOARCH are the build context that the file's name sets, each "" where it sets none.
	GOOS, GOARCH string
	// Imports are the import paths that the row plants in File.
	Imports []string
	// Want is the literal result of a named row, from the row table and not from the notes: for
	// each import, the rules that refuse it, none for a pass. It is nil for a row no section names.
	Want map[string][]string
	// Refused gives Refusals' rules for each import over the run's tree, and Dropped the rules
	// among them whose finding a line of the tree's baseline drops.
	Refused, Dropped map[string][]string
}

// Expected gives the refusals that the report must hold for imp in the row's file: Refused but
// Dropped, sorted.
func (r *proofRow) Expected(imp string) []string {
	var expected []string
	for _, rule := range r.Refused[imp] {
		if !slices.Contains(r.Dropped[imp], rule) {
			expected = append(expected, rule)
		}
	}
	return expected
}

// context names the row's build context, or "".
func (r *proofRow) context() string { return contextName(r.GOOS, r.GOARCH) }

// contextName names the build context of a GOOS and a GOARCH, each "" for the default's, or "".
func contextName(goos, goarch string) string { return strings.Join(contextVars(goos, goarch), " ") }

// contextVars are the variables GOOS=<goos> and GOARCH=<goarch> of a build context, each left out
// where it is "", for the default's.
func contextVars(goos, goarch string) []string {
	var vars []string
	if goos != "" {
		vars = append(vars, "GOOS="+goos)
	}
	if goarch != "" {
		vars = append(vars, "GOARCH="+goarch)
	}
	return vars
}

// proofWrite is one file that a run writes: rows that plant one file in one build context are
// merged into one write, with the union of their imports.
type proofWrite struct {
	File    string
	Package string
	// Header is a line before the package clause, or "".
	Header  string
	Imports []string
	Rows    []*proofRow
}

func (w *proofWrite) add(r *proofRow) {
	w.Rows = append(w.Rows, r)
	for _, imp := range r.Imports {
		if !slices.Contains(w.Imports, imp) {
			w.Imports = append(w.Imports, imp)
		}
	}
	slices.Sort(w.Imports)
}

// content is the file's text: its package clause and a blank import of each import, with no build
// line.
func (w *proofWrite) content() string {
	var b strings.Builder
	if w.Header != "" {
		b.WriteString(w.Header + "\n\n")
	}
	b.WriteString("package " + w.Package + "\n")
	if len(w.Imports) > 0 {
		b.WriteString("\nimport (\n")
		for _, imp := range w.Imports {
			fmt.Fprintf(&b, "\t_ %q\n", imp)
		}
		b.WriteString(")\n")
	}
	return b.String()
}

// proofRun is one of the proof's two runs, each in a scratch tree of its own, so that the fixtures
// of one cannot change how depguard reads the other's rows.
type proofRun struct {
	Number int
	// Root is the scratch tree's root, which holds .dispatch/architecture and packages/envoy.
	Root   string
	Rows   []*proofRow
	Writes map[string]*proofWrite
	// Notes are the scratch notes that the run adds to the tree's copy of the notes, by file name.
	Notes map[string]string
	// BaselineLine is the scratch line that the run adds to the tree's baseline, or "".
	BaselineLine string
	// Rules are policy.Rules over the tree, and WriteRules the names of the rules that write made
	// in the tree's lint file.
	Rules, WriteRules []string
}

// leftOut is a target or a pair of paths that no row plants, with the reason.
type leftOut struct {
	What, Reason string
}

// proof is the planted proof: its two runs, the targets it left out, and each problem it found.
type proof struct {
	repo repository
	// moduleIDs are the ids of the checkout's module notes, in their order.
	moduleIDs []string
	runs      [2]*proofRun
	leftOut   []leftOut
	problems  []string
}

// rows gives the rows of both runs, run 1's first.
func (p *proof) rows() []*proofRow {
	return slices.Concat(p.runs[0].Rows, p.runs[1].Rows)
}

// modules gives the ids of the checkout's module notes, in their order.
func (p *proof) modules() []string { return p.moduleIDs }

// runProve is prove. With no flag, or with --golangci-lint <path>, it finds golangci-lint at the
// pinned release, plants the proof in a temporary directory, runs the load check and the lint over
// each run's tree, prints each row with its expected set, the targets it left out and the counts,
// and fails, after the table, on each problem it found. prove --rows runs neither the load check
// nor golangci-lint.
func runProve(dir string, args []string, stdout io.Writer) error {
	rowsOnly, exeFlag, err := proveArgs(args)
	if err != nil {
		return err
	}
	repo, err := findRepository(dir)
	if err != nil {
		return err
	}
	var lint golangci
	if !rowsOnly {
		if lint, err = findGolangci(repo, exeFlag, os.Getenv("PATH")); err != nil {
			return err
		}
		fmt.Fprintf(stdout, "golangci-lint: %s, version %s\n", lint.path, lint.version)
	}
	scratch, err := os.MkdirTemp("", "dispatch-modules-prove-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(scratch)
	p, err := makeProof(repo, scratch)
	if err != nil {
		return err
	}
	if !rowsOnly {
		for _, run := range p.runs {
			problems, err := p.lintProof(run, lint.path)
			if err != nil {
				return fmt.Errorf("run %d: %w", run.Number, err)
			}
			p.problems = append(p.problems, problems...)
		}
	}
	p.print(stdout)
	if len(p.problems) > 0 {
		return fmt.Errorf("prove found %d problems:\n%s", len(p.problems), strings.Join(p.problems, "\n"))
	}
	return nil
}

// proveArgs reads prove's command line: --rows alone, or no argument, or --golangci-lint <path>
// (also --golangci-lint=<path>).
func proveArgs(args []string) (rowsOnly bool, exe string, err error) {
	switch {
	case len(args) == 0:
		return false, "", nil
	case len(args) == 1 && args[0] == "--rows":
		return true, "", nil
	case len(args) == 2 && args[0] == "--golangci-lint" && args[1] != "":
		return false, args[1], nil
	case len(args) == 1 && strings.HasPrefix(args[0], "--golangci-lint=") && args[0] != "--golangci-lint=":
		return false, strings.TrimPrefix(args[0], "--golangci-lint="), nil
	}
	return false, "", fmt.Errorf("%w: prove takes no argument, --golangci-lint <path> or --rows, and got %q", errUsage, args)
}

// print writes the row table: one line for each import of each row, then the targets left out,
// then the counts of rows by kind, of the pairs, of expected refusals and of allowed imports.
func (p *proof) print(w io.Writer) {
	counts := map[string]int{}
	var kinds []string
	refusals, allowed, pairs, refusedPairs := 0, 0, 0, 0
	for _, r := range p.rows() {
		if counts[r.Kind] == 0 {
			kinds = append(kinds, r.Kind)
		}
		counts[r.Kind]++
		name, file := r.Name, r.File
		if r.Want != nil {
			name += " (named)"
		}
		if c := r.context(); c != "" {
			file += " (" + c + ")"
		}
		refused := false
		for _, imp := range r.Imports {
			expected := r.Expected(imp)
			verdict := "allowed"
			if len(expected) > 0 {
				verdict = "refused by " + strings.Join(expected, ", ")
				refused = true
			}
			if len(r.Dropped[imp]) > 0 {
				verdict += "; the baseline drops " + strings.Join(r.Dropped[imp], ", ")
			}
			fmt.Fprintf(w, "run %d | %s | %s | %s | %s | %s\n", r.Run, r.Kind, name, file, imp, verdict)
			refusals += len(expected)
			if len(expected) == 0 {
				allowed++
			}
		}
		if r.Kind == kindPair {
			pairs++
			if refused {
				refusedPairs++
			}
		}
	}
	for _, l := range p.leftOut {
		fmt.Fprintf(w, "left out: %s: %s\n", l.What, l.Reason)
	}
	var byKind []string
	for _, kind := range kinds {
		byKind = append(byKind, fmt.Sprintf("%s %d", kind, counts[kind]))
	}
	fmt.Fprintf(w, "rows: %d (%s)\n", len(p.rows()), strings.Join(byKind, ", "))
	fmt.Fprintf(w, "pairs: %d, %d refused and %d allowed\n", pairs, refusedPairs, pairs-refusedPairs)
	fmt.Fprintf(w, "expected refusals: %d\nallowed imports: %d\n", refusals, allowed)
}

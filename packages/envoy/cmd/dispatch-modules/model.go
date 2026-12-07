package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"regexp"
	"slices"
	"strings"

	"github.com/sjawhar/envoy/internal/dispatch/tables"
)

// rule is one depguard rule that write makes.
type rule struct {
	Name     string
	ListMode string
	Files    []string
	Deny     []string
	Allow    []string
}

// exclusion is the entry of linters.exclusions.rules that write makes for depguard from one line
// of the baseline: a regular expression over the importing package's own files, relative to
// packages/envoy, and one over depguard's message for that one import.
type exclusion struct {
	Path string
	Text string
}

// model is what write makes from the module notes, the source tree and the baseline.
type model struct {
	Rules      []rule
	Exclusions []exclusion
	// Baseline is the baseline's lines, sorted.
	Baseline []baselineLine
	// Patterns are the patterns of lint-packages.txt, from tables.LintPackages.
	Patterns []string
}

// buildModel reads the repository and makes write's model. It refuses a note set that the reader
// refuses or that has an order problem, a baseline that its parser refuses, and a set of rules
// that depguard would not read as written.
func buildModel(repo repository) (*model, error) {
	set, err := tables.ReadModules(os.DirFS(repo.root))
	if err != nil {
		return nil, fmt.Errorf("read the module notes: %w", err)
	}
	if problems := set.OrderProblems(); len(problems) > 0 {
		messages := make([]string, 0, len(problems))
		for _, p := range problems {
			messages = append(messages, p.Message)
		}
		return nil, fmt.Errorf("the module notes break the module order:\n%s", strings.Join(messages, "\n"))
	}
	return makeModel(repo, set)
}

// makeModel makes write's model from the module notes that set holds, whatever their order
// problems, so that check can name those problems and still compare the outputs with it. It
// refuses a baseline that its parser refuses and a set of rules that depguard would not read as
// written.
func makeModel(repo repository, set *tables.Set) (*model, error) {
	baseline, err := readBaseline(repo.envoy, set)
	if err != nil {
		return nil, err
	}
	g, err := newGenerator(set, os.DirFS(repo.root), repo.modulePath)
	if err != nil {
		return nil, err
	}
	rules, err := g.rules()
	if err != nil {
		return nil, err
	}
	patterns, err := tables.LintPackages(repo.root)
	if err != nil {
		return nil, err
	}
	return &model{Rules: rules, Exclusions: g.exclusions(baseline), Baseline: baseline, Patterns: patterns}, nil
}

// generator makes the rules from the module notes and the source tree.
type generator struct {
	set        *tables.Set
	fsys       fs.FS
	modulePath string
	// modules are the module ids in the order of their notes' ids.
	modules []string
	// claims are each module's claims: its note's in the order it lists them, then those of the
	// notes under it, by note id.
	claims map[string][]tables.ModuleClaim
	// importable holds each directory under packages/envoy with a non-test .go file outside
	// testdata, outside a nested Go module: a package that Go can import.
	importable map[string]bool
	// held are each module's importable packages, in the order of its claims, and of their
	// directories under one claim.
	held map[string][]string
	// testSupport are the importable packages of test support, sorted by directory.
	testSupport []string
	// contracts are each module's packages named contract directly under a directory it claims.
	contracts map[string][]string
}

func newGenerator(set *tables.Set, fsys fs.FS, modulePath string) (*generator, error) {
	g := &generator{set: set, fsys: fsys, modulePath: modulePath, claims: map[string][]tables.ModuleClaim{},
		importable: map[string]bool{}, held: map[string][]string{}, contracts: map[string][]string{}}
	pkgs, err := set.TreePackages()
	if err != nil {
		return nil, fmt.Errorf("walk %s: %w", tables.EnvoyTree, err)
	}
	all := set.ModuleClaims()
	dirClaims := directoryClaims(all)
	var dirs []string
	holder := map[string]string{}
	for _, pkg := range pkgs {
		if !slices.ContainsFunc(pkg.Files, tables.IsNonTestGo) {
			continue
		}
		g.importable[pkg.Dir] = true
		dirs = append(dirs, pkg.Dir)
		holder[pkg.Dir] = packageHolder(set, dirClaims, pkg.Dir)
		if tables.IsTestSupport(pkg.Dir) {
			g.testSupport = append(g.testSupport, pkg.Dir)
		}
	}

	for _, m := range set.Modules {
		g.modules = append(g.modules, m.ID)
		own := slices.DeleteFunc(slices.Clone(all), func(c tables.ModuleClaim) bool { return c.Module != m.ID || c.Note != "dispatch-"+m.ID })
		rest := slices.DeleteFunc(slices.Clone(all), func(c tables.ModuleClaim) bool { return c.Module != m.ID || c.Note == "dispatch-"+m.ID })
		g.claims[m.ID] = append(own, rest...)
	}
	assigned := map[string]bool{}
	for _, m := range g.modules {
		for _, c := range g.claims[m] {
			if c.Kind != tables.DirectoryClaim {
				continue
			}
			for _, dir := range dirs {
				if !assigned[dir] && holder[dir] == m && under(dir, c.Path) {
					assigned[dir] = true
					g.held[m] = append(g.held[m], dir)
				}
			}
			if dir := c.Path + "/contract"; g.importable[dir] && holder[dir] == m && !slices.Contains(g.contracts[m], dir) {
				g.contracts[m] = append(g.contracts[m], dir)
			}
		}
	}
	return g, nil
}

// rules makes every rule, in the order of the notes: for each module, its order rule (with
// dispatch-lib-envoy-packages after lib's), its contract rule and, for usecases, its use cases'
// rules; then the wire-family rule, the Cipher rule and the test-support rule. It makes no rule
// with no deny and no allow entry, which refuses nothing and which depguard refuses to load ("must
// have an Allow and/or Deny package list"): no order rule of a module whose closure holds every
// module that holds a package, and no test-support rule in a tree with no package of test support.
// It fails where a rule would have no positive files entry and where an entry of a list sorts
// under a prefix entry of the same list.
func (g *generator) rules() ([]rule, error) {
	var rules []rule
	var problems []error
	for _, m := range g.modules {
		if order, ok := g.orderRule(m); ok {
			rules = append(rules, order)
			if m == "lib" {
				rules = append(rules, g.libEnvoyRule(order))
			}
		}
		if contract, ok := g.contractRule(m); ok {
			rules = append(rules, contract)
		}
		if m == "usecases" {
			usecases, err := g.usecaseRules()
			problems = append(problems, err)
			rules = append(rules, usecases...)
		}
	}
	for _, fixed := range []func() (rule, bool){g.wireRule, g.cipherRule, g.testSupportRule} {
		if r, ok := fixed(); ok {
			rules = append(rules, r)
		}
	}
	rules = slices.DeleteFunc(rules, func(r rule) bool { return len(r.Deny) == 0 && len(r.Allow) == 0 })
	for _, r := range rules {
		problems = append(problems, listProblems(r)...)
	}
	if err := errors.Join(problems...); err != nil {
		return nil, err
	}
	return rules, nil
}

// orderRule is dispatch-module-order-<m>, for a module that holds an importable package or claims
// an existing non-test Go file: it denies, one exact entry each, the importable packages of every
// module outside m's closure. rules drops it where it denies none.
func (g *generator) orderRule(m string) (rule, bool) {
	if len(g.held[m]) == 0 && !claimsSourceFile(g.fsys, g.claims[m], m) {
		return rule{}, false
	}
	closure := g.set.Closure(m)
	var deny []string
	for _, n := range g.modules {
		if n == m || slices.Contains(closure, n) {
			continue
		}
		for _, dir := range g.held[n] {
			deny = append(deny, g.importPath(dir)+"$")
		}
	}
	if m == "lib" {
		deny = append(deny, "github.com/jackc/pgx/", "net/http$", "net/http/")
	}
	return rule{Name: orderPrefix + m, ListMode: "lax", Files: g.orderFiles(m), Deny: deny}, true
}

// orderFiles are the files entries of m's order rule: each claim of m, then a ! entry for each
// claim of another module that one of them holds and for each of m's contract packages, then
// !$test.
func (g *generator) orderFiles(m string) []string {
	files := g.positiveFiles(m)
	for _, n := range g.modules {
		if n == m {
			continue
		}
		for _, inner := range g.claims[n] {
			entry, ok := filesEntry(inner)
			if !ok || slices.Contains(files, "!"+entry) {
				continue
			}
			if slices.ContainsFunc(g.claims[m], func(outer tables.ModuleClaim) bool { return holds(outer, inner) }) {
				files = append(files, "!"+entry)
			}
		}
	}
	for _, dir := range g.contracts[m] {
		files = append(files, "!"+packageFiles(dir))
	}
	return append(files, "!$test")
}

// positiveFiles are the files entries of m's claims, in their order.
func (g *generator) positiveFiles(m string) []string {
	var files []string
	for _, c := range g.claims[m] {
		if entry, ok := filesEntry(c); ok {
			files = append(files, entry)
		}
	}
	return files
}

// claimsSourceFile says whether module's file or glob claims among claims name an existing non-test
// Go file under packages/envoy, in fsys.
func claimsSourceFile(fsys fs.FS, claims []tables.ModuleClaim, module string) bool {
	for _, c := range claims {
		if _, ok := tables.EnvoyRel(c.Path); !ok || c.Module != module {
			continue
		}
		switch c.Kind {
		case tables.FileClaim:
			if tables.IsNonTestGo(c.Path) {
				return true
			}
		case tables.GlobClaim:
			matches, _ := fs.Glob(fsys, c.Path) // A glob claim holds no [ or \, so it is well formed.
			for _, name := range matches {
				if info, err := fs.Stat(fsys, name); err == nil && !info.IsDir() && tables.IsNonTestGo(name) {
					return true
				}
			}
		}
	}
	return false
}

// contractsDir is packages/envoy/internal/contracts, which dispatch-lib-envoy-packages lets lib
// import.
const contractsDir = tables.EnvoyTree + "/internal/contracts"

// libEnvoyRule is dispatch-lib-envoy-packages, with the files of lib's order rule: it denies every
// package of this Go module but those its allow list names, one exact entry each: each importable
// package that a module holds, internal/contracts, and each path that a note of dispatch-lib's
// depends_on claims.
func (g *generator) libEnvoyRule(order rule) rule {
	var allow []string
	add := func(dir string) {
		if entry := g.importPath(dir) + "$"; !slices.Contains(allow, entry) {
			allow = append(allow, entry)
		}
	}
	for _, m := range g.modules {
		for _, dir := range g.held[m] {
			add(dir)
		}
	}
	if g.importable[contractsDir] {
		add(contractsDir)
	}
	for _, m := range g.set.Modules {
		if m.ID != "lib" {
			continue
		}
		for _, note := range m.DependsOn {
			if id, ok := strings.CutPrefix(note, "dispatch-"); ok && slices.Contains(g.modules, id) {
				continue // lib's order rule decides a module, and OrderProblems refuses the edge.
			}
			for _, claim := range g.set.NotePaths(note) {
				if dir := path.Clean(claim); g.importable[dir] {
					add(dir)
				}
			}
		}
	}
	return rule{Name: libEnvoyRule, ListMode: "lax", Files: slices.Clone(order.Files), Deny: []string{g.modulePath + "/"}, Allow: allow}
}

// contractRule is dispatch-contract-<m>, over m's packages named contract directly under a
// directory it claims: it allows only the standard library, the routing contract types, lib's
// packages, the packages of the wire families of m and of its closure, and model.
func (g *generator) contractRule(m string) (rule, bool) {
	if len(g.contracts[m]) == 0 {
		return rule{}, false
	}
	var files []string
	for _, dir := range g.contracts[m] {
		files = append(files, packageFiles(dir))
	}
	allow := []string{gostd, g.modulePath + "/internal/dispatch/platform/routing$"}
	add := func(dir string) {
		if entry := g.importPath(dir) + "$"; !slices.Contains(allow, entry) {
			allow = append(allow, entry)
		}
	}
	for _, dir := range g.held["lib"] {
		add(dir)
	}
	closure := g.set.Closure(m)
	for _, n := range g.modules {
		if n != m && !slices.Contains(closure, n) {
			continue
		}
		for _, dir := range g.held[n] {
			if under(dir, tables.WireRoot+"/"+n) {
				add(dir)
			}
		}
	}
	allow = append(allow, g.modulePath+"/internal/dispatch/model$")
	return rule{Name: contractPrefix + m, ListMode: "strict", Files: append(files, "!$test"), Allow: allow,
		Deny: []string{"net/http$", "net/http/", "github.com/jackc/pgx/"}}, true
}

// usecaseRules are dispatch-usecase-<op>, one for each importable package below a path of
// usecases, <op> being its path below that path with each / written as -: each denies pgx and each
// other use case. It fails where two packages give one name.
func (g *generator) usecaseRules() ([]rule, error) {
	type usecase struct{ name, dir string }
	var usecases []usecase
	var problems []error
	for _, dir := range g.held["usecases"] {
		for _, c := range g.claims["usecases"] {
			below, ok := strings.CutPrefix(dir, c.Path+"/")
			if c.Kind != tables.DirectoryClaim || !ok {
				continue
			}
			name := usecasePrefix + strings.ReplaceAll(below, "/", "-")
			if i := slices.IndexFunc(usecases, func(u usecase) bool { return u.name == name }); i >= 0 {
				problems = append(problems, fmt.Errorf("the use cases %s and %s both give the rule name %s", usecases[i].dir, dir, name))
			} else {
				usecases = append(usecases, usecase{name, dir})
			}
			break
		}
	}
	var rules []rule
	for _, u := range usecases {
		deny := []string{"github.com/jackc/pgx/"}
		for _, other := range usecases {
			if other.dir != u.dir {
				deny = append(deny, g.importPath(other.dir)+"$")
			}
		}
		rules = append(rules, rule{Name: u.name, ListMode: "lax", Files: []string{packageFiles(u.dir), "!$test"}, Deny: deny})
	}
	return rules, errors.Join(problems...)
}

// wireRule is dispatch-wire-families, over each module's family and events file: a family imports
// only the standard library, the root kit and the families.
func (g *generator) wireRule() (rule, bool) {
	var files []string
	for _, m := range g.modules {
		for _, c := range g.claims[m] {
			family := c.Kind == tables.DirectoryClaim && c.Path == tables.WireRoot+"/"+m
			if events := tables.WireRoot + "/events/" + m + ".go"; !family && c.Path != events {
				continue
			}
			if entry, ok := filesEntry(c); ok {
				files = append(files, entry)
			}
		}
	}
	if len(files) == 0 {
		return rule{}, false
	}
	root := g.importPath(tables.WireRoot)
	return rule{Name: wireRule, ListMode: "strict", Files: append(files, "!$test"),
		Allow: []string{gostd, root + "$", root + "/"}, Deny: []string{"net/http$", "net/http/"}}, true
}

// cipherRule is dispatch-cipher-published-only, over every claim of every module: it denies
// Cipher's packages.
func (g *generator) cipherRule() (rule, bool) {
	files := g.allPositiveFiles()
	if len(files) == 0 {
		return rule{}, false
	}
	cipher, token := g.importPath(tables.EnvoyTree+"/internal/cipher"), g.importPath(tables.EnvoyTree+"/internal/ciphertoken")
	return rule{Name: cipherRule, ListMode: "lax", Files: append(files, "!$test"),
		Deny: []string{cipher + "$", cipher + "/", token + "$", token + "/"}}, true
}

// testSupportRule is dispatch-test-support-from-tests-only, over every claim of every module but
// the directories of test support: it denies each importable package of test support of this Go
// module, one exact entry each, those that a module holds first. rules drops it where it denies
// none.
func (g *generator) testSupportRule() (rule, bool) {
	files := g.allPositiveFiles()
	if len(files) == 0 {
		return rule{}, false
	}
	for _, m := range g.modules {
		for _, c := range g.claims[m] {
			if _, ok := tables.EnvoyRel(c.Path); !ok || c.Kind != tables.DirectoryClaim {
				continue
			}
			for _, dir := range g.testSupport {
				if entry := "!" + treeFiles(testSupportTop(dir)); under(dir, c.Path) && !slices.Contains(files, entry) {
					files = append(files, entry)
				}
			}
		}
	}
	var deny []string
	for _, m := range g.modules {
		for _, dir := range g.held[m] {
			if tables.IsTestSupport(dir) {
				deny = append(deny, g.importPath(dir)+"$")
			}
		}
	}
	for _, dir := range g.testSupport {
		if entry := g.importPath(dir) + "$"; !slices.Contains(deny, entry) {
			deny = append(deny, entry)
		}
	}
	return rule{Name: testSupportRule, ListMode: "lax", Files: append(files, "!$test"), Deny: deny}, true
}

// allPositiveFiles are the files entries of every module's claims, in the order of the modules
// and of their claims.
func (g *generator) allPositiveFiles() []string {
	var files []string
	for _, m := range g.modules {
		files = append(files, g.positiveFiles(m)...)
	}
	return files
}

// exclusions makes one exclusion from each baseline line, in the lines' order.
func (g *generator) exclusions(baseline []baselineLine) []exclusion {
	exclusions := make([]exclusion, 0, len(baseline))
	for _, line := range baseline {
		exclusions = append(exclusions, exclusion{
			Path: "^" + regexp.QuoteMeta(line.Importer) + `/[^/]+\.go$`,
			Text: "^" + regexp.QuoteMeta(depguardMessage(baselineImportPath(g.fsys, g.modulePath, line.Imported), line.Rule)),
		})
	}
	return exclusions
}

// baselineImportPath gives the import path of a baseline line's imported package in the repository
// fsys, whose packages/envoy is the Go module modulePath: a path under packages/envoy, whose first
// element is a directory there and holds no dot, is a package of this Go module; any other is an
// import path as written.
func baselineImportPath(fsys fs.FS, modulePath, imported string) string {
	first, _, _ := strings.Cut(imported, "/")
	if !strings.Contains(first, ".") {
		if info, err := fs.Stat(fsys, tables.EnvoyTree+"/"+first); err == nil && info.IsDir() {
			return envoyImportPath(modulePath, tables.EnvoyTree+"/"+imported)
		}
	}
	return imported
}

func (g *generator) importPath(dir string) string { return envoyImportPath(g.modulePath, dir) }

// envoyImportPath gives the import path of a directory under packages/envoy, whose Go module is
// modulePath.
func envoyImportPath(modulePath, dir string) string {
	if rel, _ := tables.EnvoyRel(dir); rel != "" {
		return modulePath + "/" + rel
	}
	return modulePath
}

// listProblems names a rule with no positive files entry, which depguard matches to every file,
// and each entry of a list that sorts under a prefix entry of the same list: depguard tests only
// the greatest sorted entry at or below an import, so the entry under the prefix stops the prefix
// from matching each import that sorts after it.
func listProblems(r rule) []error {
	var problems []error
	if !slices.ContainsFunc(r.Files, func(entry string) bool { return !strings.HasPrefix(entry, "!") }) {
		problems = append(problems, fmt.Errorf("the rule %s has no positive files entry, and depguard matches such a rule to every file", r.Name))
	}
	for _, list := range []struct {
		name    string
		entries []string
	}{{"deny", r.Deny}, {"allow", r.Allow}} {
		prefixes, err := prefixEntries(list.entries)
		if err != nil {
			problems = append(problems, err)
		}
		for _, entry := range list.entries {
			for _, prefix := range prefixesOver(entry, prefixes) {
				problems = append(problems, fmt.Errorf("the rule %s: the entry %s of its %s list sorts under its prefix entry %s, so depguard stops testing the prefix for each import that sorts after the entry", r.Name, entry, list.name, prefix))
			}
		}
	}
	return problems
}

// prefixEntries are the prefix entries of a list as depguard reads them: each entry that does not
// end in $, with $gostd as the standard library's top directories.
func prefixEntries(entries []string) ([]string, error) {
	var prefixes []string
	for _, entry := range entries {
		switch {
		case entry == gostd:
			tops, err := stdTops()
			if err != nil {
				return prefixes, err
			}
			prefixes = append(prefixes, tops...)
		case !strings.HasSuffix(entry, "$"):
			prefixes = append(prefixes, entry)
		}
	}
	return prefixes, nil
}

// prefixesOver gives each prefix entry of prefixes, other than entry itself, that entry sorts
// under.
func prefixesOver(entry string, prefixes []string) []string {
	var over []string
	for _, prefix := range prefixes {
		if entry != prefix && entry != gostd && strings.HasPrefix(strings.TrimSuffix(entry, "$"), prefix) {
			over = append(over, prefix)
		}
	}
	return over
}

// filesEntry is a claim's files entry: **/<dir>/**.go for a directory, **/<dir>/*.go for the
// wire root, and **/<file> for a file claim, escaped where the claim is read literally and as
// written where it is a glob. A claim outside packages/envoy, of a file that is not Go or of test
// files alone has none: no rule decides its files.
func filesEntry(c tables.ModuleClaim) (string, bool) {
	if _, ok := tables.EnvoyRel(c.Path); !ok {
		return "", false
	}
	switch c.Kind {
	case tables.DirectoryClaim:
		if c.Path == tables.WireRoot {
			return packageFiles(c.Path), true
		}
		return treeFiles(c.Path), true
	case tables.GlobClaim:
		if !tables.IsNonTestGo(c.Path) {
			return "", false
		}
		return "**/" + c.Path, true
	default:
		if !tables.IsNonTestGo(c.Path) {
			return "", false
		}
		return "**/" + escapeGlob(c.Path), true
	}
}

// treeFiles are the files of a directory and every directory below it. The entry holds no
// alternation: gobwas glob v0.2.3, which depguard compiles it with, matches no file with
// **/<dir>/{**/,}*.go, and matches **/<dir>/**.go to each .go file at or below <dir>.
func treeFiles(dir string) string { return "**/" + escapeGlob(dir) + "/**.go" }

// packageFiles are the files of one directory.
func packageFiles(dir string) string { return "**/" + escapeGlob(dir) + "/*.go" }

// holds says whether outer's files entry matches the files of inner, a claim of another module.
func holds(outer, inner tables.ModuleClaim) bool {
	if outer.Kind != tables.DirectoryClaim || inner.Path == outer.Path {
		return false
	}
	if outer.Path == tables.WireRoot {
		return inner.Kind != tables.DirectoryClaim && path.Dir(inner.Path) == tables.WireRoot
	}
	return strings.HasPrefix(inner.Path, outer.Path+"/")
}

// testSupportTop gives the outermost directory of test support that holds dir.
func testSupportTop(dir string) string {
	for parent := path.Dir(dir); parent != "." && tables.IsTestSupport(parent); parent = path.Dir(parent) {
		dir = parent
	}
	return dir
}

func under(dir, root string) bool { return dir == root || strings.HasPrefix(dir, root+"/") }

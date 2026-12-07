package main

import (
	"io/fs"
	"path"
	"slices"
	"strings"

	"github.com/sjawhar/envoy/internal/dispatch/tables"
)

// policy says which rules refuse an import: from the module notes' closures (tables.Set.Closure),
// tables.IsTestSupport and the fixed rules' own lists, and never from the rules that write prints.
// So a generator that leaves out a refusal leaves a pair that check's fifth step, which reads
// write's rules, does not ask for, and that TestTheBaselineHoldsEachRefusedPairAtTheHead, which
// reads Refusals, does.
type policy struct {
	set        *tables.Set
	fsys       fs.FS
	modulePath string
	claims     []tables.ModuleClaim
	// dirClaims gives the module of each directory claim, by its path.
	dirClaims map[string]string
	// importable holds each directory of packages/envoy's walk that holds a non-test .go file: a
	// package that Go can import.
	importable map[string]bool
	// libNotes holds each path that a note of dispatch-lib's depends_on that is no module note
	// claims, such as internal/clock.
	libNotes map[string]bool
	closures map[string][]string
}

func newPolicy(set *tables.Set, fsys fs.FS, modulePath string) (*policy, error) {
	claims := set.ModuleClaims()
	p := &policy{set: set, fsys: fsys, modulePath: modulePath, claims: claims, dirClaims: directoryClaims(claims),
		importable: map[string]bool{}, libNotes: map[string]bool{}, closures: map[string][]string{}}
	pkgs, err := set.TreePackages()
	if err != nil {
		return nil, err
	}
	for _, pkg := range pkgs {
		if slices.ContainsFunc(pkg.Files, tables.IsNonTestGo) {
			p.importable[pkg.Dir] = true
		}
	}
	moduleNotes := map[string]bool{}
	for _, m := range set.Modules {
		moduleNotes["dispatch-"+m.ID] = true
	}
	for _, m := range set.Modules {
		if m.ID != "lib" {
			continue
		}
		for _, note := range m.DependsOn {
			if moduleNotes[note] {
				continue
			}
			for _, claim := range set.NotePaths(note) {
				p.libNotes[path.Clean(claim)] = true
			}
		}
	}
	return p, nil
}

// Refusals gives, sorted, every rule that refuses an import of imp, an import path, in file, a
// repository-relative non-test Go file:
//   - the order rule dispatch-module-order-<m> of the module m whose claim decides the file, where
//     the imported package's module is outside m's closure, and for lib also an import of pgx or of
//     net/http;
//   - for a file of lib, dispatch-lib-envoy-packages, where the import is a package of this Go module
//     that no module holds, that is not internal/contracts and that no note of dispatch-lib's
//     depends_on claims;
//   - in place of the order rule, in a package named contract directly under a directory that m
//     claims, dispatch-contract-<m>, where the import is not of the standard library, the routing
//     contract types, lib, the wire families of m and of its closure, or model, or is net/http or
//     pgx;
//   - in a use case's package, dispatch-usecase-<op>, where the import is pgx or another use case;
//   - in a wire family or a module's own events file, dispatch-wire-families, where the import is
//     not of the standard library or the wire kit, or is net/http;
//   - dispatch-cipher-published-only, where the import is one of Cipher's packages;
//   - dispatch-test-support-from-tests-only, where the import is a package of test support of this
//     Go module and the file's package is not.
//
// A file that no module's claim decides is under no rule. It fails where two notes' claims decide
// the file alike.
func (p *policy) Refusals(file, imp string) ([]string, error) {
	owner, err := p.fileModule(file)
	if err != nil || owner == "" {
		return nil, err
	}
	dir := path.Dir(file)
	target, own := p.packageDir(imp)
	var refused []string
	if contract := p.contractModule(dir); contract != "" && contract == owner {
		if !p.contractAllows(owner, imp, target, own) {
			refused = append(refused, contractPrefix+owner)
		}
	} else {
		if p.orderRefuses(owner, imp, target, own) {
			refused = append(refused, orderPrefix+owner)
		}
		if owner == "lib" && own && !p.libMayImport(target) {
			refused = append(refused, libEnvoyRule)
		}
	}
	if op := p.usecase(dir); op != "" && (pgx(imp) || own && target != dir && p.usecase(target) != "") {
		refused = append(refused, usecasePrefix+op)
	}
	if p.inWireRule(file) && !p.wireAllows(imp) {
		refused = append(refused, wireRule)
	}
	if own && cipherPackage(target) {
		refused = append(refused, cipherRule)
	}
	if own && p.importable[target] && tables.IsTestSupport(target) && !tables.IsTestSupport(dir) {
		refused = append(refused, testSupportRule)
	}
	slices.Sort(refused)
	return refused, nil
}

// Rules gives, sorted, the names of the rules that the notes and the walk call for: an order rule
// for each module that holds an importable package or claims an existing non-test Go file, where
// the module is lib or a module outside its closure holds an importable package, with
// dispatch-lib-envoy-packages beside lib's; a contract rule for each module with a package named
// contract directly under a directory it claims; a use-case rule for each importable package below
// a path of usecases; dispatch-wire-families where a module claims its family or its events file;
// and, where a claim names Go code of packages/envoy, the Cipher rule and, where an importable
// package of test support exists, the test-support rule. A rule that would deny nothing and allow
// nothing is no rule: depguard refuses to load one.
func (p *policy) Rules() []string {
	held := map[string]bool{} // the modules that hold an importable package
	support := false
	for dir := range p.importable {
		held[p.holder(dir)] = true
		support = support || tables.IsTestSupport(dir)
	}
	var names []string
	for _, m := range p.set.Modules {
		if !held[m.ID] && !claimsSourceFile(p.fsys, p.claims, m.ID) {
			continue
		}
		if m.ID == "lib" || slices.ContainsFunc(p.set.Modules, func(n tables.Module) bool {
			return n.ID != m.ID && held[n.ID] && !slices.Contains(p.closure(m.ID), n.ID)
		}) {
			names = append(names, orderPrefix+m.ID)
		}
		if m.ID == "lib" {
			names = append(names, libEnvoyRule)
		}
	}
	for dir := range p.importable {
		if m := p.contractModule(dir); m != "" {
			names = append(names, contractPrefix+m)
		}
		if op := p.usecase(dir); op != "" {
			names = append(names, usecasePrefix+op)
		}
	}
	wire, code := false, false
	for _, c := range p.claims {
		if c.Kind == tables.DirectoryClaim && c.Path == tables.WireRoot+"/"+c.Module || c.Path == tables.WireRoot+"/events/"+c.Module+".go" {
			wire = true
		}
		if _, ok := tables.EnvoyRel(c.Path); ok && (c.Kind == tables.DirectoryClaim || tables.IsNonTestGo(c.Path)) {
			code = true
		}
	}
	if wire {
		names = append(names, wireRule)
	}
	if code {
		names = append(names, cipherRule)
		if support {
			names = append(names, testSupportRule)
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// fileModule gives the module whose rules decide file: the module of the most specific claim that
// covers it. Below packages/envoy/dispatchwire a file outside a claimed directory directly under
// the root (the kit's, lib's, or a module's own family) is held only by a claim of the file itself.
func (p *policy) fileModule(file string) (string, error) {
	if rest, ok := strings.CutPrefix(path.Dir(file), tables.WireRoot+"/"); ok {
		top, _, _ := strings.Cut(rest, "/")
		if _, claimed := p.dirClaims[tables.WireRoot+"/"+top]; !claimed && !p.claimsFile(file) {
			return "", nil
		}
	}
	return p.set.ModuleOf(file)
}

func (p *policy) claimsFile(file string) bool {
	return slices.ContainsFunc(p.claims, func(c tables.ModuleClaim) bool {
		switch c.Kind {
		case tables.FileClaim:
			return c.Path == file
		case tables.GlobClaim:
			matched, _ := path.Match(c.Path, file)
			return matched
		}
		return false
	})
}

func (p *policy) holder(dir string) string { return packageHolder(p.set, p.dirClaims, dir) }

// packageHolder gives the module that holds the package in dir, a repository-relative directory:
// the module of the deepest directory claim at or above it (tables.Set.PackageModule). Below
// packages/envoy/dispatchwire a package is held only where a module claims its top directory under
// the root, as lib claims the kit's and each module its own family, so lib's claim of the root holds
// the root's own package and no other. dirClaims gives the module of each directory claim, by its
// path.
func packageHolder(set *tables.Set, dirClaims map[string]string, dir string) string {
	if rest, ok := strings.CutPrefix(dir, tables.WireRoot+"/"); ok {
		top, _, _ := strings.Cut(rest, "/")
		if _, claimed := dirClaims[tables.WireRoot+"/"+top]; !claimed {
			return ""
		}
	}
	return set.PackageModule(dir)
}

// directoryClaims gives the module of each directory claim of claims, by its path.
func directoryClaims(claims []tables.ModuleClaim) map[string]string {
	modules := map[string]string{}
	for _, c := range claims {
		if c.Kind == tables.DirectoryClaim {
			modules[c.Path] = c.Module
		}
	}
	return modules
}

// packageDir gives the directory under packages/envoy of an import of this Go module.
func (p *policy) packageDir(imp string) (string, bool) {
	if imp == p.modulePath {
		return tables.EnvoyTree, true
	}
	rel, ok := strings.CutPrefix(imp, p.modulePath+"/")
	return tables.EnvoyTree + "/" + rel, ok
}

func (p *policy) closure(m string) []string {
	closure, ok := p.closures[m]
	if !ok {
		closure = p.set.Closure(m)
		p.closures[m] = closure
	}
	return closure
}

func (p *policy) orderRefuses(owner, imp, target string, own bool) bool {
	if owner == "lib" && (pgx(imp) || netHTTP(imp)) {
		return true
	}
	if !own || !p.importable[target] {
		return false
	}
	held := p.holder(target)
	return held != "" && held != owner && !slices.Contains(p.closure(owner), held)
}

// libMayImport says whether dispatch-lib-envoy-packages allows lib to import target, a directory
// under packages/envoy: a package that a module holds, internal/contracts, or a package that a note
// of dispatch-lib's depends_on claims.
func (p *policy) libMayImport(target string) bool {
	return p.importable[target] && (p.holder(target) != "" || target == contractsDir || p.libNotes[target])
}

// contractModule gives the module whose package named contract directly under a directory it
// claims is dir, or "".
func (p *policy) contractModule(dir string) string {
	if path.Base(dir) != "contract" || !p.importable[dir] {
		return ""
	}
	if m, ok := p.dirClaims[path.Dir(dir)]; ok && p.holder(dir) == m {
		return m
	}
	return ""
}

func (p *policy) contractAllows(m, imp, target string, own bool) bool {
	switch {
	case netHTTP(imp) || pgx(imp):
		return false
	case standard(imp), imp == p.modulePath+"/internal/dispatch/platform/routing", imp == p.modulePath+"/internal/dispatch/model":
		return true
	case !own || !p.importable[target]:
		return false
	}
	held := p.holder(target)
	if held == "lib" {
		return true
	}
	return (held == m || slices.Contains(p.closure(m), held)) && under(target, tables.WireRoot+"/"+held)
}

// usecase gives the name <op> of the use case whose package is dir, its path below a directory
// claim of usecases with each / written as -, or "".
func (p *policy) usecase(dir string) string {
	if !p.importable[dir] || p.holder(dir) != "usecases" {
		return ""
	}
	for _, c := range p.claims {
		if below, ok := strings.CutPrefix(dir, c.Path+"/"); ok && c.Module == "usecases" && c.Kind == tables.DirectoryClaim {
			return strings.ReplaceAll(below, "/", "-")
		}
	}
	return ""
}

// inWireRule says whether file is in a module's own wire family or is its own events file.
func (p *policy) inWireRule(file string) bool {
	return slices.ContainsFunc(p.claims, func(c tables.ModuleClaim) bool {
		family := c.Kind == tables.DirectoryClaim && c.Path == tables.WireRoot+"/"+c.Module && strings.HasPrefix(file, c.Path+"/")
		return family || c.Path == tables.WireRoot+"/events/"+c.Module+".go" && c.Path == file
	})
}

// wireAllows says whether a wire family may import imp: the standard library but net/http, the
// wire kit's root and the families.
func (p *policy) wireAllows(imp string) bool {
	root := p.modulePath + "/dispatchwire"
	return !netHTTP(imp) && (standard(imp) || imp == root || strings.HasPrefix(imp, root+"/"))
}

// standard says whether imp is a package of the standard library: an import path whose first
// element holds no dot, as the go command reads it.
func standard(imp string) bool {
	first, _, _ := strings.Cut(imp, "/")
	return !strings.Contains(first, ".")
}

func pgx(imp string) bool { return strings.HasPrefix(imp, "github.com/jackc/pgx/") }

func netHTTP(imp string) bool { return imp == "net/http" || strings.HasPrefix(imp, "net/http/") }

// cipherPackage says whether dir, a directory under packages/envoy, is one of Cipher's packages.
func cipherPackage(dir string) bool {
	return under(dir, tables.EnvoyTree+"/internal/cipher") || under(dir, tables.EnvoyTree+"/internal/ciphertoken")
}

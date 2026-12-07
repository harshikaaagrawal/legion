package main

//ci:reads .dispatch/architecture/** TestTheProofRowsCoverEveryPairAndEveryFixedRule plans the proof over the real module notes and copies them into its scratch trees.
//ci:reads packages/envoy/** TestTheProofRowsCoverEveryPairAndEveryFixedRule copies every tracked file of packages/envoy into its scratch trees, and reads packages/envoy/go.mod, cmd/dispatch-modules/baseline.txt, .golangci-boundaries.yml and the package clauses of the walk's packages.

import (
	"fmt"
	"go/build"
	"iter"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/tables"
)

// namedProofRow is one named row of the proof: the row's name, its run, its import and the rules
// that refuse it, none for a pass.
type namedProofRow struct {
	run       int
	name, imp string
	refusedBy []string
}

// namedProofRows are the named rows whose name and import stand for no role of the notes, with
// their results stated here apart from prove_rows.go's.
func namedProofRows(modulePath string) []namedProofRow {
	own := func(rel string) string { return modulePath + "/" + rel }
	order := func(m string) string { return orderPrefix + m }
	rows := []namedProofRow{
		{1, "lib to github.com/jackc/pgx/v5", "github.com/jackc/pgx/v5", []string{order("lib")}},
		{1, "lib to net/http", "net/http", []string{order("lib")}},
		{1, "lib to internal/pglisten", own("internal/pglisten"), []string{libEnvoyRule}},
		{1, "lib to internal/weborigin", own("internal/weborigin"), nil},
		{1, "lib to internal/clock", own("internal/clock"), nil},
		{1, "lib to internal/contracts", own("internal/contracts"), nil},
		{2, "lib to dispatchwire", own("dispatchwire"), nil},
		{2, "lib to dispatchwire/blocks", own("dispatchwire/blocks"), nil},
		{2, "lib to dispatchwire/doctree", own("dispatchwire/doctree"), nil},
		{2, "lib to dispatchwire/events", own("dispatchwire/events"), nil},
		{2, "lib to dispatchwire/zzother", own("dispatchwire/zzother"), []string{libEnvoyRule}},
		{2, "asks' family to net/http", "net/http", []string{wireRule}},
		{2, "asks' family to github.com/jackc/pgx/v5", "github.com/jackc/pgx/v5", []string{wireRule}},
		{2, "asks' family to github.com/nats-io/nats.go", "github.com/nats-io/nats.go", []string{wireRule}},
		{2, "asks' family to dispatchwire", own("dispatchwire"), nil},
		{2, "asks' family to dispatchwire/issues", own("dispatchwire/issues"), nil},
		{2, "asks' family to dispatchwire/posts", own("dispatchwire/posts"), []string{order("asks")}},
		{2, "events/asks.go to github.com/jackc/pgx/v5", "github.com/jackc/pgx/v5", []string{wireRule}},
		{2, "events/asks.go to internal/dispatch/zzprove/appp", own("internal/dispatch/zzprove/appp"), []string{order("asks"), wireRule}},
		{2, "events/zz_generated.go to github.com/jackc/pgx/v5", "github.com/jackc/pgx/v5", []string{order("lib")}},
		{2, "events/zz_generated.go to internal/dispatch/zzprove/appp", own("internal/dispatch/zzprove/appp"), []string{order("lib")}},
		{2, "braced zz_{key}.go to internal/dispatch/zzprove/githubp", own("internal/dispatch/zzprove/githubp"), []string{order("projects")}},
		{2, "braced zz_{key}.go to internal/dispatch/zzprove/projectsp", own("internal/dispatch/zzprove/projectsp"), nil},
		{2, "the file beside zz_{key}.go to internal/dispatch/zzprove/githubp", own("internal/dispatch/zzprove/githubp"), nil},
		{2, "the file beside zz_{key}.go to internal/dispatch/zzprove/projectsp", own("internal/dispatch/zzprove/projectsp"), []string{order("github")}},
		{2, "events/zzfileonly.go to dispatchwire/issues", own("dispatchwire/issues"), []string{order(fileOnlyModule)}},
		{2, "asks to internal/cipher/oauthwire", own("internal/cipher/oauthwire"), []string{cipherRule}},
		{2, "use case zzbeta to github.com/jackc/pgx/v5", "github.com/jackc/pgx/v5", []string{usecasePrefix + "zzbeta"}},
		{2, "use case zzgroup/zzop to github.com/jackc/pgx/v5", "github.com/jackc/pgx/v5", []string{usecasePrefix + "zzgroup-zzop"}},
		{2, "generated file of graph to internal/dispatch/zzprove/appp", own("internal/dispatch/zzprove/appp"), []string{order("graph")}},
	}
	for _, m := range []string{"api", "asks", "documents"} {
		contract := []string{contractPrefix + m}
		rows = append(rows,
			namedProofRow{2, "contract of " + m + " to net/http", "net/http", contract},
			namedProofRow{2, "contract of " + m + " to github.com/jackc/pgx/v5", "github.com/jackc/pgx/v5", contract},
			namedProofRow{2, "contract of " + m + " to internal/dispatch/model", own("internal/dispatch/model"), nil},
			namedProofRow{2, "contract of " + m + " to dispatchwire/issues", own("dispatchwire/issues"), nil})
	}
	return rows
}

// dirRole is a role of the notes that a directory fills, as the inventory reads it from the
// checkout's notes and walk: the directory that a named row prefers for it, whether that directory
// fills it, whether any directory of the checkout fills it, and fills, which says whether a
// directory does.
type dirRole struct {
	prefer    string
	preferred bool
	filled    bool
	fills     func(dir string) bool
}

// roleProofRow is a named row whose name or import stands for a role of the notes: the row that it
// prefers, its kind, whether the path that it prefers fills its role, and fits, which says whether
// a row of the proof, with one import, is one that stands for the role: its import, or its file,
// lies in a directory that fills the role or, where no directory of the checkout fills it, under
// the scratch root.
type roleProofRow struct {
	namedProofRow
	kind      string
	preferred bool
	fits      func(r *proofRow) bool
}

// roleProofRows are the named rows whose name or import stands for a role of the notes, with their
// results stated here apart from prove_rows.go's, and their roles as the inventory reads them.
func (in *proofInventory) roleProofRows() []roleProofRow {
	order := func(m string) []string { return []string{orderPrefix + m} }
	// roleOf is the role that a directory fills where fills holds for it, with every such directory
	// among dirs, and that a named row prefers prefer for.
	roleOf := func(prefer string, dirs iter.Seq[string], fills func(dir string) bool) dirRole {
		preferred := fills(prefer)
		filled := preferred
		if !preferred {
			for dir := range dirs {
				if fills(dir) {
					filled = true
					break
				}
			}
		}
		return dirRole{prefer, preferred, filled, fills}
	}
	// target is the role of a real target that fits holds for.
	target := func(prefer string, fits func(dir string) bool) dirRole {
		return roleOf(prefer, maps.Keys(in.targets), func(dir string) bool { return in.targets[dir] && fits(dir) })
	}
	// held is the role of a package of m that is neither test support nor in the wire kit.
	held := func(m, prefer string) dirRole {
		return target(prefer, func(dir string) bool {
			return in.holder(dir) == m && !tables.IsTestSupport(dir) && !under(dir, tables.WireRoot)
		})
	}
	// below is the role of a package below a directory claim of holder, a module, with no claim of
	// its own and not test support.
	below := func(prefer, holder string) dirRole {
		return target(prefer, func(dir string) bool {
			_, claimed := in.dirClaims[dir]
			return !claimed && !tables.IsTestSupport(dir) && in.holder(dir) == holder
		})
	}
	// support is the role of a package of test support outside Cipher's packages that holder, a
	// module or "" for none, holds.
	support := func(prefer, holder string) dirRole {
		return target(prefer, func(dir string) bool {
			return tables.IsTestSupport(dir) && !cipherPackage(dir) && in.holder(dir) == holder
		})
	}
	// claimed is the role of a directory under packages/envoy that m claims, neither test support
	// nor in the wire kit.
	claimed := func(m, prefer string) dirRole {
		return roleOf(prefer, maps.Keys(in.dirClaims), func(dir string) bool {
			_, envoy := tables.EnvoyRel(dir)
			return envoy && in.dirClaims[dir] == m && !tables.IsTestSupport(dir) && !under(dir, tables.WireRoot)
		})
	}
	// dirs are the directory claims of real targets that are not test support.
	var dirs []tables.ModuleClaim
	for _, c := range in.claims {
		if c.Kind == tables.DirectoryClaim && in.targets[c.Path] && !tables.IsTestSupport(c.Path) {
			dirs = append(dirs, c)
		}
	}
	// pair gives the roles of the two claims of dirs, a of moduleA and b of moduleB, of a pair that
	// related holds for, a test of the claims' paths; the paths that the rows prefer fill them
	// where they are such a pair, and the roles are filled where any pair is.
	pair := func(preferA, preferB, moduleA, moduleB string, related func(a, b tables.ModuleClaim) bool) (dirRole, dirRole) {
		var pairs [][2]string
		for _, a := range dirs {
			for _, b := range dirs {
				if a.Module == moduleA && b.Module == moduleB && related(a, b) {
					pairs = append(pairs, [2]string{a.Path, b.Path})
				}
			}
		}
		preferred, filled := slices.Contains(pairs, [2]string{preferA, preferB}), len(pairs) > 0
		role := func(i int, prefer string) dirRole {
			return dirRole{prefer, preferred, filled, func(dir string) bool {
				return slices.ContainsFunc(pairs, func(p [2]string) bool { return p[i] == dir })
			}}
		}
		return role(0, preferA), role(1, preferB)
	}
	// from is a row from who whose import stands for role.
	from := func(run int, kind, who string, role dirRole, refusedBy []string) roleProofRow {
		rel, _ := tables.EnvoyRel(role.prefer)
		return roleProofRow{namedProofRow{run, who + " to " + rel, in.own(role.prefer), refusedBy}, kind, role.preferred, func(r *proofRow) bool {
			dir, own := in.packageDir(r.Imports[0])
			return strings.HasPrefix(r.Name, who+" to ") && own && (role.fills(dir) || !role.filled && under(dir, scratchRoot))
		}}
	}

	lib, api, model := held("lib", claimPath("retry")), held("api", claimPath("api")), held("model", claimPath("model"))
	idInner, idOuter := pair(claimPath("api/apicode"), claimPath("api"), "platform", "api", func(inner, outer tables.ModuleClaim) bool {
		return holds(outer, inner)
	})
	pfInner, pfOuter := pair(claimPath("pmdoc/schemanodes"), claimPath("pmdoc"), "graph", "lib", func(inner, outer tables.ModuleClaim) bool {
		return holds(outer, inner)
	})
	pfShort, pfLong := pair(claimPath("access"), claimPath("accesslog"), "projects", "platform", func(short, long tables.ModuleClaim) bool {
		return claimStarts(short, long)
	})
	libShort, libLong := pair(claimPath("text"), claimPath("texttrees"), "lib", "documents", func(short, long tables.ModuleClaim) bool {
		return claimStarts(short, long)
	})
	graphBelow := below(claimPath("legion/metrics"), "legion")
	issuesBelow := below(claimPath("pmdoc/heavybodies"), "lib")
	storetest := support(claimPath("store/storetest"), "platform")
	explaintest := support(tables.EnvoyTree+"/internal/explaintest", "")
	// zzbeta is the use case zzbeta, directly under a directory that usecases claims.
	usecases := claimed("usecases", claimPath("usecases"))
	zzbeta := dirRole{usecases.prefer + "/zzbeta", usecases.preferred, usecases.filled, func(dir string) bool {
		return path.Base(dir) == "zzbeta" && usecases.fills(path.Dir(dir))
	}}
	// outbox's row stands for a directory that platform claims by its file, which it writes under
	// that directory, and imports the wire kit's events.
	outbox, events := claimed("platform", claimPath("outbox")), in.own(tables.WireRoot+"/events")
	eventsRow := roleProofRow{namedProofRow{2, path.Base(outbox.prefer) + " to dispatchwire/events", events, nil}, kindEvents, outbox.preferred, func(r *proofRow) bool {
		for dir := path.Dir(r.File); dir != "."; dir = path.Dir(dir) {
			if outbox.fills(dir) || !outbox.filled && dir == scratchRoot {
				return r.Imports[0] == events
			}
		}
		return false
	}}

	rows := []roleProofRow{
		from(1, kindLibPlatform, "platform", lib, nil),
		from(1, kindNest, "identity", idInner, nil),
		from(1, kindNest, "identity", idOuter, order("identity")),
		from(1, kindNest, "platform", pfOuter, nil),
		from(1, kindNest, "platform", pfInner, order("platform")),
		from(1, kindBelow, "graph", graphBelow, order("graph")),
		from(1, kindBelow, "issues", issuesBelow, nil),
		from(1, kindStarts, "platform", pfLong, nil),
		from(1, kindStarts, "platform", pfShort, order("platform")),
		from(1, kindStarts, "lib", libLong, order("lib")),
		from(1, kindStarts, "platform", libShort, nil),
		from(1, kindLegacy, "app", api, nil),
		from(1, kindLegacy, "app", model, nil),
		from(1, kindLegacy, "api", model, nil),
		from(1, kindLegacy, "graph", model, order("graph")),
		eventsRow,
		from(2, kindTestSupport, "asks", storetest, []string{testSupportRule}),
		from(2, kindTestSupport, "going", explaintest, []string{testSupportRule}),
		from(2, kindTestSupport, "test support of asks", storetest, nil),
		from(2, kindTestSupport, "test support of going", explaintest, nil),
		from(2, kindUsecase, "use case zzalpha", zzbeta, []string{usecasePrefix + "zzalpha"}),
		from(2, kindUsecase, "use case zzalpha", lib, nil),
	}
	for _, m := range []string{"api", "asks", "documents"} {
		rows = append(rows, from(2, kindContract, "contract of "+m, api, []string{contractPrefix + m}))
	}
	return rows
}

// runOfKind is the run that each kind of row is in.
var runOfKind = map[string]int{
	kindPair: 1, kindNest: 1, kindBelow: 1, kindBelowSupport: 1, kindStarts: 1, kindLegacy: 1, kindLibPlatform: 1,
	kindWireKit: 2, kindFamily: 2, kindEvents: 2, kindFileClaim: 2, kindSibling: 2, kindControl: 2, kindBraced: 2,
	kindFileOnly: 2, kindBaseline: 2, kindCipher: 2, kindTestSupport: 2, kindUsecase: 2, kindContract: 2, kindGenerated: 2,
}

// proofGap is one gap that the inventory finds in the proof's rows, with its kind.
type proofGap struct{ kind, text string }

// proofInventory is an inventory of the proof's rows: it reads the checkout's notes and walk on
// its own and names each row that the proof lacks or gets wrong, by kind, and each rule with no
// refused row, by name.
type proofInventory struct {
	p         *proof
	set       *tables.Set
	claims    []tables.ModuleClaim
	dirClaims map[string]string
	// targets are the walk's packages that Go can import; others are the walk's other packages.
	targets, others map[string]bool
	gaps            []proofGap
}

func newProofInventory(t *testing.T, p *proof) *proofInventory {
	t.Helper()
	fsys := os.DirFS(p.repo.root)
	set, err := tables.ReadModules(fsys)
	if err != nil {
		t.Fatal(err)
	}
	pkgs, err := set.TreePackages()
	if err != nil {
		t.Fatal(err)
	}
	in := &proofInventory{p: p, set: set, claims: set.ModuleClaims(), targets: map[string]bool{}, others: map[string]bool{}}
	in.dirClaims = directoryClaims(in.claims)
	for _, pkg := range pkgs {
		name := ""
		for _, file := range pkg.Files {
			if !tables.IsNonTestGo(file) {
				continue
			}
			clause, err := packageClause(fsys, pkg.Dir+"/"+file)
			if err != nil {
				continue
			}
			if name == "" {
				name = clause
			}
			if ok, _ := build.Default.MatchFile(filepath.Join(p.repo.root, filepath.FromSlash(pkg.Dir)), file); ok {
				name = clause
				break
			}
		}
		if name == "" || name == "main" {
			in.others[pkg.Dir] = true
		} else {
			in.targets[pkg.Dir] = true
		}
	}
	return in
}

func (in *proofInventory) gap(kind, format string, args ...any) {
	in.gaps = append(in.gaps, proofGap{kind, fmt.Sprintf(format, args...)})
}

func (in *proofInventory) own(dir string) string {
	rel, _ := tables.EnvoyRel(dir)
	return in.p.repo.modulePath + "/" + rel
}

// packageDir gives the directory under packages/envoy of an import of this Go module, and false for
// another import.
func (in *proofInventory) packageDir(imp string) (string, bool) {
	rel, ok := strings.CutPrefix(imp, in.p.repo.modulePath+"/")
	return tables.EnvoyTree + "/" + rel, ok
}

func (in *proofInventory) reaches(m, n string) bool {
	return m == n || slices.Contains(in.set.Closure(m), n)
}

func (in *proofInventory) holder(dir string) string { return packageHolder(in.set, in.dirClaims, dir) }

// rows gives the proof's rows of a kind.
func (in *proofInventory) rows(kind string) []*proofRow {
	return slices.DeleteFunc(in.p.rows(), func(r *proofRow) bool { return r.Kind != kind })
}

// importerOf gives the module whose scratch claim holds a fixture file, or "".
func importerOf(file string) string {
	rest, ok := strings.CutPrefix(file, scratchRoot+"/")
	if !ok {
		return ""
	}
	first, _, _ := strings.Cut(rest, "/")
	return strings.TrimSuffix(first, "p")
}

// all runs every check of the inventory.
func (in *proofInventory) all(t *testing.T) {
	in.pairs()
	in.nests()
	in.below()
	in.starts()
	in.fileClaims()
	in.fileOnly()
	in.named()
	in.rules(t)
	in.ruleFiles()
	in.runsOfRows()
	in.importable()
	in.leftOutNamed()
	in.runOneFixtures()
}

// pairs: one row for each ordered pair of modules, A's fixture under its scratch claim importing B's
// scratch target, refused by A's order rule alone where B is outside A's closure.
func (in *proofInventory) pairs() {
	for _, a := range in.p.modules() {
		for _, b := range in.p.modules() {
			if a == b {
				continue
			}
			imp := in.own(scratchDir(b))
			var want []string
			if !in.reaches(a, b) {
				want = []string{orderPrefix + a}
			}
			found := false
			for _, r := range in.rows(kindPair) {
				if importerOf(r.File) == a && slices.Contains(r.Imports, imp) {
					found = true
					if got := r.Expected(imp); !slices.Equal(got, want) {
						in.gap(kindPair, "the pair %s to %s expects %s, want %s", a, b, verdict(got), verdict(want))
					}
				}
			}
			if !found {
				in.gap(kindPair, "the pair %s to %s has no row", a, b)
			}
		}
	}
}

// exactlyOne checks a row that imports two real packages from a module that reaches exactly one of
// their holders: the one it reaches passes, and the other is refused by the importer's order rule.
func (in *proofInventory) exactlyOne(kind, what string, dirs [2]string) {
	imps := [2]string{in.own(dirs[0]), in.own(dirs[1])}
	for _, r := range in.rows(kind) {
		if !slices.Contains(r.Imports, imps[0]) || !slices.Contains(r.Imports, imps[1]) {
			continue
		}
		from := importerOf(r.File)
		reached := [2]bool{in.reaches(from, in.holder(dirs[0])), in.reaches(from, in.holder(dirs[1]))}
		if reached[0] == reached[1] {
			in.gap(kind, "%s: the row %q is from %s, which reaches %v of the two", what, r.Name, from, reached)
			return
		}
		for i, imp := range imps {
			got := r.Expected(imp)
			if reached[i] && len(got) > 0 || !reached[i] && !slices.Contains(got, orderPrefix+from) {
				in.gap(kind, "%s: the row %q expects %s for %s", what, r.Name, verdict(got), imp)
			}
		}
		return
	}
	in.gap(kind, "%s has no row that imports both packages", what)
}

// leftOutPair checks that the proof names, as what, a pair of paths it does not plant, with the
// reason.
func (in *proofInventory) leftOutPair(kind, what string) {
	if !slices.ContainsFunc(in.p.leftOut, func(l leftOut) bool { return l.What == what && l.Reason != "" }) {
		in.gap(kind, "%s is not planted, since a package is no target, and the proof does not name it", what)
	}
}

// nests: one row for each directory claim of a module under another module's claim.
func (in *proofInventory) nests() {
	for _, inner := range in.claims {
		if _, ok := tables.EnvoyRel(inner.Path); !ok || inner.Kind != tables.DirectoryClaim {
			continue
		}
		for _, outer := range in.claims {
			if outer.Module == inner.Module || !holds(outer, inner) {
				continue
			}
			what := fmt.Sprintf("the nest %s in %s", inner.Path, outer.Path)
			dirs := [2]string{inner.Path, outer.Path}
			if in.targets[inner.Path] && in.targets[outer.Path] {
				in.exactlyOne(kindNest, what, dirs)
			} else if in.others[inner.Path] || in.others[outer.Path] {
				in.leftOutPair(kindNest, what)
			}
		}
	}
}

// below: for each importable package below a module's directory claim, a row from a module whose
// closure does not hold its owner, refused by that module's order rule; where every module's closure
// holds the owner, a row from another module whose expected set is the test-support rule's refusal
// for test support and none otherwise, and for test support a row from a fixture of test support
// that passes.
func (in *proofInventory) below() {
	for _, dir := range slices.Sorted(maps.Keys(in.targets)) {
		owner := in.holder(dir)
		if _, claimed := in.dirClaims[dir]; owner == "" || claimed {
			continue
		}
		imp := in.own(dir)
		refusable := slices.ContainsFunc(in.p.modules(), func(m string) bool { return m != owner && !in.reaches(m, owner) })
		var ordinary, support bool
		for _, r := range in.rows(kindBelow) {
			from := importerOf(r.File)
			if !slices.Contains(r.Imports, imp) || from == owner {
				continue
			}
			got := r.Expected(imp)
			switch {
			case refusable && !in.reaches(from, owner) && slices.Contains(got, orderPrefix+from):
				ordinary = true
			case !refusable && tables.IsTestSupport(dir) && slices.Equal(got, []string{testSupportRule}):
				ordinary = true
			case !refusable && !tables.IsTestSupport(dir) && len(got) == 0:
				ordinary = true
			}
		}
		for _, r := range in.rows(kindBelowSupport) {
			if slices.Contains(r.Imports, imp) && tables.IsTestSupport(path.Dir(r.File)) && len(r.Expected(imp)) == 0 {
				support = true
			}
		}
		if !ordinary {
			in.gap(kindBelow, "%s, below a claim of %s, has no row from an ordinary importer with its expected set", dir, owner)
		}
		if !refusable && tables.IsTestSupport(dir) && !support {
			in.gap(kindBelowSupport, "%s, test support below a claim of %s, has no row from a fixture of test support that passes", dir, owner)
		}
	}
}

// starts: one row for each pair of claimed paths of two modules where one is the start of the
// other's text and is not above it.
func (in *proofInventory) starts() {
	for _, p := range in.claims {
		for _, q := range in.claims {
			_, pOK := tables.EnvoyRel(p.Path)
			_, qOK := tables.EnvoyRel(q.Path)
			if !pOK || !qOK || p.Kind != tables.DirectoryClaim || q.Kind != tables.DirectoryClaim || p.Module == q.Module || !claimStarts(p, q) {
				continue
			}
			what := fmt.Sprintf("the paths %s and %s", p.Path, q.Path)
			dirs := [2]string{p.Path, q.Path}
			if in.targets[p.Path] && in.targets[q.Path] {
				in.exactlyOne(kindStarts, what, dirs)
			} else {
				in.leftOutPair(kindStarts, what)
			}
		}
	}
}

// claimStarts says whether short's path is the start of long's text and is not above it.
func claimStarts(short, long tables.ModuleClaim) bool {
	return long.Path != short.Path && strings.HasPrefix(long.Path, short.Path) && !strings.HasPrefix(long.Path, short.Path+"/")
}

// fileClaims: one row for each claim of a non-test file of a module in a directory that another
// module or a shared note holds, and one for its sibling or its control, each with the expected set
// stated below; where every module lies inside the module's closure, which gives it no order rule,
// the claim is left out and named.
func (in *proofInventory) fileClaims() {
	for _, c := range in.claims {
		_, ok := tables.EnvoyRel(c.Path)
		if !ok || c.Kind != tables.FileClaim && c.Kind != tables.GlobClaim || !tables.IsNonTestGo(path.Base(c.Path)) || in.holder(path.Dir(c.Path)) == c.Module {
			continue
		}
		matches := func(file string) bool {
			if c.Kind == tables.FileClaim {
				return file == c.Path
			}
			ok, _ := path.Match(c.Path, file)
			return ok
		}
		if !slices.ContainsFunc(in.p.modules(), func(n string) bool { return n != c.Module && !in.reaches(c.Module, n) }) {
			in.leftOutPair(kindFileClaim, "the claim "+c.Path+" of "+c.Module)
			continue
		}
		var claimed *proofRow
		for _, r := range in.rows(kindFileClaim) {
			if matches(r.File) {
				claimed = r
			}
		}
		if claimed == nil {
			in.gap(kindFileClaim, "the claim %s of %s has no row", c.Path, c.Module)
			continue
		}
		var other *proofRow
		for _, r := range slices.Concat(in.rows(kindSibling), in.rows(kindControl)) {
			if slices.Equal(r.Imports, claimed.Imports) && !matches(r.File) && (r.Kind == kindControl || path.Dir(r.File) == path.Dir(claimed.File)) {
				other = r
			}
		}
		if other == nil {
			in.gap(kindSibling, "the claim %s of %s has no sibling's or control's row", c.Path, c.Module)
			continue
		}
		events := c.Path == tables.WireRoot+"/events/"+c.Module+".go"
		libScratch := in.own(scratchDir("lib"))
		owner := orderPrefix + c.Module
		for _, imp := range claimed.Imports {
			got, gotOther := claimed.Expected(imp), other.Expected(imp)
			var want, wantOther []string
			switch {
			case events && imp == libScratch:
				want, wantOther = []string{wireRule}, nil
			case events && strings.HasPrefix(imp, in.own(tables.WireRoot)+"/"):
				want, wantOther = nil, []string{orderPrefix + "lib"}
			case events:
				want, wantOther = []string{owner, wireRule}, []string{orderPrefix + "lib"}
			default:
				if !slices.Contains(got, owner) || slices.Contains(gotOther, owner) {
					in.gap(kindFileClaim, "the claim %s of %s: its import of %s expects %s in the claimed file and %s in %s; want %s's refusal in the claimed file alone",
						c.Path, c.Module, imp, verdict(got), verdict(gotOther), other.File, owner)
				}
				continue
			}
			if !slices.Equal(got, want) || !slices.Equal(gotOther, wantOther) {
				in.gap(kindFileClaim, "the events file %s: its import of %s expects %s, and %s in %s; want %s and %s",
					c.Path, imp, verdict(got), verdict(gotOther), other.File, verdict(want), verdict(wantOther))
			}
		}
	}
}

// fileOnly: the row of a module whose only source is a claimed file.
func (in *proofInventory) fileOnly() {
	for _, r := range in.rows(kindFileOnly) {
		if r.File == tables.WireRoot+"/events/"+fileOnlyModule+".go" && slices.ContainsFunc(r.Imports, func(imp string) bool {
			return slices.Contains(r.Expected(imp), orderPrefix+fileOnlyModule)
		}) {
			return
		}
	}
	in.gap(kindFileOnly, "no row plants %s/events/%s.go with a refusal by %s%s", tables.WireRoot, fileOnlyModule, orderPrefix, fileOnlyModule)
}

// named: each named row, with its literal in the row table and the expected set that
// namedProofRows and roleProofRows state: under the name and with the import that the row prefers
// where the path it prefers fills its role, and else as a row of its run and kind that its role
// fits; and the baseline row.
func (in *proofInventory) named() {
	byName := map[string]*proofRow{}
	for _, r := range in.p.rows() {
		byName[r.Name] = r
	}
	exact := namedProofRows(in.p.repo.modulePath)
	for _, n := range in.roleProofRows() {
		if n.preferred {
			exact = append(exact, n.namedProofRow)
		} else {
			in.roleRow(n)
		}
	}
	for _, n := range exact {
		r, ok := byName[n.name]
		switch {
		case !ok:
			in.gap("named row", "the named row %q is missing", n.name)
		case r.Want == nil:
			in.gap("named row", "the named row %q has no literal in the row table", n.name)
		case r.Run != n.run || !slices.Equal(r.Imports, []string{n.imp}):
			in.gap("named row", "the named row %q is in run %d with the imports %v, want run %d with %s", n.name, r.Run, r.Imports, n.run, n.imp)
		case !slices.Equal(r.Want[n.imp], n.refusedBy) || !slices.Equal(r.Expected(n.imp), n.refusedBy):
			in.gap("named row", "the named row %q has the literal %s and expects %s, want %s", n.name, verdict(r.Want[n.imp]), verdict(r.Expected(n.imp)), verdict(n.refusedBy))
		}
	}
	baseline := in.rows(kindBaseline)
	if len(baseline) == 0 {
		in.gap("named row", "the baseline row is missing")
	}
	for _, r := range baseline {
		var dropped, refused bool
		for _, imp := range r.Imports {
			if len(r.Dropped[imp]) > 0 && len(r.Expected(imp)) == 0 {
				dropped = true
			}
			if len(r.Expected(imp)) > 0 {
				refused = true
			}
		}
		if r.Want == nil || !dropped || !refused {
			in.gap("named row", "the baseline row %q: want a literal, the line's import dropped by its exclusion and another import refused", r.Name)
		}
	}
}

// roleRow checks a named row whose preferred path no longer fills its role: a row of its run and
// kind that its role fits has the literal and the expected set that the named row states.
func (in *proofInventory) roleRow(n roleProofRow) {
	var fitting []string
	for _, r := range in.p.rows() {
		if r.Run != n.run || r.Kind != n.kind || len(r.Imports) != 1 || !n.fits(r) {
			continue
		}
		imp := r.Imports[0]
		if r.Want != nil && slices.Equal(r.Want[imp], n.refusedBy) && slices.Equal(r.Expected(imp), n.refusedBy) {
			return
		}
		fitting = append(fitting, fmt.Sprintf("%q, with the literal %s, expects %s", r.Name, verdict(r.Want[imp]), verdict(r.Expected(imp))))
	}
	if len(fitting) == 0 {
		fitting = append(fitting, "none")
	}
	in.gap("named row", "the named row %q, whose preferred path no longer fills its role, has no row of run %d of the kind %s that fills the role with the literal %s and expects it; the rows that fill it: %s",
		n.name, n.run, n.kind, verdict(n.refusedBy), strings.Join(fitting, "; "))
}

// ruleKind gives the kind of a rule's name.
func ruleKind(name string) string {
	for _, prefix := range []string{orderPrefix, usecasePrefix, contractPrefix} {
		if strings.HasPrefix(name, prefix) {
			return prefix + "<name>"
		}
	}
	return name
}

// appliesTo gives the rules that the policy puts over a file, so a row whose import such a rule
// does not refuse is a passing row of that rule's kind.
func appliesTo(pol *policy, file string) []string {
	owner, err := pol.fileModule(file)
	if err != nil || owner == "" {
		return nil
	}
	dir := path.Dir(file)
	var rules []string
	if pol.contractModule(dir) == owner {
		rules = append(rules, contractPrefix+owner)
	} else {
		rules = append(rules, orderPrefix+owner)
		if owner == "lib" {
			rules = append(rules, libEnvoyRule)
		}
	}
	if op := pol.usecase(dir); op != "" {
		rules = append(rules, usecasePrefix+op)
	}
	if pol.inWireRule(file) {
		rules = append(rules, wireRule)
	}
	rules = append(rules, cipherRule)
	if !tables.IsTestSupport(dir) {
		rules = append(rules, testSupportRule)
	}
	return rules
}

// rules: each name of Rules over each run's tree has a row whose expected set holds its refusal,
// as coverage holds; and each kind of rule has a passing row.
func (in *proofInventory) rules(t *testing.T) {
	t.Helper()
	kinds := map[string]bool{}
	passing := map[string]bool{}
	for _, run := range in.p.runs {
		for _, name := range run.Rules {
			kinds[ruleKind(name)] = true
		}
		fsys := os.DirFS(run.Root)
		set, err := tables.ReadModules(fsys)
		if err != nil {
			t.Fatal(err)
		}
		pol, err := newPolicy(set, fsys, in.p.repo.modulePath)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range run.Rows {
			over := appliesTo(pol, r.File)
			for _, imp := range r.Imports {
				for _, rule := range over {
					if slices.Contains(run.Rules, rule) && !slices.Contains(r.Expected(imp), rule) {
						passing[ruleKind(rule)] = true
					}
				}
			}
		}
	}
	for _, problem := range in.p.coverage() {
		in.gap("rule with no refused row", "%s", problem)
	}
	for _, kind := range []string{orderPrefix + "<name>", libEnvoyRule, wireRule, cipherRule, testSupportRule, usecasePrefix + "<name>", contractPrefix + "<name>"} {
		if !kinds[kind] {
			in.gap("kind of rule with no refused row", "no run's Rules names a rule of the kind %s", kind)
		} else if !passing[kind] {
			in.gap("kind of rule with no passing row", "no row passes an import under a rule of the kind %s", kind)
		}
	}
}

// ruleNames gives the names of Rules over either run's tree, sorted.
func (in *proofInventory) ruleNames() []string {
	var names []string
	for _, run := range in.p.runs {
		names = append(names, run.Rules...)
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// ruleFiles: for each use-case rule and each contract rule of Rules over a run's tree, the row of
// its own file, zz_pgx.go or zz_http.go, whose expected set is that rule alone.
func (in *proofInventory) ruleFiles() {
	for _, run := range in.p.runs {
		for _, name := range run.Rules {
			kind, file, imp := "", "", ""
			switch {
			case strings.HasPrefix(name, usecasePrefix):
				kind, file, imp = kindUsecasePgx, "zz_pgx.go", "github.com/jackc/pgx/v5"
			case strings.HasPrefix(name, contractPrefix):
				kind, file, imp = kindContractHTTP, "zz_http.go", "net/http"
			default:
				continue
			}
			if !slices.ContainsFunc(run.Rows, func(r *proofRow) bool {
				return r.Kind == kind && path.Base(r.File) == file && slices.Equal(r.Expected(imp), []string{name})
			}) {
				in.gap(kind, "run %d: the rule %s has no row of its %s with its refusal alone", run.Number, name, file)
			}
		}
	}
}

// runsOfRows: each row is in the run that runOfKind gives its kind.
func (in *proofInventory) runsOfRows() {
	for _, r := range in.p.rows() {
		if want, ok := runOfKind[r.Kind]; ok && r.Run != want {
			in.gap("run", "the row %q, of the kind %s, is in run %d, want run %d", r.Name, r.Kind, r.Run, want)
		}
	}
}

// importable: each import of this Go module that a row plants is a package that Go can import in
// the row's tree.
func (in *proofInventory) importable() {
	for _, run := range in.p.runs {
		fsys := os.DirFS(run.Root)
		for _, r := range run.Rows {
			for _, imp := range r.Imports {
				dir, own := in.packageDir(imp)
				if !own {
					continue
				}
				if name, err := dirPackage(fsys, dir); err != nil || name == "" || name == "main" {
					in.gap("target", "run %d: the row %q imports %s, which holds no package that Go can import in the tree", run.Number, r.Name, imp)
				}
			}
		}
	}
}

// leftOutNamed: each walked package that a module holds and Go cannot import is named with its
// reason.
func (in *proofInventory) leftOutNamed() {
	for _, dir := range slices.Sorted(maps.Keys(in.others)) {
		if in.holder(dir) == "" {
			continue
		}
		if !slices.ContainsFunc(in.p.leftOut, func(l leftOut) bool { return l.What == dir && l.Reason != "" }) {
			in.gap("left out", "%s, which Go cannot import, is not named with its reason", dir)
		}
	}
}

// runOneFixtures: no fixture package of run 1 is in a directory that a real claim holds, and no
// scratch claim's last element ends in test.
func (in *proofInventory) runOneFixtures() {
	for file := range in.p.runs[0].Writes {
		switch path.Base(file) {
		case "zz_prove.go", "zz_pgx.go", "zz_http.go":
			continue // A file added to an existing package, which adds no entry.
		}
		if owner := in.holder(path.Dir(file)); owner != "" || !strings.HasPrefix(file, scratchRoot+"/") {
			in.gap("run 1 fixture", "run 1 writes %s, in a directory that a real claim holds (%q) or outside the scratch claims", file, owner)
		}
	}
	for _, run := range in.p.runs {
		for name, text := range run.Notes {
			for _, c := range noteClaims(text) {
				if strings.HasSuffix(path.Base(c), "test") {
					in.gap("run 1 fixture", "run %d's scratch note %s claims %s, whose last element ends in test", run.Number, name, c)
				}
			}
		}
	}
}

// report fails the test on each gap and names the count of each kind.
func (in *proofInventory) report(t *testing.T) {
	t.Helper()
	counts := map[string]int{}
	for _, g := range in.gaps {
		t.Errorf("%s: %s", g.kind, g.text)
		counts[g.kind]++
	}
	if len(in.gaps) > 0 {
		var kinds []string
		for _, kind := range slices.Sorted(maps.Keys(counts)) {
			kinds = append(kinds, fmt.Sprintf("%s %d", kind, counts[kind]))
		}
		t.Errorf("the proof's rows have %d gaps: %s", len(in.gaps), strings.Join(kinds, ", "))
	}
}

// gapsOf gives the texts of the gaps of a kind.
func (in *proofInventory) gapsOf(kind string) []string {
	var texts []string
	for _, g := range in.gaps {
		if g.kind == kind {
			texts = append(texts, g.text)
		}
	}
	return texts
}

// withRows gives a copy of the proof whose runs hold only the rows that keep returns true for.
func withRows(p *proof, keep func(*proofRow) bool) *proof {
	copied := *p
	for i, run := range p.runs {
		r := *run
		r.Rows = slices.DeleteFunc(slices.Clone(run.Rows), func(row *proofRow) bool { return !keep(row) })
		copied.runs[i] = &r
	}
	return &copied
}

// requireNamedGaps holds that named names a gap where the proof leaves out any one row that has a
// literal, but the baseline row, and where such a row's literal or its expected set differs.
func requireNamedGaps(t *testing.T, in *proofInventory) {
	t.Helper()
	another := func(rules []string) []string {
		if len(rules) > 0 {
			return nil
		}
		return []string{"zz-another-rule"}
	}
	for _, r := range in.p.rows() {
		if r.Want == nil || r.Kind == kindBaseline {
			continue
		}
		imp := r.Imports[0]
		literal, expected := *r, *r
		literal.Want = map[string][]string{imp: another(r.Want[imp])}
		expected.Refused, expected.Dropped = map[string][]string{imp: another(r.Expected(imp))}, nil
		for _, edit := range []struct {
			what string
			row  *proofRow // nil for none
		}{{"left out", nil}, {"with another literal", &literal}, {"with another expected set", &expected}} {
			check := *in
			check.gaps = nil
			check.p = withRows(in.p, func(row *proofRow) bool { return row != r })
			if edit.row != nil {
				check.p.runs[r.Run-1].Rows = append(check.p.runs[r.Run-1].Rows, edit.row)
			}
			check.named()
			if len(check.gapsOf("named row")) == 0 {
				t.Errorf("with the row %q %s, the inventory names no gap of a named row", r.Name, edit.what)
			}
		}
	}
}

// proofRepo writes a fixture repository for the proof, with git's repository in its root so that
// prove lists the tracked files, and returns its root.
func proofRepo(t *testing.T, modules map[string]*moduleSpec, files map[string]string) string {
	t.Helper()
	root := writeRepo(t, moduleRepo(modules, files))
	gitIn(t, root, "init", "-q")
	return root
}

// mustProve plants the proof of the repository at root in a directory of the test's.
func mustProve(t *testing.T, root string) *proof {
	t.Helper()
	repo, err := findRepository(filepath.Join(root, tables.EnvoyTree))
	if err != nil {
		t.Fatal(err)
	}
	p, err := makeProof(repo, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// recheck reads a run's tree again, as prove does after it plants it, and returns the problems.
func recheck(t *testing.T, p *proof, run int) []string {
	t.Helper()
	problems, err := p.check(p.runs[run-1])
	if err != nil {
		t.Fatal(err)
	}
	return problems
}

// mustLoad runs the load check of a run's tree, as prove does before the lint, and returns its
// problems.
func mustLoad(t *testing.T, p *proof, run int) []string {
	t.Helper()
	problems, err := p.loadCheck(p.runs[run-1])
	if err != nil {
		t.Fatal(err)
	}
	return problems
}

// holding gives the lines of lines that hold each of parts.
func holding(lines []string, parts ...string) []string {
	return slices.DeleteFunc(slices.Clone(lines), func(line string) bool {
		return slices.ContainsFunc(parts, func(part string) bool { return !strings.Contains(line, part) })
	})
}

func rowNamed(p *proof, name string) *proofRow {
	for _, r := range p.rows() {
		if r.Name == name {
			return r
		}
	}
	return nil
}

// requireNamedRow holds that p's named row from who to the package rel under internal/dispatch is
// a row of kind that imports that package, whose literal and expected set are refusedBy.
func requireNamedRow(t *testing.T, p *proof, kind, who, rel string, refusedBy []string) {
	t.Helper()
	name, imp := who+" to internal/dispatch/"+rel, fixtureMod+"/internal/dispatch/"+rel
	r := rowNamed(p, name)
	if r == nil || r.Kind != kind || !slices.Equal(r.Imports, []string{imp}) {
		t.Errorf("the named row %q is %+v; want a row of the kind %q that imports %s", name, r, kind, imp)
		return
	}
	if !slices.Equal(r.Want[imp], refusedBy) || !slices.Equal(r.Expected(imp), refusedBy) {
		t.Errorf("the named row %q has the literal %s and expects %s; want %s", name, verdict(r.Want[imp]), verdict(r.Expected(imp)), verdict(refusedBy))
	}
}

// editTree rewrites one file of a run's tree.
func editTree(t *testing.T, p *proof, run int, name string, edit func(string) string) (restore func()) {
	t.Helper()
	file := filepath.Join(p.runs[run-1].Root, filepath.FromSlash(name))
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte(edit(string(data))), 0o644); err != nil {
		t.Fatal(err)
	}
	return func() {
		if err := os.WriteFile(file, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// editTreeSections rewrites the generated sections of a run's lint file.
func editTreeSections(t *testing.T, p *proof, run int, edit func([]rule, []exclusion) ([]rule, []exclusion)) (restore func()) {
	t.Helper()
	return editTree(t, p, run, tables.EnvoyTree+"/"+lintFile, func(text string) string {
		read, err := readSections(lintFile, []byte(text))
		if err != nil {
			t.Fatal(err)
		}
		rules, exclusions := edit(read.rules, read.exclusions)
		data, err := fillSections(lintFile, []byte(text), rules, exclusions)
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	})
}

// proofModules are the module notes of the proof's fixtures: an order with lib, a platform, a
// domain module with its family and events file, a module that owns a file of a shared directory,
// and app and loadtest.
func proofModules() map[string]*moduleSpec {
	return map[string]*moduleSpec{
		"lib":      {nil, []string{claimPath("text"), tables.WireRoot, tables.WireRoot + "/events"}},
		"platform": {[]string{"dispatch-lib"}, []string{claimPath("outbox")}},
		"projects": {[]string{"dispatch-lib", "dispatch-platform"}, []string{claimPath("access"), tables.WireRoot + "/projects", tables.WireRoot + "/events/projects.go"}},
		"asks":     {[]string{"dispatch-lib", "dispatch-platform", "dispatch-projects"}, []string{claimPath("asks"), tables.WireRoot + "/asks", tables.WireRoot + "/events/asks.go"}},
		"deploys":  {[]string{"dispatch-lib"}, []string{tables.EnvoyTree + "/internal/cistore/reader.go"}},
		"app":      {[]string{"dispatch-lib", "dispatch-platform", "dispatch-projects", "dispatch-asks", "dispatch-deploys"}, []string{claimPath("app"), tables.EnvoyTree + "/cmd/dispatch"}},
		"loadtest": {[]string{"dispatch-lib"}, []string{tables.EnvoyTree + "/loadtest"}},
	}
}

func proofFiles() map[string]string {
	return map[string]string{
		claimPath("text/text.go"):                         "package text\n",
		claimPath("outbox/outbox.go"):                     "package outbox\n",
		claimPath("access/access.go"):                     "package access\n",
		claimPath("asks/asks.go"):                         "package asks\n",
		claimPath("app/app.go"):                           "package app\n",
		tables.EnvoyTree + "/cmd/dispatch/main.go":        "package main\n",
		tables.EnvoyTree + "/loadtest/loadtest.go":        "package loadtest\n",
		tables.EnvoyTree + "/internal/cistore/reader.go":  "package cistore\n",
		tables.EnvoyTree + "/internal/cistore/cistore.go": "package cistore\n",
	}
}

func TestTheProofRowsCoverEveryPairAndEveryFixedRule(t *testing.T) {
	t.Parallel()

	t.Run("the real notes", func(t *testing.T) {
		t.Parallel()
		repo, err := findRepository(realEnvoy)
		if err != nil {
			t.Fatal(err)
		}
		p, err := makeProof(repo, t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		for _, problem := range p.problems {
			t.Errorf("prove: %s", problem)
		}
		var table strings.Builder
		p.print(&table)
		for _, line := range strings.Split(strings.TrimSpace(table.String()), "\n") {
			if !strings.HasPrefix(line, "run ") {
				t.Log(line)
			}
		}
		in := newProofInventory(t, p)
		in.all(t)
		in.report(t)
		requireNamedGaps(t, in)

		for _, name := range []string{contractPrefix + "api", contractPrefix + "asks", contractPrefix + "documents"} {
			if !slices.Contains(p.runs[1].Rules, name) {
				t.Errorf("Rules over run 2's tree = %v, want %s, a scratch contract's rule", p.runs[1].Rules, name)
			}
			if !slices.ContainsFunc(p.runs[1].Rows, func(r *proofRow) bool {
				return slices.ContainsFunc(r.Imports, func(imp string) bool { return slices.Contains(r.Expected(imp), name) })
			}) {
				t.Errorf("no row of run 2 holds a refusal by %s", name)
			}
		}

		t.Run("weborigin dropped from dispatch-lib", func(t *testing.T) {
			restore := editTree(t, p, 1, tables.ArchitectureDir+"/dispatch-lib.md", func(text string) string {
				return strings.Replace(text, "depends_on: [clock, weborigin]", "depends_on: [clock]", 1)
			})
			problems := recheck(t, p, 1)
			restore()
			recheck(t, p, 1)
			if got := holding(problems, `"lib to internal/weborigin"`, "and the row's literal is a pass"); len(got) != 1 {
				t.Errorf("with weborigin dropped from dispatch-lib's depends_on, prove's problems are %q; want the row lib to internal/weborigin named, whose literal is a pass", problems)
			}
		})

		t.Run("one contract's rule removed from write's output", func(t *testing.T) {
			restore := editTreeSections(t, p, 2, func(rules []rule, exclusions []exclusion) ([]rule, []exclusion) {
				return slices.DeleteFunc(rules, func(r rule) bool { return r.Name == contractPrefix+"asks" }), exclusions
			})
			problems := recheck(t, p, 2)
			restore()
			recheck(t, p, 2)
			if got := holding(problems, "Rules names the rule "+contractPrefix+"asks", "write made no such rule"); len(got) != 1 {
				t.Errorf("with %sasks removed from run 2's lint file, prove's problems are %q; want that rule named", contractPrefix, problems)
			}
		})

		t.Run("no zz_pgx.go in the use cases", func(t *testing.T) {
			without := newProofInventory(t, withRows(p, func(r *proofRow) bool { return r.Kind != kindUsecasePgx }))
			without.ruleFiles()
			var usecases []string
			for _, name := range without.ruleNames() {
				if strings.HasPrefix(name, usecasePrefix) {
					usecases = append(usecases, name)
				}
			}
			if len(usecases) < 4 {
				t.Errorf("Rules over the runs' trees name the use cases %v; want the scratch ones, zzalpha, zzbeta and zzgroup-zzop among them", usecases)
			}
			for _, name := range usecases {
				if len(holding(without.gapsOf(kindUsecasePgx), name+" has no row")) == 0 {
					t.Errorf("with no zz_pgx.go, the inventory does not name %s: %q", name, without.gapsOf(kindUsecasePgx))
				}
			}
		})

		t.Run("one contract's zz_http.go left out", func(t *testing.T) {
			without := newProofInventory(t, withRows(p, func(r *proofRow) bool {
				return r.Kind != kindContractHTTP || !strings.HasSuffix(r.Name, contractPrefix+"asks")
			}))
			without.ruleFiles()
			if got := without.gapsOf(kindContractHTTP); len(got) != 1 || !strings.Contains(got[0], contractPrefix+"asks has no row") {
				t.Errorf("with asks' contract's zz_http.go left out, the inventory names %q; want %sasks alone", got, contractPrefix)
			}
		})
	})

	t.Run("a fixture note set with one more module, nest and file claim", func(t *testing.T) {
		t.Parallel()
		count := func(p *proof, kind string) int {
			return len(slices.DeleteFunc(p.rows(), func(r *proofRow) bool { return r.Kind != kind }))
		}
		base := mustProve(t, proofRepo(t, proofModules(), proofFiles()))
		modules, files := proofModules(), proofFiles()
		modules["zeta"] = &moduleSpec{[]string{"dispatch-lib"}, []string{claimPath("zeta"), claimPath("asks/zetanest"), tables.EnvoyTree + "/internal/cistore/zeta.go"}}
		files[claimPath("zeta/zeta.go")] = "package zeta\n"
		files[claimPath("asks/zetanest/nest.go")] = "package zetanest\n"
		files[tables.EnvoyTree+"/internal/cistore/zeta.go"] = "package cistore\n"
		grown := mustProve(t, proofRepo(t, modules, files))
		n := len(base.modules())
		for _, kind := range []struct {
			kind string
			more int
		}{{kindPair, 2 * n}, {kindNest, 1}, {kindFileClaim, 1}, {kindSibling, 1}} {
			if got, want := count(grown, kind.kind), count(base, kind.kind)+kind.more; got != want {
				t.Errorf("one more module, nest and file claim: %d rows of the kind %s, want %d", got, kind.kind, want)
			}
		}
	})

	t.Run("a fixture of each shape", func(t *testing.T) {
		t.Parallel()
		modules, files := proofModules(), proofFiles()
		modules["app"].claims = append(modules["app"].claims, tables.EnvoyTree+"/internal/sharedpiece/part.go")
		modules["deploys"].claims = append(modules["deploys"].claims, tables.EnvoyTree+"/internal/sharedwin/part_windows.go")
		modules["asks"].claims = append(modules["asks"].claims, tables.EnvoyTree+"/internal/globpiece/*.go")
		modules["usecases"] = &moduleSpec{[]string{"dispatch-lib", "dispatch-platform", "dispatch-projects", "dispatch-asks", "dispatch-deploys"}, []string{claimPath("usecases")}}
		for name, text := range map[string]string{
			tables.EnvoyTree + "/internal/sharedpiece/part.go":       "//go:build feature && !feature\n\npackage sharedpiece\n",
			tables.EnvoyTree + "/internal/sharedpiece/shared.go":     "package sharedpiece\n",
			tables.EnvoyTree + "/internal/sharedwin/part_windows.go": "package sharedwin\n",
			tables.EnvoyTree + "/internal/sharedwin/shared.go":       "package sharedwin\n",
			tables.EnvoyTree + "/internal/globpiece/a.go":            "package globpiece\n",
			claimPath("asks/child/only.go"):                          "//go:build ignore\n\npackage child\n",
			claimPath("usecases/ua/ua.go"):                           "package ua\n",
			claimPath("usecases/ub/ub.go"):                           "package ub\n",
			claimPath("outbox/contract/contract.go"):                 "package contract\n",
			claimPath("access/contract/contract.go"):                 "package contract\n",
			fixtureBase:                                              "internal/cistore internal/dispatch/asks dispatch-module-order-deploys INFRA-1\n",
		} {
			files[name] = text
		}
		p := mustProve(t, proofRepo(t, modules, files))
		own := func(dir string) string { rel, _ := tables.EnvoyRel(dir); return fixtureMod + "/" + rel }
		treeText := func(run int, name string) string {
			data, err := os.ReadFile(filepath.Join(p.runs[run-1].Root, filepath.FromSlash(name)))
			if err != nil {
				t.Fatal(err)
			}
			return string(data)
		}
		// The load check of each run, as prove runs it before the lint: go list over each build
		// context of the run's rows in its tree.
		load := [2][]string{mustLoad(t, p, 1), mustLoad(t, p, 2)}

		t.Run("a glob claim whose every name matches", func(t *testing.T) {
			claimed, control := fileClaimRows(t, p, tables.EnvoyTree+"/internal/globpiece/zzclaimed.go")
			if ok, _ := path.Match(tables.EnvoyTree+"/internal/globpiece/*.go", claimed.File); !ok {
				t.Errorf("the glob claim's planted file is %s, which the glob does not match", claimed.File)
			}
			if control.Kind != kindControl || path.Dir(path.Dir(control.File)) != tables.EnvoyTree+"/internal/globpiece" {
				t.Errorf("the glob claim's other row is %q, a %s in %s; want a control in a directory below the claim's", control.Name, control.Kind, control.File)
			}
			imp := claimed.Imports[0]
			if got, ctrl := claimed.Expected(imp), control.Expected(imp); !slices.Equal(got, []string{orderPrefix + "asks"}) || len(ctrl) > 0 {
				t.Errorf("the glob claim's import of %s expects %s, and in its control %s; want asks' order rule and a pass", imp, verdict(got), verdict(ctrl))
			}
		})

		t.Run("an app-owned file claim beside a shared sibling, with a build line", func(t *testing.T) {
			file := tables.EnvoyTree + "/internal/sharedpiece/part.go"
			claimed, sibling := fileClaimRows(t, p, file)
			target := own(scratchDir("loadtest"))
			if !slices.Equal(claimed.Imports, []string{target}) {
				t.Errorf("the app-owned claim's row imports %v, want loadtest's scratch package %s", claimed.Imports, target)
			}
			if got, side := claimed.Expected(target), sibling.Expected(target); !slices.Equal(got, []string{orderPrefix + "app"}) || len(side) > 0 || sibling.Kind != kindSibling {
				t.Errorf("the claimed file expects %s and its %s %s expects %s; want %sapp's refusal and none", verdict(got), sibling.Kind, sibling.File, verdict(side), orderPrefix)
			}
			if text := treeText(2, file); strings.Contains(text, "go:build") || !strings.Contains(text, target) {
				t.Errorf("run 2 writes %s as %q; want it anew with no build line and the planted import", file, text)
			}
			if got := holding(load[1], `"`+claimed.Name+`"`); len(got) > 0 {
				t.Errorf("the load check of run 2 names the row of %s, which prove writes with no build line: %q", file, got)
			}
		})

		t.Run("a claim of part_windows.go beside shared.go", func(t *testing.T) {
			claimed, _ := fileClaimRows(t, p, tables.EnvoyTree+"/internal/sharedwin/part_windows.go")
			imp := claimed.Imports[0]
			if claimed.GOOS != "windows" || claimed.GOARCH != "" || !slices.Equal(claimed.Expected(imp), []string{orderPrefix + "deploys"}) {
				t.Errorf("the row of part_windows.go has the context %q and expects %s; want GOOS=windows and %sdeploys", claimed.context(), verdict(claimed.Expected(imp)), orderPrefix)
			}
			if got := holding(load[1], `"`+claimed.Name+`"`); len(got) > 0 {
				t.Errorf("the load check of run 2, which reads the row under GOOS=windows, names it: %q", got)
			}
			problems, err := p.loadContext(p.runs[1], "linux", "", []*proofRow{claimed})
			if err != nil {
				t.Fatal(err)
			}
			if got := holding(problems, `"`+claimed.Name+`"`, "the build under GOOS=linux leaves out "+claimed.File); len(got) != 1 || len(problems) != 1 {
				t.Errorf("the load check of the row under GOOS=linux names %q; want %s named as a file the build leaves out", problems, claimed.File)
			}
		})

		t.Run("a target whose every file a build line leaves out", func(t *testing.T) {
			child := claimPath("asks/child")
			w, ok := p.runs[0].Writes[child+"/zz_prove.go"]
			if !ok || w.Package != "child" || len(w.Imports) > 0 {
				t.Fatalf("run 1 writes %+v at %s/zz_prove.go; want a file of package child with no import", w, child)
			}
			var r *proofRow
			for _, row := range p.runs[0].Rows {
				if slices.Contains(row.Imports, own(child)) {
					r = row
				}
			}
			if r == nil {
				t.Fatalf("no row of run 1 imports %s", child)
			}
			if text := treeText(1, child+"/zz_prove.go"); strings.Contains(text, "go:build") || !strings.HasPrefix(text, "package child\n") {
				t.Errorf("run 1 writes %s/zz_prove.go as %q; want its package clause and no build line", child, text)
			}
			if got := holding(load[0], `"`+r.Name+`"`); len(got) > 0 {
				t.Errorf("with zz_prove.go in %s, the load check of run 1 names the row that imports it: %q", child, got)
			}
			file := filepath.Join(p.runs[0].Root, filepath.FromSlash(child+"/zz_prove.go"))
			data, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(file); err != nil {
				t.Fatal(err)
			}
			problems := mustLoad(t, p, 1)
			if err := os.WriteFile(file, data, 0o644); err != nil {
				t.Fatal(err)
			}
			if got := holding(problems, `the row "`+r.Name+`": its import of `+own(child)+" does not load", "build constraints exclude all Go files"); len(got) != 1 {
				t.Errorf("with no zz_prove.go in %s, the load check of run 1 names %q; want the row %q named by its import", child, problems, r.Name)
			}
		})

		t.Run("a file-owned baseline line", func(t *testing.T) {
			const line = "internal/cistore internal/dispatch/asks dispatch-module-order-deploys INFRA-1"
			r := rowNamed(p, "the baseline line "+line)
			if r == nil || r.File != tables.EnvoyTree+"/internal/cistore/reader.go" {
				t.Fatalf("the baseline row is %+v; want one that plants %s's imports in reader.go", r, line)
			}
			asks := own(claimPath("asks"))
			if len(r.Dropped[asks]) != 1 || len(r.Expected(asks)) > 0 || len(holding(p.problems, line)) > 0 {
				t.Errorf("the baseline row's import of %s: dropped by %v, expects %s, problems %q; want it dropped by its exclusion, which the tree holds",
					asks, r.Dropped[asks], verdict(r.Expected(asks)), holding(p.problems, line))
			}
			restore := editTreeSections(t, p, 2, func(rules []rule, _ []exclusion) ([]rule, []exclusion) { return rules, nil })
			problems := recheck(t, p, 2)
			restore()
			recheck(t, p, 2)
			if got := holding(problems, `"the baseline line `+line+`"`, "no exclusion"); len(got) != 1 {
				t.Errorf("with the tree's exclusions removed, prove's problems are %q; want the baseline row named", problems)
			}
		})

		t.Run("events/asks.go, which two rows write", func(t *testing.T) {
			file := tables.WireRoot + "/events/asks.go"
			w := p.runs[1].Writes[file]
			if w == nil {
				t.Fatalf("run 2 does not write %s", file)
			}
			var kinds, union []string
			for _, r := range w.Rows {
				kinds = append(kinds, r.Kind)
				union = append(union, r.Imports...)
			}
			slices.Sort(union)
			if !slices.Contains(kinds, kindEvents) || !slices.Contains(kinds, kindFileClaim) || !slices.Equal(w.Imports, slices.Compact(union)) {
				t.Fatalf("run 2 writes %s once for the rows of the kinds %v with the imports %v; want the events rows and the file-claim row, with the union %v", file, kinds, w.Imports, union)
			}
			for _, tc := range []struct{ imp, row, notRow string }{
				{"github.com/jackc/pgx/v5", "events/asks.go to github.com/jackc/pgx/v5", "file claim " + file + " of asks"},
				{own(scratchDir("lib")), "file claim " + file + " of asks", "events/asks.go to github.com/jackc/pgx/v5"},
			} {
				restore := editTree(t, p, 2, file, func(text string) string { return strings.Replace(text, fmt.Sprintf("\t_ %q\n", tc.imp), "", 1) })
				problems := recheck(t, p, 2)
				restore()
				recheck(t, p, 2)
				if len(holding(problems, `"`+tc.row+`"`, "does not import "+tc.imp)) != 1 || len(holding(problems, `"`+tc.notRow+`"`)) > 0 {
					t.Errorf("with %s's import of %s removed, prove's problems are %q; want the row %q named and not %q", file, tc.imp, problems, tc.row, tc.notRow)
				}
			}
		})

		t.Run("two use cases and two contract packages", func(t *testing.T) {
			names := func(gaps []string, rule string) bool {
				return slices.Contains(gaps, "no row's expected set holds a refusal by the rule "+rule+", which Rules names")
			}
			whole := p.coverage()
			for _, pair := range [][2]string{{usecasePrefix + "ua", usecasePrefix + "ub"}, {contractPrefix + "platform", contractPrefix + "projects"}} {
				if names(whole, pair[0]) || names(whole, pair[1]) {
					t.Errorf("the whole row set leaves %s or %s with no refused row: %q", pair[0], pair[1], whole)
				}
				got := withRows(p, func(r *proofRow) bool {
					return !slices.ContainsFunc(r.Imports, func(imp string) bool { return slices.Contains(r.Expected(imp), pair[0]) })
				}).coverage()
				if !names(got, pair[0]) || names(got, pair[1]) {
					t.Errorf("with the refusals of %s left out, coverage names %q; want %s and not %s, which still has its row", pair[0], got, pair[0], pair[1])
				}
			}
		})
	})

	baselineProof := func(t *testing.T, baseline string) *proof {
		t.Helper()
		files := proofFiles()
		files[fixtureBase] = baseline
		return mustProve(t, proofRepo(t, proofModules(), files))
	}
	const gone = "internal/dispatch/asks internal/dispatch/gone dispatch-module-order-asks INFRA-1"

	t.Run("a baseline whose first line names a directory with no package", func(t *testing.T) {
		t.Parallel()
		const next = "internal/dispatch/text internal/dispatch/asks dispatch-module-order-lib INFRA-2"
		p := baselineProof(t, gone+"\n"+next+"\n")
		var names []string
		for _, r := range p.rows() {
			if r.Kind == kindBaseline {
				names = append(names, r.Name)
			}
		}
		if !slices.Equal(names, []string{"the baseline line " + next}) || p.runs[1].BaselineLine != "" {
			t.Errorf("the baseline rows are %q, with the scratch line %q; want the row of %s alone", names, p.runs[1].BaselineLine, next)
		}
	})

	t.Run("a baseline whose every line names a directory with no package", func(t *testing.T) {
		t.Parallel()
		p := baselineProof(t, gone+"\n")
		run := p.runs[1]
		var r *proofRow
		for _, row := range run.Rows {
			if row.Kind == kindBaseline {
				r = row
			}
		}
		if run.BaselineLine == "" || r == nil || !strings.Contains(r.Name, run.BaselineLine) {
			t.Fatalf("the scratch line is %q and the baseline row %+v; want the row of a scratch line", run.BaselineLine, r)
		}
		data, err := os.ReadFile(filepath.Join(run.Root, tables.EnvoyTree, filepath.FromSlash(baselineFile)))
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Contains(strings.Split(string(data), "\n"), run.BaselineLine) {
			t.Errorf("run 2's baseline is %q; want it to hold the scratch line %s", data, run.BaselineLine)
		}
		lint, err := os.ReadFile(filepath.Join(run.Root, tables.EnvoyTree, lintFile))
		if err != nil {
			t.Fatal(err)
		}
		sections, err := readSections(lintFile, lint)
		if err != nil {
			t.Fatal(err)
		}
		importer := strings.Fields(run.BaselineLine)[0]
		if !slices.ContainsFunc(sections.exclusions, func(e exclusion) bool { return regexp.MustCompile(e.Path).MatchString(importer + "/zz_baseline.go") }) {
			t.Errorf("run 2's exclusions %v hold none of the scratch line's importer %s", sections.exclusions, importer)
		}
		for _, imp := range r.Imports {
			if len(r.Dropped[imp]) == 0 && len(r.Expected(imp)) == 0 {
				t.Errorf("the scratch line's row passes %s with no exclusion dropping it", imp)
			}
		}
	})
}

// TestARoleRowTakesOnlyTheModulesItNames proves the fixture of row 24 of
// TestARenameMapsSectionPassesCheck with one more package, which projects claims inside api's
// directory. identity's two nest rows stand for a package that platform claims inside a directory
// that api claims; identity reaches projects and not api, as it reaches platform and not api, so a
// search for any nest that identity's literals hold for would take projects' package. graph's below
// row and the test support rows of asks likewise take only a package of the module they name.
func TestARoleRowTakesOnlyTheModulesItNames(t *testing.T) {
	t.Parallel()
	own := fixtureMod + "/internal/dispatch/"
	// prove plants the proof of that fixture, with edit applied to its notes and files.
	prove := func(t *testing.T, edit func(modules map[string]*moduleSpec, files map[string]string)) *proof {
		t.Helper()
		modules, files := namedRowModules(), namedRowFiles()
		modules["projects"].claims = append(modules["projects"].claims, claimPath("api/zzprojects"))
		files[claimPath("api/zzprojects/zzprojects.go")] = "package zzprojects\n"
		edit(modules, files)
		root := proofRepo(t, modules, files)
		mustWrite(t, root)
		return mustProve(t, root)
	}

	t.Run("a nest of other modules is not taken", func(t *testing.T) {
		t.Parallel()
		// platform's package of api's directory moves to a directory of platform's own.
		p := prove(t, func(modules map[string]*moduleSpec, files map[string]string) {
			claims := modules["platform"].claims
			claims[slices.Index(claims, claimPath("api/apicode"))] = claimPath("platform/apicode")
			delete(files, claimPath("api/apicode/apicode.go"))
			files[claimPath("platform/apicode/apicode.go")] = "package apicode\n"
		})
		if len(p.problems) > 0 {
			t.Errorf("prove names the problems %q; want none", p.problems)
		}
		in := newProofInventory(t, p)
		in.all(t)
		in.report(t)
		// No directory that platform claims lies inside one that api claims, so identity's rows
		// import a scratch claim of platform inside api's scratch claim, with the rows' results.
		requireScratchNest(t, p)
		if r := rowNamed(p, "identity to internal/dispatch/api/zzprojects"); r != nil {
			t.Errorf("identity's named row imports %v, a package that projects claims; want none", r.Imports)
		}
	})

	t.Run("a package below a claim of another module is not taken", func(t *testing.T) {
		t.Parallel()
		// graph's below row stands for a package below a directory claim of legion. legion's package
		// below its claim goes, and api, which graph does not reach either, holds one below its own.
		p := prove(t, func(_ map[string]*moduleSpec, files map[string]string) {
			delete(files, claimPath("legion/metrics/metrics.go"))
			files[claimPath("api/zzbelow/zzbelow.go")] = "package zzbelow\n"
		})
		if len(p.problems) > 0 {
			t.Errorf("prove names the problems %q; want none", p.problems)
		}
		in := newProofInventory(t, p)
		in.all(t)
		in.report(t)
		// No package lies below a claim of legion, so graph's row imports a scratch package below
		// legion's scratch claim, with the row's result.
		requireNamedRow(t, p, kindBelow, "graph", "zzprove/legionp/zzbelow_graph", []string{orderPrefix + "graph"})
		if r := rowNamed(p, "graph to internal/dispatch/api/zzbelow"); r != nil {
			t.Errorf("graph's named row imports %v, a package below a claim of api; want none", r.Imports)
		}
	})

	t.Run("test support of another module is not taken", func(t *testing.T) {
		t.Parallel()
		// The test support rows of asks stand for a package of test support that platform holds.
		// platform's goes, and asks holds one, which asks reaches as it reaches platform.
		p := prove(t, func(_ map[string]*moduleSpec, files map[string]string) {
			delete(files, claimPath("store/storetest/storetest.go"))
			files[claimPath("asks/zzaskstest/zzaskstest.go")] = "package zzaskstest\n"
		})
		if len(p.problems) > 0 {
			t.Errorf("prove names the problems %q; want none", p.problems)
		}
		in := newProofInventory(t, p)
		in.all(t)
		in.report(t)
		// platform holds no test support, so the rows import a scratch package under platform's
		// scratch claim, with the rows' results.
		requireNamedRow(t, p, kindTestSupport, "asks", "zzprove/platformp/zzsupporttest", []string{testSupportRule})
		requireNamedRow(t, p, kindTestSupport, "test support of asks", "zzprove/platformp/zzsupporttest", nil)
		for _, who := range []string{"asks", "test support of asks"} {
			if r := rowNamed(p, who+" to internal/dispatch/asks/zzaskstest"); r != nil {
				t.Errorf("the named row of %s imports %v, test support that asks holds; want none", who, r.Imports)
			}
		}
	})

	t.Run("an edit of the notes that changes the named modules' order fails prove", func(t *testing.T) {
		t.Parallel()
		// identity reaches platform through its own depends_on and through projects'.
		p := prove(t, func(modules map[string]*moduleSpec, _ map[string]string) {
			for _, m := range []string{"identity", "projects"} {
				modules[m].deps = slices.DeleteFunc(modules[m].deps, func(dep string) bool { return dep == "dispatch-platform" })
			}
		})
		name, imp := "identity to internal/dispatch/api/apicode", own+"api/apicode"
		want := fmt.Sprintf("run 1: the row %q: Refusals over the tree gives %s for its import of %s, and the row's literal is %s",
			name, verdict([]string{orderPrefix + "identity"}), imp, verdict(nil))
		if !slices.Contains(p.problems, want) {
			t.Errorf("with dispatch-platform dropped from the depends_on of identity and projects, prove's problems are %q; want %q", p.problems, want)
		}
	})
}

// fileClaimRows gives the claimed file's row and its sibling's or control's of a claim.
func fileClaimRows(t *testing.T, p *proof, file string) (*proofRow, *proofRow) {
	t.Helper()
	var claimed, other *proofRow
	for _, r := range p.rows() {
		if r.Kind == kindFileClaim && r.File == file {
			claimed = r
		}
	}
	if claimed == nil {
		t.Fatalf("no row of the kind %s plants %s", kindFileClaim, file)
	}
	for _, r := range p.rows() {
		if (r.Kind == kindSibling || r.Kind == kindControl) && slices.Equal(r.Imports, claimed.Imports) && strings.HasSuffix(r.Name, " of "+file) {
			other = r
		}
	}
	if other == nil {
		t.Fatalf("the claimed file %s has no sibling's or control's row", file)
	}
	return claimed, other
}

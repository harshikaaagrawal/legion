package tables

import (
	"fmt"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// Problem is one refusal of the module order or of the notes' claims, or one directory or Go file
// that the lint cannot read.
type Problem struct {
	// Path is the claim, directory, file or note that the problem is about.
	Path string
	// Message names what is wrong, with the notes and paths it reads.
	Message string
}

func (p Problem) String() string { return p.Message }

// Claim is one path of a note's paths.
type Claim struct {
	Note string
	Path string
}

// WireRoot is the wire kit's root, packages/envoy/dispatchwire, from the repository's root.
const WireRoot = EnvoyTree + "/dispatchwire"

// Closure returns the sorted ids of the modules that module reaches through the depends_on edges
// of the module notes, at any depth. It holds module itself only where a cycle returns to it. It
// reads no edge of a note under a module note, and no edge to a note that is not a module note.
func (s *Set) Closure(module string) []string {
	return slices.Sorted(maps.Keys(reach(s.moduleEdges(), module)))
}

// OrderProblems names each refusal of the module order and of the claims that the reader alone
// does not refuse: a cycle of the module notes' depends_on edges, a dispatch-lib edge to a module, a
// dispatch-platform edge to a module other than lib, a closure that breaks the legacy order, a claim
// of no existing file that holds **, a claim under packages/envoy/dispatchwire other than the root
// and the kit packages by dispatch-lib, a module's own family or its own events file, and a claim of
// one module inside a claim of another inside a claim of the first. It also names each directory and
// each non-test Go file, of the packages that Packages walks and of the files that the claims name,
// that the lint cannot read: a directory path that holds a character regexp.QuoteMeta changes, an
// element that starts with _ or is vendor, or that an ignore line of packages/envoy/go.mod matches,
// each only where the directory holds a non-test .go file, and a Go file name that holds * or ?,
// starts with _ or ., or ends in a _GOOS_GOARCH pair that go tool dist list does not list, or a Go
// file that imports "C". It reads no test file, so a test file changes none of its problems. Two
// notes on one path are the reader's own load error, not a problem here.
func (s *Set) OrderProblems() []Problem {
	problems := s.edgeProblems()
	problems = append(problems, s.claimProblems()...)
	return append(problems, s.treeProblems(false)...)
}

// ClaimsOfNoFile returns each literal claim of an absent file, in the notes' order: a claim whose
// last element ends in .go, that names no existing file and that holds {, }, [, ] or \. It matches no
// file, as a braced claim did while its file existed.
func (s *Set) ClaimsOfNoFile() []Claim {
	var claims []Claim
	for _, c := range s.claims {
		if c.kind == absentFileClaim {
			claims = append(claims, Claim{Note: c.note, Path: c.path})
		}
	}
	return claims
}

// moduleEdges gives each module the sorted ids of the module notes that its note's depends_on names.
func (s *Set) moduleEdges() map[string][]string {
	modules := make(map[string]bool, len(s.Modules))
	for _, m := range s.Modules {
		modules[m.ID] = true
	}
	edges := make(map[string][]string, len(s.Modules))
	for _, m := range s.Modules {
		var to []string
		for _, note := range m.DependsOn {
			if id, ok := strings.CutPrefix(note, "dispatch-"); ok && modules[id] {
				to = append(to, id)
			}
		}
		slices.Sort(to)
		edges[m.ID] = slices.Compact(to)
	}
	return edges
}

func reach(edges map[string][]string, from string) map[string]bool {
	reached := map[string]bool{}
	for queue := []string{from}; len(queue) > 0; queue = queue[1:] {
		for _, next := range edges[queue[0]] {
			if !reached[next] {
				reached[next] = true
				queue = append(queue, next)
			}
		}
	}
	return reached
}

// edgePath gives the shortest path of edges from from to to, as note ids, or nil where there is
// none. Where from is to, it is a cycle.
func edgePath(edges map[string][]string, from, to string) []string {
	parent := map[string]string{}
	seen := map[string]bool{from: from != to}
	for queue := []string{from}; len(queue) > 0; queue = queue[1:] {
		for _, next := range edges[queue[0]] {
			if seen[next] {
				continue
			}
			seen[next], parent[next] = true, queue[0]
			if next != to {
				queue = append(queue, next)
				continue
			}
			notes := []string{"dispatch-" + to}
			for at := parent[to]; at != from; at = parent[at] {
				notes = append(notes, "dispatch-"+at)
			}
			notes = append(notes, "dispatch-"+from)
			slices.Reverse(notes)
			return notes
		}
	}
	return nil
}

func notePath(id string) string { return ArchitectureDir + "/" + id + ".md" }

func (s *Set) edgeProblems() []Problem {
	edges := s.moduleEdges()
	var problems []Problem
	for _, to := range edges["lib"] {
		problems = append(problems, Problem{notePath("dispatch-lib"), fmt.Sprintf(
			"dispatch-lib.md: depends_on names the module note dispatch-%s, and lib imports no module", to)})
	}
	for _, to := range edges["platform"] {
		if to != "lib" {
			problems = append(problems, Problem{notePath("dispatch-platform"), fmt.Sprintf(
				"dispatch-platform.md: depends_on names the module note dispatch-%s, and platform imports no module but lib", to)})
		}
	}

	ids := slices.Sorted(maps.Keys(edges))
	inCycle := map[string]bool{}
	for _, id := range ids {
		reached := reach(edges, id)
		if !reached[id] || inCycle[id] {
			continue
		}
		// The cycle runs among the notes that id reaches and that reach id.
		members := map[string]bool{}
		for _, other := range ids {
			if reached[other] && reach(edges, other)[id] {
				members[other], inCycle[other] = true, true
			}
		}
		within := map[string][]string{}
		for member := range members {
			within[member] = slices.DeleteFunc(slices.Clone(edges[member]), func(to string) bool { return !members[to] })
		}
		problems = append(problems, Problem{notePath("dispatch-" + id), fmt.Sprintf(
			"the depends_on edges of the module notes make a cycle: %s", strings.Join(edgePath(within, id, id), " -> "))})
	}

	// The legacy order: no module but app and api may import api or model, app is in no other
	// module's closure, and api's closure holds neither app nor loadtest.
	for _, id := range ids {
		if id == "app" {
			continue
		}
		reached := reach(edges, id)
		refuse := func(target, rule string) {
			if reached[target] && target != id {
				problems = append(problems, Problem{notePath("dispatch-" + id), fmt.Sprintf(
					"dispatch-%s.md: the closure of %s holds %s, by %s; %s", id, id, target,
					strings.Join(edgePath(edges, id, target), " -> "), rule)})
			}
		}
		refuse("app", "app is in no other module's closure")
		if id == "api" {
			refuse("loadtest", "api's closure holds neither app nor loadtest")
			continue
		}
		refuse("api", "no module but app and api may import api or model")
		refuse("model", "no module but app and api may import api or model")
	}
	return problems
}

func (s *Set) claimProblems() []Problem {
	var problems []Problem
	for _, c := range s.claims {
		names := c.kind == fileClaim || c.kind == directoryClaim && c.exists
		if !names && strings.Contains(c.path, "**") {
			problems = append(problems, Problem{c.path, fmt.Sprintf(
				"%s.md: the claim %q names no existing file and holds **; a glob claim may use only * and ?", c.note, c.path)})
		}
		if (c.path == WireRoot || strings.HasPrefix(c.path, WireRoot+"/")) && !wireClaimAllowed(c) {
			problems = append(problems, Problem{c.path, fmt.Sprintf(
				"%s.md: the claim %q is under %s, where a module note claims only the root and the kit packages blocks, doctree and events (dispatch-lib), its own family %s/%s, or its own events file %s/events/%s.go",
				c.note, c.path, WireRoot, WireRoot, c.module, WireRoot, c.module)})
		}
	}
	return append(problems, s.nestProblems()...)
}

func wireClaimAllowed(c claim) bool {
	rel := strings.TrimPrefix(c.path, WireRoot)
	if c.kind == directoryClaim {
		switch rel {
		case "", "/blocks", "/doctree", "/events":
			return c.module == "lib"
		}
		return rel == "/"+c.module
	}
	return rel == "/events/"+c.module+".go"
}

// nestProblems names each claim of one module inside a more specific directory claim of another
// module that itself lies inside a directory claim of the first. depguard matches a rule's files
// where a positive entry and no ! entry matches, so the first module's ! entry for the middle claim
// removes the innermost claim's files from its rule, and the middle module's ! entry for the
// innermost claim removes them from its own: the files fall under neither rule.
func (s *Set) nestProblems() []Problem {
	var problems []Problem
	for _, inner := range s.claims {
		if inner.kind == fileClaim && !strings.HasSuffix(inner.path, ".go") {
			continue // A claim of the architecture note only is in no rule.
		}
		at := inner.path
		if inner.kind != directoryClaim {
			at = path.Dir(at)
		}
		var middle, outer *claim
		for i := range s.claims {
			c := &s.claims[i]
			if c.kind != directoryClaim || c.path == inner.path || !c.matches(at) || c.module == inner.module {
				continue
			}
			if middle == nil || c.depth > middle.depth {
				middle = c
			}
		}
		if middle == nil {
			continue
		}
		for i := range s.claims {
			c := &s.claims[i]
			if c.kind == directoryClaim && c.module == inner.module && c.depth < middle.depth && c.matches(middle.path) && (outer == nil || c.depth > outer.depth) {
				outer = c
			}
		}
		if outer != nil {
			problems = append(problems, Problem{inner.path, fmt.Sprintf(
				"the claim %q (%s.md) lies inside the claim %q (%s.md), which lies inside the claim %q (%s.md): depguard's files put the innermost claim's files under neither module's rule",
				inner.path, inner.note, middle.path, middle.note, outer.path, outer.note)})
		}
	}
	return problems
}

// treeProblems names each directory and Go file that the lint cannot read: each package directory
// of Packages and each directory that a module claims, and each Go file of those packages and each
// existing Go file that a claim names. With tests, it reads test files and refuses a directory
// whatever it holds, as the inventory does; without, it reads no test file and refuses a directory
// only where it holds a non-test .go file, as OrderProblems does.
func (s *Set) treeProblems(tests bool) []Problem {
	ignore, err := readIgnoreLines(s.repo)
	if err != nil {
		return []Problem{{EnvoyTree + "/go.mod", fmt.Sprintf("%s/go.mod: %v", EnvoyTree, err)}}
	}
	pkgs, err := s.Packages()
	if err != nil {
		return []Problem{{"", fmt.Sprintf("walk the source tree: %v", err)}}
	}
	files, err := s.claimedFiles()
	if err != nil {
		return []Problem{{"", err.Error()}}
	}
	read := func(name string) bool {
		return strings.HasSuffix(name, ".go") && (tests || !strings.HasSuffix(name, "_test.go"))
	}

	claimedBy := map[string]string{}
	for _, c := range s.claims {
		if c.kind == directoryClaim {
			claimedBy[c.path] = c.note
		}
	}
	var problems []Problem
	checked := map[string]bool{}
	for _, pkg := range pkgs {
		names := slices.DeleteFunc(slices.Clone(pkg.Files), func(name string) bool { return !read(name) })
		if len(names) == 0 {
			continue
		}
		checked[pkg.Dir] = true
		problems = append(problems, dirProblems(pkg.Dir, claimedBy[pkg.Dir], ignore)...)
		for _, name := range names {
			file := path.Join(pkg.Dir, name)
			checked[file] = true
			problems = append(problems, s.fileProblems(file)...)
		}
	}
	for _, c := range s.claims {
		if c.kind != directoryClaim || checked[c.path] {
			continue
		}
		checked[c.path] = true
		if found := dirProblems(c.path, c.note, ignore); len(found) > 0 && (tests || s.holdsNonTestGo(c.path)) {
			problems = append(problems, found...)
		}
	}
	for _, file := range files {
		if read(file) && !checked[file] {
			checked[file] = true
			problems = append(problems, s.fileProblems(file)...)
		}
	}
	return problems
}

func (s *Set) holdsNonTestGo(dir string) bool {
	entries, err := fs.ReadDir(s.repo, dir)
	if err != nil {
		return false // An absent directory holds no file.
	}
	return slices.ContainsFunc(entries, func(entry fs.DirEntry) bool { return !entry.IsDir() && IsNonTestGo(entry.Name()) })
}

// IsNonTestGo says whether name, a file's name or path, is a Go file that is not a test file.
func IsNonTestGo(name string) bool {
	return strings.HasSuffix(name, ".go") && !strings.HasSuffix(name, "_test.go")
}

// dirProblems names each rule of a Dispatch directory path that dir breaks: go's ... wildcard
// skips a directory with an element that starts with _, does not reach below an element vendor, and
// skips one that an ignore line of packages/envoy/go.mod matches, so no lint pattern could cover
// it; and a baseline exclusion holds directory paths in regular expressions, which a rename map
// substitutes literally, so no path holds a character that regexp.QuoteMeta changes.
func dirProblems(dir, note string, ignore []string) []Problem {
	name := dir
	if note != "" {
		name = fmt.Sprintf("%s (claimed by %s.md)", dir, note)
	}
	var problems []Problem
	var special []rune
	for _, r := range dir {
		if regexp.QuoteMeta(string(r)) != string(r) && !slices.Contains(special, r) {
			special = append(special, r)
		}
	}
	if len(special) > 0 {
		problems = append(problems, Problem{dir, fmt.Sprintf("%s: the directory path holds %q, which regexp.QuoteMeta changes", name, string(special))})
	}
	for _, elem := range strings.Split(dir, "/") {
		switch {
		case strings.HasPrefix(elem, "_"):
			problems = append(problems, Problem{dir, fmt.Sprintf("%s: the directory path has the element %q, which starts with _, and go's ... wildcard skips it", name, elem)})
		case elem == "vendor":
			problems = append(problems, Problem{dir, fmt.Sprintf("%s: the directory path has the element vendor, below which go's ... wildcard does not reach", name)})
		}
	}
	if rel, ok := EnvoyRel(dir); ok {
		if line, ok := ignoredBy(ignore, rel); ok {
			problems = append(problems, Problem{dir, fmt.Sprintf("%s: the directory lies under the ignore line %q of %s/go.mod, and go's ... wildcard skips it", name, line, EnvoyTree)})
		}
	}
	return problems
}

// fileProblems names each rule of a Dispatch Go file that file breaks: a name that holds * or ?,
// which a claim reads as a glob; a name that starts with _ or ., which go/build drops before it reads
// a package; a _GOOS_GOARCH suffix whose pair go tool dist list does not list, which no build
// context selects; and an import of "C", which go/build reads as a package file only with cgo on.
func (s *Set) fileProblems(file string) []Problem {
	name := path.Base(file)
	var problems []Problem
	if strings.ContainsAny(name, "*?") {
		problems = append(problems, Problem{file, fmt.Sprintf("%s: the Go file's name holds * or ?, which a claim reads as a glob", file)})
	}
	if strings.HasPrefix(name, "_") || strings.HasPrefix(name, ".") {
		problems = append(problems, Problem{file, fmt.Sprintf("%s: the Go file's name starts with %q, and go/build reads no such file", file, name[:1])})
	}
	if pair := unlistedPair(name); pair != "" {
		problems = append(problems, Problem{file, fmt.Sprintf("%s: the Go file's name ends in the GOOS/GOARCH pair %s, which go tool dist list does not list, so no build context reads it", file, pair)})
	}
	data, err := fs.ReadFile(s.repo, file)
	if err != nil {
		return append(problems, Problem{file, fmt.Sprintf("%s: read the Go file: %v", file, err)})
	}
	parsed, err := parser.ParseFile(token.NewFileSet(), file, data, parser.ImportsOnly)
	if err != nil {
		return append(problems, Problem{file, fmt.Sprintf("%s: the Go file's imports do not parse: %v", file, err)})
	}
	for _, spec := range parsed.Imports {
		if imported, _ := strconv.Unquote(spec.Path.Value); imported == "C" {
			problems = append(problems, Problem{file, fmt.Sprintf(`%s: the Go file imports "C", which go/build reads as a package file only with cgo on`, file)})
		}
	}
	return problems
}

// unlistedPair returns a Go file's _GOOS_GOARCH suffix, by FileContext, as GOOS/GOARCH where go
// tool dist list does not list that pair, or "".
func unlistedPair(name string) string {
	goos, goarch := FileContext(name)
	if goos == "" || goarch == "" || distPairs[goos+"/"+goarch] {
		return ""
	}
	return goos + "/" + goarch
}

// FileContext reads a Go file's name as go/build's goodOSArchFile does and gives the GOOS and the
// GOARCH that its suffix sets, each "" where it sets none.
func FileContext(name string) (goos, goarch string) {
	name, _, _ = strings.Cut(name, ".")
	i := strings.Index(name, "_")
	if i < 0 {
		return "", ""
	}
	l := strings.Split(name[i:], "_")
	if n := len(l); l[n-1] == "test" {
		l = l[:n-1]
	}
	n := len(l)
	switch {
	case n >= 2 && knownOS[l[n-2]] && knownArch[l[n-1]]:
		return l[n-2], l[n-1]
	case n >= 1 && knownOS[l[n-1]]:
		return l[n-1], ""
	case n >= 1 && knownArch[l[n-1]]:
		return "", l[n-1]
	}
	return "", ""
}

// knownOS and knownArch are go/build's lists of the GOOS and GOARCH values that a file name's
// suffix sets (internal/syslist of Go 1.27.3, which go/build does not export), and distPairs is the
// output of go tool dist list of Go 1.27.3, the go version of packages/envoy/go.mod.
// TestEveryDispatchPackageBelongsToOneModule holds distPairs to go tool dist list.
var (
	knownOS = setOf("aix", "android", "darwin", "dragonfly", "freebsd", "hurd", "illumos", "ios", "js", "linux",
		"nacl", "netbsd", "openbsd", "plan9", "solaris", "wasip1", "windows", "zos")
	knownArch = setOf("386", "amd64", "amd64p32", "arm", "armbe", "arm64", "arm64be", "loong64", "mips", "mipsle",
		"mips64", "mips64le", "mips64p32", "mips64p32le", "ppc", "ppc64", "ppc64le", "riscv", "riscv64", "s390",
		"s390x", "sparc", "sparc64", "wasm")
	distPairs = setOf("aix/ppc64", "android/386", "android/amd64", "android/arm", "android/arm64", "darwin/amd64",
		"darwin/arm64", "dragonfly/amd64", "freebsd/386", "freebsd/amd64", "freebsd/arm", "freebsd/arm64",
		"illumos/amd64", "ios/amd64", "ios/arm64", "js/wasm", "linux/386", "linux/amd64", "linux/arm", "linux/arm64",
		"linux/loong64", "linux/mips", "linux/mips64", "linux/mips64le", "linux/mipsle", "linux/ppc64",
		"linux/ppc64le", "linux/riscv64", "linux/s390x", "netbsd/386", "netbsd/amd64", "netbsd/arm", "netbsd/arm64",
		"openbsd/386", "openbsd/amd64", "openbsd/arm", "openbsd/arm64", "openbsd/ppc64", "openbsd/riscv64",
		"plan9/386", "plan9/amd64", "plan9/arm", "solaris/amd64", "wasip1/wasm", "windows/386", "windows/amd64",
		"windows/arm64")
)

func setOf(values ...string) map[string]bool {
	set := make(map[string]bool, len(values))
	for _, value := range values {
		set[value] = true
	}
	return set
}

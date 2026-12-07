package main

import (
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/tables"
)

// A move's pull request holds one move map and the tree that legion-carry makes from it, and runs
// no write (tools/moves/README.md): its head passes check, and the next pull request that changes
// an output commits write's outputs. The tests here make each such head from a fixture whose
// outputs write made, and run check on it.

// renameMap applies to the fixture at root a file_rename map of the package directory
// packages/envoy/<from>, and everything under it, to packages/envoy/<to>: it moves each file, and
// substitutes from with to, matched at path boundaries, in each Go file (its imports), each note
// and the three outputs, as the map's non_go_targets with from as its symbol. The map's other
// matches, the source path and the old import path, each end in from, so the one substitution
// renames every form that the notes, the two outputs and the baseline hold. It runs no write.
// check reads no package clause, which the map also renames where the last element changes.
func renameMap(t *testing.T, root, from, to string) {
	t.Helper()
	source, dest := tables.EnvoyTree+"/"+from, tables.EnvoyTree+"/"+to
	var names []string
	if err := filepath.WalkDir(root, func(file string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			if err == nil && entry.Name() == ".git" {
				return fs.SkipDir // The fixture's own repository, which the map does not touch.
			}
			return err
		}
		rel, err := filepath.Rel(root, file)
		names = append(names, filepath.ToSlash(rel))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	moved := false
	for _, name := range names {
		data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(name)))
		if err != nil {
			t.Fatal(err)
		}
		text := string(data)
		if strings.HasSuffix(name, ".go") || strings.HasPrefix(name, tables.ArchitectureDir+"/") || name == fixtureLint || name == fixtureList || name == fixtureBase {
			text = substitutePath(text, from, to)
		}
		target := name
		if rest, ok := strings.CutPrefix(name, source+"/"); ok {
			target, moved = dest+"/"+rest, true
			removeFiles(t, root, name)
		}
		if target != name || text != string(data) {
			putFiles(t, root, map[string]string{target: text})
		}
	}
	if !moved {
		t.Fatalf("the rename of %s moves no file", source)
	}
}

// substitutePath replaces each from in text with to where it stands at path boundaries: neither
// the byte before it nor the byte after it may continue a path element, so internal/dispatch/asks
// inside internal/dispatch/askstats is left alone, as the map leaves it.
func substitutePath(text, from, to string) string {
	element := func(c byte) bool {
		return c == '_' || c == '-' || c == '.' || '0' <= c && c <= '9' || 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z'
	}
	var b strings.Builder
	for {
		i := strings.Index(text, from)
		if i < 0 {
			b.WriteString(text)
			return b.String()
		}
		end := i + len(from)
		if (i == 0 || !element(text[i-1])) && (end == len(text) || !element(text[end])) {
			b.WriteString(text[:i] + to)
		} else {
			b.WriteString(text[:end])
		}
		text = text[end:]
	}
}

// removeFiles deletes each file of the fixture, and each directory that it leaves empty: git keeps
// no empty directory, so a checkout of the head holds none.
func removeFiles(t *testing.T, root string, names ...string) {
	t.Helper()
	for _, name := range names {
		if err := os.Remove(filepath.Join(root, filepath.FromSlash(name))); err != nil {
			t.Fatal(err)
		}
		for dir := path.Dir(name); dir != "."; dir = path.Dir(dir) {
			full := filepath.Join(root, filepath.FromSlash(dir))
			if entries, err := os.ReadDir(full); err != nil || len(entries) > 0 {
				break
			}
			if err := os.Remove(full); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// failureLine gives the line of a check's failures that holds each of parts, or "".
func failureLine(stderr string, parts ...string) string {
	for line := range strings.Lines(stderr) {
		if !slices.ContainsFunc(parts, func(part string) bool { return !strings.Contains(line, part) }) {
			return strings.TrimSpace(line)
		}
	}
	return ""
}

// gitIn runs git in dir, a directory of the test's, with none of the process's GIT_ variables, no
// configuration but the repository's own, and an identity of the test's, and returns its output.
func gitIn(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "git", args...)
	cmd.Dir = dir
	cmd.Env = append(slices.DeleteFunc(os.Environ(), func(kv string) bool { return strings.HasPrefix(kv, "GIT_") }),
		"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1", "GIT_TERMINAL_PROMPT=0",
		"GIT_AUTHOR_NAME=Moves test", "GIT_AUTHOR_EMAIL=moves@example.com",
		"GIT_COMMITTER_NAME=Moves test", "GIT_COMMITTER_EMAIL=moves@example.com")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return string(out)
}

// claimPath is a path under internal/dispatch, from the repository's root, as a note claims it.
func claimPath(rel string) string { return dispatchDir + "/" + rel }

// renameModules are the module notes of TestARenameMapsSectionPassesCheck's fixture: platform
// holds a package inside api's directory, as it holds D/api/apicode, and app one, as D/api/apitest;
// legion and checks hold packages below a claim of a directory above them; api and app take the
// legacy order.
func renameModules() map[string]*moduleSpec {
	domains := []string{"dispatch-lib", "dispatch-platform", "dispatch-graph", "dispatch-deploys", "dispatch-legion", "dispatch-checks", "dispatch-asks", "dispatch-usecases"}
	return map[string]*moduleSpec{
		"lib":      {nil, []string{claimPath("text"), claimPath("pmdoc")}},
		"platform": {[]string{"dispatch-lib"}, []string{claimPath("api/apicode"), claimPath("specgraph"), claimPath("benchtime"), claimPath("zzwidget")}},
		"graph":    {[]string{"dispatch-lib", "dispatch-platform"}, []string{claimPath("graphstore")}},
		"deploys":  {[]string{"dispatch-lib", "dispatch-platform"}, []string{claimPath("delivery")}},
		"legion":   {[]string{"dispatch-lib", "dispatch-platform", "dispatch-graph"}, []string{claimPath("legion")}},
		"checks":   {[]string{"dispatch-lib", "dispatch-platform"}, []string{claimPath("evals")}},
		"asks":     {[]string{"dispatch-lib", "dispatch-platform", "dispatch-graph"}, []string{claimPath("answerswindow")}},
		"usecases": {[]string{"dispatch-lib", "dispatch-platform", "dispatch-asks"}, []string{claimPath("usecases")}},
		"model":    {[]string{"dispatch-lib"}, []string{claimPath("model")}},
		"api":      {append([]string{"dispatch-model"}, domains...), []string{claimPath("api")}},
		"app":      {append([]string{"dispatch-model", "dispatch-api"}, domains...), []string{tables.EnvoyTree + "/cmd/dispatch", claimPath("app"), claimPath("api/apitest")}},
	}
}

// renameFiles are the Go files and the baseline of that fixture: a package for each claim but app's
// D/app, which holds none, packages below claims of directories above them, and the refused imports
// of the real tree's shape, each with its line.
func renameFiles() map[string]string {
	imports := func(rel string) string { return "\n\nimport _ \"" + fixtureMod + "/internal/dispatch/" + rel + "\"\n" }
	return map[string]string{
		claimPath("text/text.go"):                     "package text\n",
		claimPath("pmdoc/pmdoc.go"):                   "package pmdoc\n",
		claimPath("pmdoc/heavybodies/heavybodies.go"): "package heavybodies\n",
		claimPath("api/apicode/apicode.go"):           "package apicode\n",
		claimPath("specgraph/specgraph.go"):           "package specgraph\n",
		claimPath("benchtime/benchtime.go"):           "package benchtime" + imports("answerswindow"),
		claimPath("zzwidget/zzwidget.go"):             "package zzwidget\n",
		claimPath("graphstore/graphstore.go"):         "package graphstore\n",
		claimPath("delivery/delivery.go"):             "package delivery\n",
		claimPath("legion/legion.go"):                 "package legion\n",
		claimPath("legion/legionbench/bench.go"):      "package legionbench" + imports("model"),
		claimPath("legion/metrics/metrics.go"):        "package metrics" + imports("delivery"),
		claimPath("evals/independent/independent.go"): "package independent\n",
		claimPath("answerswindow/window.go"):          "package answerswindow" + imports("model"),
		claimPath("usecases/zza/zzb/zzb.go"):          "package zzb\n",
		claimPath("model/model.go"):                   "package model\n",
		claimPath("api/api.go"):                       "package api\n",
		claimPath("api/old/contract/contract.go"):     "package contract\n",
		claimPath("api/apitest/multipart.go"):         "package apitest\n",
		tables.EnvoyTree + "/cmd/dispatch/main.go":    "package main\n",
		fixtureBase: strings.Join([]string{
			"internal/dispatch/answerswindow internal/dispatch/model dispatch-module-order-asks INFRA-7506",
			"internal/dispatch/benchtime internal/dispatch/answerswindow dispatch-module-order-platform INFRA-7487",
			"internal/dispatch/legion/legionbench internal/dispatch/model dispatch-module-order-legion INFRA-7504",
			"internal/dispatch/legion/metrics internal/dispatch/delivery dispatch-module-order-legion INFRA-7505",
		}, "\n") + "\n",
	}
}

// renameBase writes the rename fixture, with edit applied to its notes and files, runs write, and
// holds that the base passes check --exact with no warning, so that each row's result is the
// move's.
func renameBase(t *testing.T, edit func(modules map[string]*moduleSpec, files map[string]string)) string {
	t.Helper()
	modules, files := renameModules(), renameFiles()
	if edit != nil {
		edit(modules, files)
	}
	root := writeRepo(t, moduleRepo(modules, files))
	mustWrite(t, root)
	_, exact := checkBoth(t, root)
	requirePasses(t, exact)
	return root
}

// namedRowModules are the module notes of a fixture that holds each module that prove's named rows
// need, whose closures decide those rows as the real notes' do: platform holds a package inside
// api's directory, as it holds D/api/apicode, and graph one inside lib's; legion and lib hold
// packages below their claims; the paths of platform's and documents' directories start with those
// of projects' and lib's; lib's depends_on names the notes of internal/clock and internal/weborigin.
func namedRowModules() map[string]*moduleSpec {
	wire := func(rel string) string { return tables.WireRoot + rel }
	return map[string]*moduleSpec{
		"lib":       {[]string{"clock", "weborigin"}, []string{claimPath("retry"), claimPath("text"), claimPath("pmdoc"), wire(""), wire("/blocks"), wire("/doctree"), wire("/events")}},
		"platform":  {[]string{"dispatch-lib"}, []string{claimPath("accesslog"), claimPath("api/apicode"), claimPath("outbox"), claimPath("store")}},
		"projects":  {[]string{"dispatch-lib", "dispatch-platform"}, []string{claimPath("access")}},
		"github":    {[]string{"dispatch-lib", "dispatch-platform"}, []string{claimPath("githubapi")}},
		"identity":  {[]string{"dispatch-lib", "dispatch-platform", "dispatch-projects"}, []string{claimPath("identity")}},
		"graph":     {[]string{"dispatch-lib", "dispatch-platform", "dispatch-projects"}, []string{claimPath("graphstore"), claimPath("pmdoc/schemanodes")}},
		"issues":    {[]string{"dispatch-graph", "dispatch-identity", "dispatch-github"}, []string{wire("/issues")}},
		"documents": {[]string{"dispatch-issues"}, []string{claimPath("texttrees")}},
		"asks":      {[]string{"dispatch-documents"}, []string{claimPath("asks"), wire("/asks"), wire("/events/asks.go")}},
		"posts":     {[]string{"dispatch-asks"}, []string{wire("/posts")}},
		"legion":    {[]string{"dispatch-issues"}, []string{claimPath("legion")}},
		"going":     {[]string{"dispatch-documents"}, []string{tables.EnvoyTree + "/going"}},
		"usecases":  {[]string{"dispatch-asks"}, []string{claimPath("usecases")}},
		"model":     {[]string{"dispatch-lib"}, []string{claimPath("model")}},
		"api":       {[]string{"dispatch-model", "dispatch-posts", "dispatch-legion", "dispatch-going", "dispatch-usecases"}, []string{claimPath("api")}},
		"app":       {[]string{"dispatch-api"}, []string{tables.EnvoyTree + "/cmd/dispatch", claimPath("app"), claimPath("api/apitest")}},
	}
}

// namedRowFiles are the files of that fixture: a package for each claim but the wire kit's, the
// packages below claims, the shared packages and the packages of test support that the named rows
// import, the notes of internal/clock and internal/weborigin, and a go.mod that replaces pgx and
// nats.go with modules of one empty package each, so that go list loads every row offline.
func namedRowFiles() map[string]string {
	files := map[string]string{
		tables.ArchitectureDir + "/clock.md":       "---\npaths:\n  - '" + tables.EnvoyTree + "/internal/clock'\n---\nA note.\n",
		tables.ArchitectureDir + "/weborigin.md":   "---\npaths:\n  - '" + tables.EnvoyTree + "/internal/weborigin'\n---\nA note.\n",
		tables.EnvoyTree + "/cmd/dispatch/main.go": "package main\n",
		tables.EnvoyTree + "/go.mod": "module " + fixtureMod + "\n\ngo 1.26\n\nrequire (\n\t" + pgxImport + " v5.0.0\n\t" + natsImport + " v1.0.0\n)\n\n" +
			"replace (\n\t" + pgxImport + " => ./zzstub/pgx\n\t" + natsImport + " => ./zzstub/nats\n)\n",
		tables.EnvoyTree + "/zzstub/pgx/go.mod":   "module " + pgxImport + "\n\ngo 1.26\n",
		tables.EnvoyTree + "/zzstub/pgx/pgx.go":   "package pgx\n",
		tables.EnvoyTree + "/zzstub/nats/go.mod":  "module " + natsImport + "\n\ngo 1.26\n",
		tables.EnvoyTree + "/zzstub/nats/nats.go": "package nats\n",
	}
	for _, dir := range []string{
		claimPath("retry"), claimPath("text"), claimPath("pmdoc"), claimPath("pmdoc/heavybodies"), claimPath("pmdoc/schemanodes"),
		claimPath("accesslog"), claimPath("api/apicode"), claimPath("outbox"), claimPath("store"), claimPath("store/storetest"),
		claimPath("access"), claimPath("githubapi"), claimPath("identity"), claimPath("graphstore"), claimPath("texttrees"),
		claimPath("asks"), claimPath("legion"), claimPath("legion/metrics"), claimPath("usecases"), claimPath("model"),
		claimPath("api"), claimPath("app"), claimPath("api/apitest"), tables.EnvoyTree + "/going",
		tables.EnvoyTree + "/internal/clock", tables.EnvoyTree + "/internal/weborigin", tables.EnvoyTree + "/internal/contracts",
		tables.EnvoyTree + "/internal/pglisten", tables.EnvoyTree + "/internal/cipher/oauthwire", tables.EnvoyTree + "/internal/explaintest",
	} {
		files[dir+"/"+path.Base(dir)+".go"] = "package " + path.Base(dir) + "\n"
	}
	return files
}

// prepareClaim is a move's preparation pull request, which is not a move: it adds a claim to a
// module's note and runs write.
func prepareClaim(t *testing.T, root, module, claim string) {
	t.Helper()
	modules := renameModules()
	modules[module].claims = append(modules[module].claims, claim)
	putFiles(t, root, moduleNotes(modules))
	mustWrite(t, root)
}

// prefixForm writes a deny list with each exact entry of a package of the fixture's Go module as
// <path>$ and <path>/, and each such entry under another's prefix entry dropped.
func prefixForm(deny []string) []string {
	var paths, out []string
	for _, entry := range deny {
		if p, ok := strings.CutSuffix(entry, "$"); ok && strings.HasPrefix(p, fixtureMod+"/") {
			paths = append(paths, p)
		} else {
			out = append(out, entry)
		}
	}
	for _, p := range paths {
		if !slices.ContainsFunc(paths, func(outer string) bool { return strings.HasPrefix(p, outer+"/") }) {
			out = append(out, p+"$", p+"/")
		}
	}
	return out
}

// coveredDropped is a lint list with each pattern that another of the list covers dropped.
func coveredDropped(text string) string {
	patterns := listPatterns([]byte(text))
	var kept []string
	for _, p := range patterns {
		covered := slices.ContainsFunc(patterns, func(q string) bool {
			root, ok := strings.CutSuffix(q, "/...")
			return ok && q != p && strings.HasPrefix(p, root+"/")
		})
		if !covered {
			kept = append(kept, p)
		}
	}
	return strings.Join(kept, "\n") + "\n"
}

func TestARenameMapsSectionPassesCheck(t *testing.T) {
	t.Parallel()
	own := fixtureMod + "/internal/dispatch/"
	section := lintFile + ", " + rulesSection.name + ": "
	const (
		apicode    = "internal/dispatch/api/apicode"
		specgraph  = "internal/dispatch/specgraph"
		metrics    = "internal/dispatch/legion/metrics"
		zzwidget   = "internal/dispatch/zzwidget"
		bench      = "internal/dispatch/legion/legionbench"
		movedBench = "internal/dispatch/legion/zzbench"
	)

	t.Run("row 1, a package of one module inside another module's directory, moved to a directory of its own module", func(t *testing.T) {
		t.Parallel()
		root := renameBase(t, nil)
		renameMap(t, root, apicode, "internal/dispatch/platform/apicode")
		check, exact := checkBoth(t, root)
		requirePasses(t, check)
		requireFailure(t, exact, lintFile+": the rules section differs from the bytes that write prints there")
	})

	t.Run("row 2, a package that a baseline line names, renamed so that its line sorts elsewhere", func(t *testing.T) {
		t.Parallel()
		root := renameBase(t, nil)
		renameMap(t, root, bench, movedBench)
		check, _ := checkBoth(t, root)
		requirePasses(t, check)
		lines := listPatterns([]byte(outputs(t, root)[fixtureBase]))
		if slices.IsSorted(lines) || !slices.Contains(lines, movedBench+" internal/dispatch/model dispatch-module-order-legion INFRA-7504") {
			t.Errorf("the baseline after the rename is %q; want the renamed line out of order", lines)
		}
	})

	t.Run("row 3, a package below a claim of a directory above it, moved with no preparation under another module's claim", func(t *testing.T) {
		t.Parallel()
		root := renameBase(t, nil)
		renameMap(t, root, metrics, "internal/dispatch/graphstore/metrics")
		check, exact := checkBoth(t, root)
		// write gives the package to graph, whose committed rule still denies it as legion's, and
		// whose rule now refuses the package's import of deploys' delivery, which legion's line names.
		for _, r := range []checkResult{check, exact} {
			requireFailure(t, r, section+"the committed rule dispatch-module-order-graph holds the deny entry "+own+"graphstore/metrics$, and write's rule does not",
				"the rule dispatch-module-order-graph refuses the import of "+own+"delivery in "+dispatchDir+"/graphstore/metrics/metrics.go")
		}
	})

	t.Run("row 4, row 1 with each denied claim written in the prefix form", func(t *testing.T) {
		t.Parallel()
		root := renameBase(t, nil)
		editSections(t, root, func(rules []rule, exclusions []exclusion) ([]rule, []exclusion) {
			for i := range rules {
				if strings.HasPrefix(rules[i].Name, orderPrefix) {
					rules[i].Deny = prefixForm(rules[i].Deny)
				}
			}
			return rules, exclusions
		})
		if rules, _ := readFixtureLint(t, root); slices.Contains(rules[orderPrefix+"lib"].Deny, own+"api/apicode$") || !slices.Contains(rules[orderPrefix+"lib"].Deny, own+"api/") {
			t.Fatalf("%slib denies %v; want api's prefix entry and no entry of api/apicode under it", orderPrefix, rules[orderPrefix+"lib"].Deny)
		}
		renameMap(t, root, apicode, "internal/dispatch/platform/apicode")
		check, _ := checkBoth(t, root)
		requireFailure(t, check)
		line := failureLine(check.stderr, "the package "+dispatchDir+"/platform/apicode has no entry "+own+"platform/apicode$ in the committed ")
		if !strings.Contains(line, orderPrefix+"lib's deny list") || !strings.Contains(line, orderPrefix+"model's deny list") {
			t.Errorf("%s; want the package platform/apicode named with lib's and model's rules, which deny platform", check)
		}
	})

	t.Run("row 5, a package with its own claim and pattern renamed out of the Dispatch tree", func(t *testing.T) {
		t.Parallel()
		root := renameBase(t, nil)
		renameMap(t, root, specgraph, "internal/specgraph")
		if list := outputs(t, root)[fixtureList]; !strings.Contains(list, "./internal/specgraph/...\n") {
			t.Errorf("the list after the rename is %q; want the package's pattern moved with it", list)
		}
		check, _ := checkBoth(t, root)
		requirePasses(t, check)
	})

	t.Run("row 6, the same package renamed back into the Dispatch tree, from row 5's head with write's outputs", func(t *testing.T) {
		t.Parallel()
		root := renameBase(t, nil)
		renameMap(t, root, specgraph, "internal/specgraph")
		mustWrite(t, root)
		renameMap(t, root, "internal/specgraph", specgraph)
		check, _ := checkBoth(t, root)
		requirePasses(t, check)
	})

	t.Run("row 7, row 5 with a list whose covered patterns are dropped", func(t *testing.T) {
		t.Parallel()
		root := renameBase(t, nil)
		editText(t, root, fixtureList, coveredDropped)
		if list := outputs(t, root)[fixtureList]; strings.Contains(list, "./internal/dispatch/specgraph/...") {
			t.Fatalf("the list with covered patterns dropped is %q; want ./internal/dispatch/specgraph/... dropped as covered", list)
		}
		renameMap(t, root, specgraph, "internal/specgraph")
		check, exact := checkBoth(t, root)
		for _, r := range []checkResult{check, exact} {
			requireFailure(t, r, lintPackagesFile+": "+tables.EnvoyTree+"/internal/specgraph: the second list covers it and the first does not")
		}
	})

	t.Run("row 8, a package below a claim of a directory above it, renamed out after the preparation that claims its own path", func(t *testing.T) {
		t.Parallel()
		root := renameBase(t, nil)
		prepareClaim(t, root, "legion", claimPath("legion/metrics"))
		_, exact := checkBoth(t, root)
		requirePasses(t, exact)
		renameMap(t, root, metrics, "internal/legionmetrics")
		check, _ := checkBoth(t, root)
		requirePasses(t, check)
	})

	t.Run("row 9, the same rename without that preparation", func(t *testing.T) {
		t.Parallel()
		root := renameBase(t, nil)
		renameMap(t, root, metrics, "internal/legionmetrics")
		written, err := tables.LintPackages(root)
		if err != nil {
			t.Fatal(err)
		}
		for _, list := range [][]string{listPatterns([]byte(outputs(t, root)[fixtureList])), written} {
			if slices.ContainsFunc(list, func(p string) bool {
				return p == "./..." || p == "./internal/..." || strings.HasPrefix(p, "./internal/legionmetrics")
			}) {
				t.Errorf("the list %v covers internal/legionmetrics; want no pattern of a package that no module holds", list)
			}
		}
		// The committed rules hold the substituted exact entry, which write's model lacks: no module
		// holds the package, and its directory holds one, so the entry is no stale one.
		check, exact := checkBoth(t, root)
		for _, r := range []checkResult{check, exact} {
			requireFailure(t, r, section+"the committed rule dispatch-module-order-lib holds the deny entry "+fixtureMod+"/internal/legionmetrics$, and write's rule does not")
			if slices.ContainsFunc(warnings(r.stdout), func(w string) bool { return strings.Contains(w, "stale entry") }) {
				t.Errorf("%s; want no stale entry: %s/internal/legionmetrics holds a package", r, tables.EnvoyTree)
			}
		}
	})

	t.Run("row 10, the next pull request after row 2's move, which changes an output", func(t *testing.T) {
		t.Parallel()
		root := renameBase(t, nil)
		gitIn(t, root, "init", "--quiet", "--template=")
		gitIn(t, root, "add", "-A")
		gitIn(t, root, "commit", "--quiet", "-m", "the base")
		renameMap(t, root, bench, movedBench)
		gitIn(t, root, "add", "-A")
		gitIn(t, root, "commit", "--quiet", "-m", "the move")

		_, exact := checkBoth(t, root)
		requireFailure(t, exact, baselineFile+" differs from its lines sorted", lintFile+": the rules section differs", lintFile+": the exclusions section differs")
		if strings.Contains(exact.stderr, lintPackagesFile+" differs") {
			t.Errorf("%s; want the list unnamed: the moved package has no pattern of its own", exact)
		}
		status, stdout, stderr := runCommandOutput(t, root, "write")
		if want := "wrote " + lintFile + "\nwrote " + baselineFile + "\n"; status != 0 || stdout != want {
			t.Fatalf("write exits %d, says %q, %q; want 0 and %q", status, stdout, stderr, want)
		}
		if got, want := gitIn(t, root, "status", "--porcelain"), " M "+fixtureLint+"\n M "+fixtureBase+"\n"; got != want {
			t.Errorf("git status after write gives %q, want %q: the lint file and the baseline", got, want)
		}
		gitIn(t, root, "commit", "--quiet", "-a", "-m", "write's outputs after the move")

		clone := filepath.Join(t.TempDir(), "clone")
		gitIn(t, filepath.Dir(clone), "clone", "--quiet", "--template=", root, clone)
		if got := gitIn(t, clone, "status", "--porcelain"); got != "" {
			t.Fatalf("the clone has changes: %q", got)
		}
		_, exact = checkBoth(t, clone)
		requirePasses(t, exact)
	})

	t.Run("row 11, a package whose ancestor claim holds no other package, renamed out after its preparation", func(t *testing.T) {
		t.Parallel()
		root := renameBase(t, nil)
		prepareClaim(t, root, "checks", claimPath("evals/independent"))
		renameMap(t, root, "internal/dispatch/evals/independent", "internal/evalsindependent")
		check, _ := checkBoth(t, root)
		requirePasses(t, check, "warning: pattern of no package: "+lintPackagesFile+" holds ./internal/dispatch/evals/..., which covers no package that the lint must load")
		written, err := tables.LintPackages(root)
		if err != nil {
			t.Fatal(err)
		}
		differences, err := tables.SameCoverage(root, listPatterns([]byte(outputs(t, root)[fixtureList])), written)
		if err != nil || len(differences) > 0 {
			t.Errorf("SameCoverage of the committed list and write's = %v, %v; want no difference", differences, err)
		}
	})

	t.Run("row 12, a package renamed into a claimed directory that held no package", func(t *testing.T) {
		t.Parallel()
		root := renameBase(t, nil)
		renameMap(t, root, "internal/dispatch/api/apitest", "internal/dispatch/app/apitest")
		committed := listPatterns([]byte(outputs(t, root)[fixtureList]))
		written, err := tables.LintPackages(root)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Contains(written, "./internal/dispatch/app/...") || slices.Contains(committed, "./internal/dispatch/app/...") || !slices.Contains(committed, "./internal/dispatch/app/apitest/...") {
			t.Errorf("the committed list is %v and write's %v; want ./internal/dispatch/app/... in write's alone, and the substituted ./internal/dispatch/app/apitest/... committed", committed, written)
		}
		check, _ := checkBoth(t, root)
		requirePasses(t, check)
		differences, err := tables.SameCoverage(root, committed, written)
		if err != nil || len(differences) > 0 {
			t.Errorf("SameCoverage of the committed list and write's = %v, %v; want no difference", differences, err)
		}
	})

	t.Run("row 13, a package whose own claim moves with it inside the claim of the module that held its directory", func(t *testing.T) {
		t.Parallel()
		root := renameBase(t, nil)
		renameMap(t, root, apicode, "internal/dispatch/api/renamedcode")
		rules, _ := readFixtureLint(t, root)
		if entry := "!" + treeFiles(dispatchDir+"/api/renamedcode"); !slices.Contains(rules[orderPrefix+"api"].Files, entry) {
			t.Errorf("%sapi files = %v; want the substituted exclusion %s", orderPrefix, rules[orderPrefix+"api"].Files, entry)
		}
		check, _ := checkBoth(t, root)
		requirePasses(t, check)
	})

	t.Run("row 14, a package whose own claim moves with it into another module's claim from outside it", func(t *testing.T) {
		t.Parallel()
		root := renameBase(t, nil)
		renameMap(t, root, specgraph, "internal/dispatch/api/specgraph")
		rules, _ := readFixtureLint(t, root)
		if slices.ContainsFunc(rules[orderPrefix+"api"].Files, func(entry string) bool { return strings.Contains(entry, "specgraph") }) {
			t.Fatalf("%sapi files = %v; want no exclusion of specgraph, which the rename had none to substitute", orderPrefix, rules[orderPrefix+"api"].Files)
		}
		check, exact := checkBoth(t, root)
		for _, r := range []checkResult{check, exact} {
			requireFailure(t, r, section+"the committed rule dispatch-module-order-api matches "+dispatchDir+"/api/specgraph/specgraph.go, and write's rule does not")
		}
	})

	t.Run("row 15, a test-support package with its own claim renamed to a path that is not test support", func(t *testing.T) {
		t.Parallel()
		root := renameBase(t, nil)
		renameMap(t, root, "internal/dispatch/api/apitest", "internal/dispatch/app/apifixtures")
		check, exact := checkBoth(t, root)
		for _, r := range []checkResult{check, exact} {
			requireFailure(t, r, section+"the committed rule "+testSupportRule+" holds the deny entry "+own+"app/apifixtures$, and write's rule does not")
		}
	})

	t.Run("row 16, a package renamed to a path of test support", func(t *testing.T) {
		t.Parallel()
		root := renameBase(t, nil)
		renameMap(t, root, zzwidget, "internal/dispatch/zzwidgettest")
		check, exact := checkBoth(t, root)
		for _, r := range []checkResult{check, exact} {
			requireFailure(t, r, section+"the package "+dispatchDir+"/zzwidgettest has no entry "+own+"zzwidgettest$ in the committed "+testSupportRule+"'s deny list")
		}
	})

	t.Run("row 17, a package renamed to a contract package directly under a claimed directory", func(t *testing.T) {
		t.Parallel()
		root := renameBase(t, nil)
		renameMap(t, root, "internal/dispatch/api/old/contract", "internal/dispatch/api/contract")
		check, exact := checkBoth(t, root)
		file := dispatchDir + "/api/contract/contract.go"
		for _, r := range []checkResult{check, exact} {
			requireFailure(t, r, section+"write makes the rule "+contractPrefix+"api, which the committed section lacks, and it matches "+file,
				section+"the committed rule "+orderPrefix+"api matches "+file+", and write's rule does not")
		}
	})

	t.Run("row 18, a use case renamed within its group", func(t *testing.T) {
		t.Parallel()
		root := renameBase(t, nil)
		renameMap(t, root, "internal/dispatch/usecases/zza/zzb", "internal/dispatch/usecases/zza/zzc")
		check, exact := checkBoth(t, root)
		file := dispatchDir + "/usecases/zza/zzc/zzb.go"
		for _, r := range []checkResult{check, exact} {
			requireFailure(t, r, section+"write makes the rule "+usecasePrefix+"zza-zzc, which the committed section lacks, and it matches "+file,
				section+"the committed rule "+usecasePrefix+"zza-zzb, which write does not make, matches "+file)
		}
	})

	t.Run("row 19, a package that baseline lines name renamed to a path that regexp.QuoteMeta changes", func(t *testing.T) {
		t.Parallel()
		root := renameBase(t, nil)
		renameMap(t, root, "internal/dispatch/answerswindow", "internal/dispatch/answers.v2")
		check, exact := checkBoth(t, root)
		for _, r := range []checkResult{check, exact} {
			// The notes' problems come first, before any section is compared.
			if lines := strings.Split(r.stderr, "\n"); r.status != 1 || len(lines) < 2 || !strings.HasPrefix(lines[1], dispatchDir+"/answers.v2 (claimed by dispatch-asks.md): the directory path holds \".\", which regexp.QuoteMeta changes") {
				t.Errorf("%s; want 1, its first failure naming %s/answers.v2", r, dispatchDir)
			}
		}
	})

	t.Run("row 20, a package below lib's claim renamed to a path that regexp.QuoteMeta changes", func(t *testing.T) {
		t.Parallel()
		root := renameBase(t, nil)
		renameMap(t, root, "internal/dispatch/pmdoc/heavybodies", "internal/dispatch/pmdoc/heavy.v2")
		check, exact := checkBoth(t, root)
		for _, r := range []checkResult{check, exact} {
			requireFailure(t, r, dispatchDir+"/pmdoc/heavy.v2: the directory path holds \".\", which regexp.QuoteMeta changes")
		}
	})

	t.Run("row 21, a package renamed to a path with an element that starts with _", func(t *testing.T) {
		t.Parallel()
		root := renameBase(t, nil)
		renameMap(t, root, zzwidget, "internal/dispatch/_zzwidget")
		want := dispatchDir + "/_zzwidget (claimed by dispatch-platform.md): the directory path has the element \"_zzwidget\", which starts with _"
		check, exact := checkBoth(t, root)
		for _, r := range []checkResult{check, exact} {
			requireFailure(t, r, want)
		}

		// A base that holds the path fails check too, so no move starts from it.
		modules, files := renameModules(), renameFiles()
		modules["platform"].claims = slices.DeleteFunc(modules["platform"].claims, func(c string) bool { return c == claimPath("zzwidget") })
		modules["platform"].claims = append(modules["platform"].claims, claimPath("_zzwidget"))
		delete(files, claimPath("zzwidget/zzwidget.go"))
		files[claimPath("_zzwidget/zzwidget.go")] = "package zzwidget\n"
		base := writeRepo(t, moduleRepo(modules, files))
		writePastRefusal(t, base)
		check, exact = checkBoth(t, base)
		for _, r := range []checkResult{check, exact} {
			requireFailure(t, r, want)
		}
	})

	t.Run("row 22, a package renamed to a path that an ignore line of go.mod matches", func(t *testing.T) {
		t.Parallel()
		root := renameBase(t, func(_ map[string]*moduleSpec, files map[string]string) {
			files[tables.EnvoyTree+"/go.mod"] = "module " + fixtureMod + "\n\ngo 1.26\n\nignore ./internal/dispatch/zzignored\n"
		})
		renameMap(t, root, zzwidget, "internal/dispatch/zzignored/zzwidget")
		check, exact := checkBoth(t, root)
		for _, r := range []checkResult{check, exact} {
			requireFailure(t, r, dispatchDir+"/zzignored/zzwidget (claimed by dispatch-platform.md): the directory lies under the ignore line \"./internal/dispatch/zzignored\"")
		}
	})

	t.Run("row 23, a package renamed below an element vendor", func(t *testing.T) {
		t.Parallel()
		root := renameBase(t, nil)
		renameMap(t, root, zzwidget, "internal/dispatch/asks/vendor/zzlib")
		check, exact := checkBoth(t, root)
		for _, r := range []checkResult{check, exact} {
			requireFailure(t, r, dispatchDir+"/asks/vendor/zzlib (claimed by dispatch-platform.md): the directory path has the element vendor")
		}
	})

	t.Run("row 24, row 1 in a tree of the modules that prove's named rows need, which prove plants with no problem and the inventory holds", func(t *testing.T) {
		t.Parallel()
		root := proofRepo(t, namedRowModules(), namedRowFiles())
		mustWrite(t, root)
		_, exact := checkBoth(t, root)
		requirePasses(t, exact)
		renameMap(t, root, apicode, "internal/dispatch/platform/apicode")
		check, _ := checkBoth(t, root)
		requirePasses(t, check)
		p := mustProve(t, root)
		if len(p.problems) > 0 {
			t.Errorf("prove at the move's head names the problems %q; want none", p.problems)
		}
		for run := 1; run <= 2; run++ {
			if problems := mustLoad(t, p, run); len(problems) > 0 {
				t.Errorf("the load check of run %d at the move's head names %q; want none", run, problems)
			}
		}
		// The inventory, which reads the notes at the move's head, holds every row: identity's named
		// rows among them, whose preferred paths no longer fill their role.
		in := newProofInventory(t, p)
		in.all(t)
		in.report(t)
		requireNamedGaps(t, in)
		// No nest of the notes fills identity's role once apicode left api's directory, so its rows
		// import a scratch claim of platform inside api's scratch claim, with the rows' results.
		requireScratchNest(t, p)
	})
}

// requireScratchNest holds that identity's two nest rows of p import a scratch claim of platform
// inside api's scratch claim and api's scratch claim, with the rows' results: the first a pass, the
// second refused by identity's order rule.
func requireScratchNest(t *testing.T, p *proof) {
	t.Helper()
	requireNamedRow(t, p, kindNest, "identity", "zzprove/apip/zznest_platform", nil)
	requireNamedRow(t, p, kindNest, "identity", "zzprove/apip", []string{orderPrefix + "identity"})
}

// carryModules are the module notes of TestAPreparedCarryPassesCheck's fixture: projects holds one
// package, graph claims its wire family, deploys claims a file of a shared directory outside the
// walk's roots and one of internal/cistore, and model and api take the legacy order.
func carryModules() map[string]*moduleSpec {
	return map[string]*moduleSpec{
		"lib":      {nil, []string{claimPath("text"), tables.EnvoyTree + "/cmd/dispatch"}},
		"platform": {[]string{"dispatch-lib"}, []string{claimPath("outbox")}},
		"projects": {[]string{"dispatch-lib", "dispatch-platform"}, []string{claimPath("access")}},
		"identity": {[]string{"dispatch-lib", "dispatch-platform", "dispatch-projects"}, []string{claimPath("identity")}},
		"graph":    {[]string{"dispatch-lib", "dispatch-platform", "dispatch-projects"}, []string{claimPath("graphstore"), tables.WireRoot + "/graph"}},
		"asks":     {[]string{"dispatch-lib", "dispatch-platform", "dispatch-graph"}, []string{claimPath("asks")}},
		"deploys": {[]string{"dispatch-lib", "dispatch-platform"},
			[]string{claimPath("delivery"), tables.EnvoyTree + "/internal/cistore/reader.go", tables.EnvoyTree + "/internal/sharedpiece/part.go"}},
		"model": {[]string{"dispatch-lib"}, []string{claimPath("model")}},
		"api": {[]string{"dispatch-model", "dispatch-lib", "dispatch-platform", "dispatch-projects", "dispatch-identity", "dispatch-graph", "dispatch-asks", "dispatch-deploys"},
			[]string{claimPath("api")}},
	}
}

// carryFiles are the Go files of that fixture, with the shared packages internal/cistore and
// internal/sharedpiece beside their claimed files, and internal/pglisten, which no note claims.
func carryFiles() map[string]string {
	return map[string]string{
		claimPath("text/text.go"):                            "package text\n",
		tables.EnvoyTree + "/cmd/dispatch/main.go":           "package main\n",
		claimPath("outbox/outbox.go"):                        "package outbox\n",
		claimPath("access/access.go"):                        "package access\n",
		claimPath("identity/identity.go"):                    "package identity\n",
		claimPath("graphstore/graphstore.go"):                "package graphstore\n",
		claimPath("asks/asks.go"):                            "package asks\n",
		claimPath("delivery/delivery.go"):                    "package delivery\n",
		tables.EnvoyTree + "/internal/cistore/reader.go":     "package cistore\n",
		tables.EnvoyTree + "/internal/cistore/cistore.go":    "package cistore\n",
		tables.EnvoyTree + "/internal/sharedpiece/part.go":   "package sharedpiece\n",
		tables.EnvoyTree + "/internal/sharedpiece/shared.go": "package sharedpiece\n",
		tables.EnvoyTree + "/internal/pglisten/pglisten.go":  "package pglisten\n",
		claimPath("model/model.go"):                          "package model\n",
		claimPath("api/api.go"):                              "package api\n",
	}
}

// importLine is a Go file's import of a package of the fixture's Go module, by its path under
// packages/envoy.
func importLine(rel string) string { return "import \"" + fixtureMod + "/" + rel + "\"\n" }

// carryBase writes the carry fixture with files added or replaced and the modules edited, runs
// write, and holds that the base passes check --exact with no warning.
func carryBase(t *testing.T, files map[string]string, edit func(map[string]*moduleSpec)) string {
	t.Helper()
	modules, all := carryModules(), carryFiles()
	if edit != nil {
		edit(modules)
	}
	for name, data := range files {
		all[name] = data
	}
	root := writeRepo(t, moduleRepo(modules, all))
	mustWrite(t, root)
	_, exact := checkBoth(t, root)
	requirePasses(t, exact)
	return root
}

// prepare is a carry's preparation pull request, which is not a move: it makes the destination
// package with one file that holds its package clause, adds the baseline's lines that the carry's
// imports will need, and runs write.
func prepare(t *testing.T, root, destination string, lines ...string) {
	t.Helper()
	putFiles(t, root, map[string]string{destination + "/doc.go": "package " + path.Base(destination) + "\n"})
	if len(lines) > 0 {
		editText(t, root, fixtureBase, func(text string) string { return text + strings.Join(lines, "\n") + "\n" })
	}
	mustWrite(t, root)
}

// carry is the tree that legion-carry makes from a go_decl_extract map: the files it writes, the
// destination's file with the moved declarations among them, and the files that the extraction
// empties, which it deletes. It runs no write.
func carry(t *testing.T, root string, put map[string]string, emptied ...string) {
	t.Helper()
	putFiles(t, root, put)
	removeFiles(t, root, emptied...)
}

// sharedPieceCarryHead is the head of a prepared carry, with aliases off, that empties deploys'
// file claim internal/sharedpiece/part.go, the only claimed file of a shared directory outside the
// walk's roots, into deploys' new package delivery/zzpart, so that internal/sharedpiece keeps only
// the unclaimed shared.go.
func sharedPieceCarryHead(t *testing.T) string {
	t.Helper()
	root := carryBase(t, nil, nil)
	prepare(t, root, claimPath("delivery/zzpart"))
	carry(t, root, map[string]string{claimPath("delivery/zzpart/part.go"): "package zzpart\n\nfunc Part() {}\n"},
		tables.EnvoyTree+"/internal/sharedpiece/part.go")
	return root
}

// writtenModel is the model that write makes at the fixture's head, writing nothing.
func writtenModel(t *testing.T, root string) *model {
	t.Helper()
	repo, err := findRepository(filepath.Join(root, tables.EnvoyTree))
	if err != nil {
		t.Fatal(err)
	}
	set, err := tables.ReadModules(os.DirFS(root))
	if err != nil {
		t.Fatal(err)
	}
	m, err := makeModel(repo, set)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestAPreparedCarryPassesCheck(t *testing.T) {
	t.Parallel()
	own := fixtureMod + "/internal/dispatch/"
	section := lintFile + ", " + rulesSection.name + ": "
	unused := func(line, why string) string {
		return "warning: unused baseline line: " + baselineFile + ": " + line + ": " + why
	}

	// The carry that moves Node out of graphstore into graph's new package graphstore/nodes.
	nodes := claimPath("graphstore/nodes")
	nodesCarry := func(t *testing.T, root string) {
		carry(t, root, map[string]string{
			nodes + "/node.go":                    "package nodes\n\ntype Node struct{}\n",
			claimPath("graphstore/graphstore.go"): "package graphstore\n\nfunc Load() {}\n",
		})
	}
	nodesBase := map[string]string{claimPath("graphstore/graphstore.go"): "package graphstore\n\ntype Node struct{}\n\nfunc Load() {}\n"}

	t.Run("a carry into a new package with no preparation", func(t *testing.T) {
		t.Parallel()
		root := carryBase(t, nodesBase, nil)
		nodesCarry(t, root)
		// The rules that lack the package are those whose lists write's model gives its entry.
		m := writtenModel(t, root)
		entry := own + "graphstore/nodes$"
		var lacking []string
		for _, r := range m.Rules {
			if slices.Contains(r.Deny, entry) {
				lacking = append(lacking, r.Name+"'s deny list")
			}
			if slices.Contains(r.Allow, entry) {
				lacking = append(lacking, r.Name+"'s allow list")
			}
		}
		if len(lacking) < 3 {
			t.Fatalf("write's model gives %s to %v; want the rules of the modules outside graph's closure and lib's allow list", entry, lacking)
		}
		check, exact := checkBoth(t, root)
		for _, r := range []checkResult{check, exact} {
			requireFailure(t, r, section+"the package "+nodes+" has no entry "+entry+" in the committed "+strings.Join(lacking, ", ")+
				", which write's model holds: write has not run since the package was added")
		}
	})

	t.Run("the same carry after its preparation", func(t *testing.T) {
		t.Parallel()
		root := carryBase(t, nodesBase, nil)
		prepare(t, root, nodes)
		_, exact := checkBoth(t, root)
		requirePasses(t, exact)
		nodesCarry(t, root)
		check, _ := checkBoth(t, root)
		requirePasses(t, check)
	})

	// The carry, with aliases off, that moves Follower, whose import of model a baseline line of
	// asks exempts, out of asks/followers.go into asks' new package asks/followers, and deletes the
	// file it empties.
	followers := claimPath("asks/followers")
	sourceLine := "internal/dispatch/asks internal/dispatch/model dispatch-module-order-asks INFRA-7506"
	destinationLine := "internal/dispatch/asks/followers internal/dispatch/model dispatch-module-order-asks INFRA-7506"
	followersBase := map[string]string{
		claimPath("asks/followers.go"): "package asks\n\n" + importLine("internal/dispatch/model") + "\ntype Follower struct{ Item model.Item }\n",
		fixtureBase:                    sourceLine + "\n",
	}
	followersCarry := func(t *testing.T, root string) {
		carry(t, root, map[string]string{followers + "/follower.go": "package followers\n\n" + importLine("internal/dispatch/model") + "\ntype Follower struct{ Item model.Item }\n"},
			claimPath("asks/followers.go"))
	}

	t.Run("a carry of a declaration whose import the baseline exempts in the source", func(t *testing.T) {
		t.Parallel()
		root := carryBase(t, followersBase, nil)
		prepare(t, root, followers, destinationLine)
		check, exact := checkBoth(t, root)
		for _, r := range []checkResult{check, exact} {
			requirePasses(t, r, unused(destinationLine, "no import needs it"))
		}
		followersCarry(t, root)
		check, exact = checkBoth(t, root)
		for _, r := range []checkResult{check, exact} {
			requirePasses(t, r, unused(sourceLine, "no import needs it"))
		}
	})

	t.Run("the same carry with no line for the destination", func(t *testing.T) {
		t.Parallel()
		root := carryBase(t, followersBase, nil)
		prepare(t, root, followers)
		followersCarry(t, root)
		check, _ := checkBoth(t, root)
		requireFailure(t, check, baselineFile+": no line holds internal/dispatch/asks/followers internal/dispatch/model dispatch-module-order-asks: the rule dispatch-module-order-asks refuses the import of "+
			own+"model in "+followers+"/follower.go")
	})

	// The carry, with aliases off, that moves every declaration out of access.go, the only
	// non-test file of projects' only package, into identity's new package identity/zzaccess, and
	// deletes access.go: the source directory holds no importable package.
	zzaccess := claimPath("identity/zzaccess")
	accessLine := "internal/dispatch/access internal/dispatch/model dispatch-module-order-projects INFRA-7502"
	zzaccessLine := "internal/dispatch/identity/zzaccess internal/dispatch/model dispatch-module-order-identity INFRA-7502"
	// emptyingCarry gives the preparation's head's committed rules and the carry's head.
	emptyingCarry := func(t *testing.T) (map[string]rule, string) {
		root := carryBase(t, map[string]string{
			claimPath("access/access.go"): "package access\n\n" + importLine("internal/dispatch/model") + "\ntype Grant struct{ Item model.Item }\n",
			fixtureBase:                   accessLine + "\n",
		}, nil)
		prepare(t, root, zzaccess, zzaccessLine)
		check, _ := checkBoth(t, root)
		requirePasses(t, check, unused(zzaccessLine, "no import needs it"))
		prepared, _ := readFixtureLint(t, root)
		carry(t, root, map[string]string{zzaccess + "/grant.go": "package zzaccess\n\n" + importLine("internal/dispatch/model") + "\ntype Grant struct{ Item model.Item }\n"},
			claimPath("access/access.go"))
		return prepared, root
	}

	t.Run("a carry that empties its source package", func(t *testing.T) {
		t.Parallel()
		prepared, root := emptyingCarry(t)
		entry := own + "access$"
		// Each committed exact entry of the source, read from the preparation's outputs.
		want := []string{
			"warning: pattern of no package: " + lintPackagesFile + " holds ./internal/dispatch/access/..., which covers no package that the lint must load",
			"warning: unused rule: " + section + "the committed rule dispatch-module-order-projects, which write does not make, matches no file",
			unused(accessLine, "write makes no rule dispatch-module-order-projects"),
		}
		var holding []string
		for name, r := range prepared {
			for _, list := range []struct {
				name    string
				entries []string
			}{{"deny", r.Deny}, {"allow", r.Allow}} {
				if slices.Contains(list.entries, entry) {
					holding = append(holding, name)
					want = append(want, "warning: stale entry: "+section+"the committed rule "+name+" holds the "+list.name+" entry "+entry+", and "+claimPath("access")+" holds no importable package")
				}
			}
		}
		slices.Sort(holding)
		for _, name := range []string{orderPrefix + "lib", orderPrefix + "platform", libEnvoyRule} {
			if !slices.Contains(holding, name) {
				t.Errorf("the preparation's rules that hold %s are %v; want %s among them", entry, holding, name)
			}
		}
		if slices.Contains(holding, orderPrefix+"identity") {
			t.Errorf("the preparation's rules that hold %s are %v; want identity's not among them, since its closure holds projects", entry, holding)
		}
		check, exact := checkBoth(t, root)
		requirePasses(t, check, want...)
		requireFailure(t, exact, lintFile+": the rules section differs from the bytes that write prints there")
	})

	for _, tc := range []struct {
		name string
		edit func(*testing.T) func([]rule, []exclusion) ([]rule, []exclusion)
		want string
	}{
		{"a committed extra exact entry for a package of a claimed directory", func(t *testing.T) func([]rule, []exclusion) ([]rule, []exclusion) {
			return editRule(t, orderPrefix+"identity", func(r *rule) { r.Deny = append(r.Deny, own+"text$") })
		}, section + "the committed rule dispatch-module-order-identity holds the deny entry " + own + "text$, and write's rule does not"},
		{"a committed extra allow entry for a live shared package outside the walk", func(t *testing.T) func([]rule, []exclusion) ([]rule, []exclusion) {
			return editRule(t, libEnvoyRule, func(r *rule) { r.Allow = append(r.Allow, fixtureMod+"/internal/pglisten$") })
		}, section + "the committed rule " + libEnvoyRule + " holds the allow entry " + fixtureMod + "/internal/pglisten$, and write's rule does not"},
		{"a stale entry under a prefix entry of its list", func(t *testing.T) func([]rule, []exclusion) ([]rule, []exclusion) {
			return editRule(t, cipherRule, func(r *rule) { r.Deny = append(r.Deny, fixtureMod+"/internal/cipher/zzgone$") })
		}, section + "the committed rule " + cipherRule + " holds the deny entry " + fixtureMod + "/internal/cipher/zzgone$, and write's rule does not"},
	} {
		t.Run("that carry's head with "+tc.name, func(t *testing.T) {
			t.Parallel()
			_, root := emptyingCarry(t)
			editSections(t, root, tc.edit(t))
			check, _ := checkBoth(t, root)
			requireFailure(t, check, tc.want)
		})
	}

	t.Run("a carry that empties a claimed file with a braced name", func(t *testing.T) {
		t.Parallel()
		braced := claimPath("api/zz_{key}.go")
		// zzoutside holds a package outside api's closure, which otherwise holds every module, so
		// that api has an order rule to hold the braced claim's ! entry.
		root := carryBase(t, map[string]string{braced: "package api\n\nfunc Key() {}\n", claimPath("zzoutside/zzoutside.go"): "package zzoutside\n"},
			func(modules map[string]*moduleSpec) {
				modules["platform"].claims = append(modules["platform"].claims, braced)
				modules["zzoutside"] = &moduleSpec{[]string{"dispatch-lib"}, []string{claimPath("zzoutside")}}
			})
		zzkey := claimPath("outbox/zzkey")
		prepare(t, root, zzkey)
		check, _ := checkBoth(t, root)
		requirePasses(t, check)
		carry(t, root, map[string]string{zzkey + "/key.go": "package zzkey\n\nfunc Key() {}\n"}, braced)
		check, _ = checkBoth(t, root)
		requirePasses(t, check, "warning: claim of no file: dispatch-platform.md claims "+braced+", which names no file")

		escaped := "**/" + dispatchDir + `/api/zz_\{key\}.go`
		committed, _ := readFixtureLint(t, root)
		written := map[string]rule{}
		for _, r := range writtenModel(t, root).Rules {
			written[r.Name] = r
		}
		for name, rules := range map[string]map[string]rule{"the committed": committed, "write's": written} {
			if !slices.Contains(rules[orderPrefix+"platform"].Files, escaped) || !slices.Contains(rules[orderPrefix+"api"].Files, "!"+escaped) {
				t.Errorf("%s files: platform %v, api %v; want %s in platform's and its ! entry in api's", name, rules[orderPrefix+"platform"].Files, rules[orderPrefix+"api"].Files, escaped)
			}
		}
	})

	t.Run("a carry that empties the only claimed file of a shared directory", func(t *testing.T) {
		t.Parallel()
		root := sharedPieceCarryHead(t)
		check, _ := checkBoth(t, root)
		requirePasses(t, check, "warning: pattern of no package: "+lintPackagesFile+" holds ./internal/sharedpiece/..., which covers no package that the lint must load")
	})

	t.Run("that carry's head with no pattern of a package that still holds a claimed file", func(t *testing.T) {
		t.Parallel()
		root := sharedPieceCarryHead(t)
		editText(t, root, fixtureList, func(text string) string { return strings.Replace(text, "./internal/cistore/...\n", "", 1) })
		check, _ := checkBoth(t, root)
		requireFailure(t, check, lintPackagesFile+": "+tables.EnvoyTree+"/internal/cistore: the second list covers it and the first does not")
	})

	// The extraction that keeps aliases, from model into graph's family, a module outside model's
	// closure: the carry writes a //go:fix inline alias in the source, which then imports the
	// destination.
	family := tables.WireRoot + "/graph"
	familyLine := "dispatchwire/graph internal/dispatch/text dispatch-wire-families INFRA-7104"
	aliasLine := "internal/dispatch/model dispatchwire/graph dispatch-module-order-model INFRA-7499"
	anchorBase := map[string]string{claimPath("model/anchor.go"): "package model\n\n" + importLine("internal/dispatch/text") + "\ntype Anchor struct{ Origin text.Origin }\n"}
	anchorCarry := func(t *testing.T, root string) {
		carry(t, root, map[string]string{
			family + "/anchor.go":        "package graph\n\n" + importLine("internal/dispatch/text") + "\ntype Anchor struct{ Origin text.Origin }\n",
			claimPath("model/anchor.go"): "package model\n\n" + importLine("dispatchwire/graph") + "\n//go:fix inline\ntype Anchor = graph.Anchor\n",
		})
	}

	t.Run("an extraction that keeps aliases into a family outside the source's closure", func(t *testing.T) {
		t.Parallel()
		root := carryBase(t, anchorBase, nil)
		prepare(t, root, family, familyLine, aliasLine)
		check, _ := checkBoth(t, root)
		requirePasses(t, check, unused(familyLine, "no import needs it"), unused(aliasLine, "no import needs it"))
		anchorCarry(t, root)
		check, _ = checkBoth(t, root)
		requirePasses(t, check)
	})

	t.Run("the same extraction with no line for the source's import", func(t *testing.T) {
		t.Parallel()
		root := carryBase(t, anchorBase, nil)
		prepare(t, root, family, familyLine)
		anchorCarry(t, root)
		check, _ := checkBoth(t, root)
		requireFailure(t, check, baselineFile+": no line holds internal/dispatch/model dispatchwire/graph dispatch-module-order-model: the rule dispatch-module-order-model refuses the import of "+
			fixtureMod+"/dispatchwire/graph in "+claimPath("model/anchor.go"))
	})

	// The extraction with aliases off, from lib's text into projects' new package access/zzclip,
	// which rewrites platform's caller to import the destination.
	zzclip := claimPath("access/zzclip")
	callerLine := "internal/dispatch/outbox internal/dispatch/access/zzclip dispatch-module-order-platform INFRA-7487"
	clipBase := map[string]string{
		claimPath("text/clip.go"):     "package text\n\nfunc Clip() {}\n",
		claimPath("outbox/outbox.go"): "package outbox\n\n" + importLine("internal/dispatch/text") + "\nvar _ = text.Clip\n",
	}
	clipCarry := func(t *testing.T, root string) {
		carry(t, root, map[string]string{
			zzclip + "/clip.go":           "package zzclip\n\nfunc Clip() {}\n",
			claimPath("outbox/outbox.go"): "package outbox\n\n" + importLine("internal/dispatch/access/zzclip") + "\nvar _ = zzclip.Clip\n",
		}, claimPath("text/clip.go"))
	}

	t.Run("an extraction with aliases off that rewrites a caller of another module", func(t *testing.T) {
		t.Parallel()
		root := carryBase(t, clipBase, nil)
		prepare(t, root, zzclip, callerLine)
		check, _ := checkBoth(t, root)
		requirePasses(t, check, unused(callerLine, "no import needs it"))
		clipCarry(t, root)
		check, _ = checkBoth(t, root)
		requirePasses(t, check)
	})

	t.Run("the same extraction with no line for the caller's import", func(t *testing.T) {
		t.Parallel()
		root := carryBase(t, clipBase, nil)
		prepare(t, root, zzclip)
		clipCarry(t, root)
		check, _ := checkBoth(t, root)
		requireFailure(t, check, baselineFile+": no line holds internal/dispatch/outbox internal/dispatch/access/zzclip dispatch-module-order-platform: the rule dispatch-module-order-platform refuses the import of "+
			own+"access/zzclip in "+claimPath("outbox/outbox.go"))
	})
}

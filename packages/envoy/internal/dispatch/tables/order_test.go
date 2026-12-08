package tables

//ci:reads .dispatch/architecture/** TestEachModuleOfTheOrderHasOneNote reads the architecture notes under -dispatch-root, their front matter's keys among them.

import (
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/architecture/notes"
	"gopkg.in/yaml.v3"
)

// The 24 module notes of the module order, and the existing notes that the modules took under them,
// each with the module note that is its parent.
var (
	moduleNoteIDs = []string{
		"dispatch-agents", "dispatch-api", "dispatch-app", "dispatch-architecture", "dispatch-asks", "dispatch-checks",
		"dispatch-deploys", "dispatch-documents", "dispatch-github", "dispatch-going", "dispatch-graph",
		"dispatch-identity", "dispatch-issues", "dispatch-legion", "dispatch-lib", "dispatch-live", "dispatch-loadtest",
		"dispatch-model", "dispatch-platform", "dispatch-posts", "dispatch-priorities", "dispatch-projects",
		"dispatch-search", "dispatch-usecases",
	}
	notesUnderModules = map[string]string{
		"dispatch-auth": "dispatch-identity", "dispatch-delivery": "dispatch-deploys", "dispatch-docs": "dispatch-documents",
		"dispatch-duty": "dispatch-platform", "dispatch-embedqueue": "dispatch-search", "dispatch-events": "dispatch-platform",
		"dispatch-outbox": "dispatch-platform", "dispatch-pmdoc": "dispatch-lib", "dispatch-redeliver": "dispatch-platform",
		"dispatch-refs": "dispatch-graph", "dispatch-store": "dispatch-platform", "dispatch-text": "dispatch-lib",
		"dispatch-textversions": "dispatch-search",
	}
)

func TestEachModuleOfTheOrderHasOneNote(t *testing.T) {
	repo := os.DirFS(*dispatchRoot)
	model, err := readArchitectureNotes(repo)
	if err != nil {
		t.Fatal(err)
	}
	byID := map[string]notes.Component{}
	for _, note := range model.Components {
		byID[note.ID] = note
	}
	var problems []string
	for _, id := range moduleNoteIDs {
		switch note, ok := byID[id]; {
		case !ok:
			problems = append(problems, "the module note "+id+".md is absent")
		case note.Parent != "dispatch-server":
			problems = append(problems, id+".md has the parent "+note.Parent+", not dispatch-server")
		default:
			data, err := os.ReadFile(filepath.Join(*dispatchRoot, ArchitectureDir, id+".md"))
			if err != nil {
				t.Fatal(err)
			}
			for _, key := range frontMatterKeys(t, id, data) {
				if !slices.Contains([]string{"title", "parent", "depends_on", "paths"}, key) {
					problems = append(problems, id+".md sets the key "+key+"; a module note uses only title, parent, depends_on and paths")
				}
			}
			if strings.TrimSpace(note.Prose) != "" {
				problems = append(problems, id+".md has a body; a module note has front matter only")
			}
		}
	}
	for _, note := range model.Components {
		if note.Parent == "dispatch-server" && !slices.Contains(moduleNoteIDs, note.ID) {
			problems = append(problems, note.ID+".md is under dispatch-server and is no module note of the order")
		}
	}
	for _, id := range slices.Sorted(maps.Keys(notesUnderModules)) {
		switch note, ok := byID[id]; {
		case !ok:
			problems = append(problems, id+".md is absent")
		case note.Parent != notesUnderModules[id]:
			problems = append(problems, id+".md has the parent "+note.Parent+", not "+notesUnderModules[id])
		}
	}
	if len(problems) > 0 {
		t.Errorf("%d problems:\n%s", len(problems), strings.Join(problems, "\n"))
	}
}

// frontMatterKeys returns the keys that a note's front matter sets, as written, so a key set to
// its zero value (external: false) is named too.
func frontMatterKeys(t *testing.T, id string, data []byte) []string {
	t.Helper()
	opener, rest, _ := strings.Cut(string(data), "\n")
	if strings.TrimSuffix(opener, "\r") != "---" {
		return nil
	}
	var block []string
	for _, line := range strings.Split(rest, "\n") {
		if strings.TrimSuffix(line, "\r") == "---" {
			break
		}
		block = append(block, line)
	}
	var matter map[string]yaml.Node
	if err := yaml.Unmarshal([]byte(strings.Join(block, "\n")), &matter); err != nil {
		t.Fatalf("%s.md: front matter: %v", id, err)
	}
	keys := make([]string, 0, len(matter))
	for key := range matter {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

func TestWhichPackagesAreTestSupport(t *testing.T) {
	for _, tc := range []struct {
		name string
		dir  string
		want bool
	}{
		{"a last element that ends in test", dispatchDir + "/store/storetest", true},
		{"loadtest", EnvoyTree + "/loadtest", true},
		{"testlimits", dispatchDir + "/testlimits", true},
		{"benchtime", dispatchDir + "/benchtime", true},
		{"tests3", EnvoyTree + "/internal/tests3", true},
		{"a package below a test-support package", dispatchDir + "/store/storetest/lockstep", true},
		{"a package below testlimits", dispatchDir + "/testlimits/zzsub", true},
		{"a package below loadtest", EnvoyTree + "/loadtest/vm", true},
		{"text", dispatchDir + "/text", false},
		{"texttrees", dispatchDir + "/texttrees", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsTestSupport(tc.dir); got != tc.want {
				t.Errorf("IsTestSupport(%q) = %v, want %v", tc.dir, got, tc.want)
			}
		})
	}
}

func TestTheOrderNamesEachRefusedNoteSet(t *testing.T) {
	order := func(lib, platform, issues, asks, app, api, loadtest []string) map[string]string {
		return map[string]string{
			ArchitectureDir + "/dispatch-server.md":   "---\ntitle: Dispatch server\n---\nDispatch.\n",
			ArchitectureDir + "/dispatch-zzleaf.md":   noteText("dispatch-server", nil, dispatchDir+"/zzleaf"),
			ArchitectureDir + "/dispatch-lib.md":      noteText("dispatch-server", lib, dispatchDir+"/lib"),
			ArchitectureDir + "/dispatch-platform.md": noteText("dispatch-server", platform, dispatchDir+"/platform"),
			ArchitectureDir + "/dispatch-issues.md":   noteText("dispatch-server", issues, dispatchDir+"/issues"),
			ArchitectureDir + "/dispatch-asks.md":     noteText("dispatch-server", asks, dispatchDir+"/asks"),
			ArchitectureDir + "/dispatch-model.md":    noteText("dispatch-server", []string{"dispatch-lib"}, dispatchDir+"/model"),
			ArchitectureDir + "/dispatch-api.md":      noteText("dispatch-server", api, dispatchDir+"/api"),
			ArchitectureDir + "/dispatch-app.md":      noteText("dispatch-server", app, EnvoyTree+"/cmd/dispatch"),
			ArchitectureDir + "/dispatch-loadtest.md": noteText("dispatch-server", loadtest, EnvoyTree+"/loadtest"),
		}
	}
	lib, platform := []string(nil), []string{"dispatch-lib"}
	issues, asks := []string{"dispatch-platform", "dispatch-lib"}, []string{"dispatch-issues", "dispatch-lib"}
	app := []string{"dispatch-asks", "dispatch-api", "dispatch-model"}
	api := []string{"dispatch-asks", "dispatch-model"}
	loadtest := []string{"dispatch-asks"}

	t.Run("the order", func(t *testing.T) {
		set := loadFixture(t, order(lib, platform, issues, asks, app, api, loadtest))
		if problems := set.OrderProblems(); len(problems) > 0 {
			t.Errorf("OrderProblems() = %v, want none", problems)
		}
		for module, want := range map[string][]string{
			"app":    {"api", "asks", "issues", "lib", "model", "platform"},
			"asks":   {"issues", "lib", "platform"},
			"lib":    nil,
			"zzleaf": nil,
		} {
			if got := set.Closure(module); !slices.Equal(got, want) {
				t.Errorf("Closure(%q) = %v, want %v", module, got, want)
			}
		}
	})
	for _, tc := range []struct {
		name  string
		files map[string]string
		want  []string
	}{
		{"a depends_on cycle", order(lib, platform, append(issues, "dispatch-asks"), asks, app, api, loadtest),
			[]string{"make a cycle: dispatch-asks -> dispatch-issues -> dispatch-asks"}},
		{"dispatch-lib names a module", order([]string{"dispatch-zzleaf"}, platform, issues, asks, app, api, loadtest),
			[]string{"dispatch-lib.md: depends_on names the module note dispatch-zzleaf"}},
		{"dispatch-platform names a module other than lib", order(lib, []string{"dispatch-lib", "dispatch-zzleaf"}, issues, asks, app, api, loadtest),
			[]string{"dispatch-platform.md: depends_on names the module note dispatch-zzleaf"}},
		{"a note other than dispatch-app and dispatch-api names model", order(lib, platform, append(issues, "dispatch-model"), asks, app, api, loadtest),
			[]string{
				"dispatch-issues.md: the closure of issues holds model, by dispatch-issues -> dispatch-model",
				"dispatch-asks.md: the closure of asks holds model, by dispatch-asks -> dispatch-issues -> dispatch-model",
				"dispatch-loadtest.md: the closure of loadtest holds model, by dispatch-loadtest -> dispatch-asks -> dispatch-issues -> dispatch-model",
			}},
		{"dispatch-loadtest names dispatch-app", order(lib, platform, issues, asks, app, api, append(loadtest, "dispatch-app")),
			[]string{
				"dispatch-loadtest.md: the closure of loadtest holds app, by dispatch-loadtest -> dispatch-app",
				"dispatch-loadtest.md: the closure of loadtest holds api, by dispatch-loadtest -> dispatch-app -> dispatch-api",
				"dispatch-loadtest.md: the closure of loadtest holds model, by dispatch-loadtest -> dispatch-app -> dispatch-model",
			}},
		{"dispatch-api names dispatch-loadtest", order(lib, platform, issues, asks, app, append(api, "dispatch-loadtest"), loadtest),
			[]string{"dispatch-api.md: the closure of api holds loadtest, by dispatch-api -> dispatch-loadtest"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			problems := loadFixture(t, tc.files).OrderProblems()
			for _, want := range tc.want {
				if !slices.ContainsFunc(problems, func(p Problem) bool { return strings.Contains(p.Message, want) }) {
					t.Errorf("OrderProblems() = %v, want one with %q", problems, want)
				}
			}
			if len(problems) != len(tc.want) {
				t.Errorf("OrderProblems() = %v, want only %d", problems, len(tc.want))
			}
		})
	}

	t.Run("a claim of one module inside another's inside the first's", func(t *testing.T) {
		files := order(lib, platform, issues, asks, app, api, loadtest)
		files[ArchitectureDir+"/dispatch-platform.md"] = noteText("dispatch-server", platform, dispatchDir+"/outbox", dispatchDir+"/outbox/copyrule/zz.go")
		files[ArchitectureDir+"/dispatch-asks.md"] = noteText("dispatch-server", asks, dispatchDir+"/outbox/copyrule")
		files[dispatchDir+"/outbox/copyrule/zz.go"] = "package copyrule\n"
		problems := loadFixture(t, files).OrderProblems()
		want := `the claim "` + dispatchDir + `/outbox/copyrule/zz.go" (dispatch-platform.md) lies inside the claim "` + dispatchDir +
			`/outbox/copyrule" (dispatch-asks.md), which lies inside the claim "` + dispatchDir + `/outbox" (dispatch-platform.md)`
		if len(problems) != 1 || !strings.Contains(problems[0].Message, want) {
			t.Errorf("OrderProblems() = %v, want only one with %q", problems, want)
		}
	})

	t.Run("claims under dispatchwire", func(t *testing.T) {
		files := order(lib, platform, issues, asks, app, api, loadtest)
		files[ArchitectureDir+"/dispatch-lib.md"] = noteText("dispatch-server", lib, WireRoot, WireRoot+"/blocks", WireRoot+"/doctree", WireRoot+"/events", WireRoot+"/zzother")
		files[ArchitectureDir+"/dispatch-issues.md"] = noteText("dispatch-server", issues, WireRoot+"/issues", WireRoot+"/events/issues.go")
		files[ArchitectureDir+"/dispatch-asks.md"] = noteText("dispatch-server", asks, WireRoot+"/asks", WireRoot+"/posts", WireRoot+"/events/zzother.go")
		files[ArchitectureDir+"/dispatch-platform.md"] = noteText("dispatch-server", platform, WireRoot+"/blocks/zzpart")
		var refused []string
		for _, p := range loadFixture(t, files).OrderProblems() {
			refused = append(refused, p.Path)
		}
		slices.Sort(refused)
		if want := []string{WireRoot + "/blocks/zzpart", WireRoot + "/events/zzother.go", WireRoot + "/posts", WireRoot + "/zzother"}; !slices.Equal(refused, want) {
			t.Errorf("OrderProblems() names %v, want %v", refused, want)
		}
	})
}

// claimRulesOfTheOrder holds the rows of TestTheMostSpecificClaimWins of the module order: the
// claim rule of a package against a file claim, globs and literal claims, and the claims that
// OrderProblems refuses.
func claimRulesOfTheOrder(t *testing.T) {
	api := dispatchDir + "/api"
	noteFiles := func(apiClaims []string, gammaClaims ...string) map[string]string {
		files := map[string]string{
			ArchitectureDir + "/dispatch-server.md": "---\ntitle: Dispatch server\n---\nDispatch.\n",
			ArchitectureDir + "/dispatch-api.md":    noteText("dispatch-server", nil, append([]string{api}, apiClaims...)...),
			api + "/api.go":                         "package api\n",
		}
		if len(gammaClaims) > 0 {
			files[ArchitectureDir+"/dispatch-gamma.md"] = noteText("dispatch-server", nil, gammaClaims...)
		}
		return files
	}

	t.Run("a package that holds a file claim of another module is the directory's module", func(t *testing.T) {
		files := noteFiles(nil, api+"/claimed.go")
		files[api+"/claimed.go"] = "package api\n"
		set := loadFixture(t, files)
		if got := set.PackageModule(api); got != "api" {
			t.Errorf("PackageModule(%q) = %q, want api", api, got)
		}
		if got, err := set.ModuleOf(api + "/claimed.go"); err != nil || got != "gamma" {
			t.Errorf("ModuleOf(claimed.go) = %q, %v, want gamma", got, err)
		}
	})

	t.Run("a claim of an absent path that holds ** is an OrderProblems line", func(t *testing.T) {
		problems := loadFixture(t, noteFiles([]string{api + "/zz**.go"})).OrderProblems()
		if !hasProblem(problems, api+"/zz**.go", "holds **") {
			t.Errorf("OrderProblems() = %v, want the claim %s/zz**.go named", problems, api)
		}
	})

	t.Run("a claim zz*.go is a glob that matches an existing zzone.go", func(t *testing.T) {
		files := noteFiles(nil, api+"/zz*.go")
		files[api+"/zzone.go"] = "package api\n"
		set := loadFixture(t, files)
		for name, want := range map[string]string{api + "/zzone.go": "gamma", api + "/api.go": "api"} {
			if got, err := set.ModuleOf(name); err != nil || got != want {
				t.Errorf("ModuleOf(%q) = %q, %v, want %q", name, got, err, want)
			}
		}
	})

	t.Run("an existing non-test file zz?.go is an OrderProblems line", func(t *testing.T) {
		files := noteFiles(nil)
		files[api+"/zz?.go"] = "package api\n"
		problems := loadFixture(t, files).OrderProblems()
		if !hasProblem(problems, api+"/zz?.go", "holds * or ?") {
			t.Errorf("OrderProblems() = %v, want %s/zz?.go named", problems, api)
		}
	})

	t.Run("a directory claim zz+dir is an OrderProblems line and a file claim zz+file.go is not", func(t *testing.T) {
		dir := dispatchDir + "/zz+dir"
		files := noteFiles([]string{dir}, api+"/zz+file.go")
		files[dir+"/dir.go"] = "package dir\n"
		files[api+"/zz+file.go"] = "package api\n"
		problems := loadFixture(t, files).OrderProblems()
		if !hasProblem(problems, dir, "regexp.QuoteMeta") || !hasProblem(problems, dir, "claimed by dispatch-api.md") {
			t.Errorf("OrderProblems() = %v, want %s named with its note", problems, dir)
		}
		if hasProblem(problems, api+"/zz+file.go", "") {
			t.Errorf("OrderProblems() = %v, want no line for the file claim zz+file.go", problems)
		}
	})

	t.Run("a claim zz_{key}.go of an absent file is a literal claim that matches no file", func(t *testing.T) {
		files := noteFiles(nil, api+"/zz_{key}.go")
		files[api+"/zz_key.go"] = "package api\n"
		set := loadFixture(t, files)
		if problems := set.OrderProblems(); len(problems) > 0 {
			t.Errorf("OrderProblems() = %v, want none", problems)
		}
		if got, err := set.ModuleOf(api + "/zz_key.go"); err != nil || got != "api" {
			t.Errorf("ModuleOf(zz_key.go) = %q, %v, want api, the directory's module", got, err)
		}
		if got, want := set.ClaimsOfNoFile(), []Claim{{Note: "dispatch-gamma", Path: api + "/zz_{key}.go"}}; !slices.Equal(got, want) {
			t.Errorf("ClaimsOfNoFile() = %v, want %v", got, want)
		}
	})

	t.Run("a family of an absent directory holds its first package", func(t *testing.T) {
		family := WireRoot + "/zzfam"
		files := map[string]string{
			ArchitectureDir + "/dispatch-server.md": "---\ntitle: Dispatch server\n---\nDispatch.\n",
			ArchitectureDir + "/dispatch-zzfam.md":  noteText("dispatch-server", nil, family),
			sharedPackagesFile:                      "",
		}
		set := loadFixture(t, files)
		for _, dir := range []string{family, family + "/sub"} {
			if got := set.PackageModule(dir); got != "zzfam" {
				t.Errorf("before the family exists, PackageModule(%q) = %q, want zzfam", dir, got)
			}
		}
		files[family+"/fam.go"] = "package zzfam\n"
		root := writeTree(t, files)
		set, problems := inventoryProblems(t, os.DirFS(root), inventoryLists{})
		if problems = append(problems, set.OrderProblems()...); len(problems) > 0 {
			t.Errorf("the inventory and OrderProblems name %v, want nothing", problems)
		}
		pkgs, err := set.Packages()
		if err != nil || !slices.ContainsFunc(pkgs, func(p Package) bool { return p.Dir == family }) || set.PackageModule(family) != "zzfam" {
			t.Errorf("Packages() = %v, %v, want %s held by zzfam", pkgs, err, family)
		}
	})
}

// noteText is a note's file with its parent, depends_on and claims.
func noteText(parent string, dependsOn []string, claims ...string) string {
	text := "---\nparent: " + parent + "\n"
	if len(dependsOn) > 0 {
		text += "depends_on: [" + strings.Join(dependsOn, ", ") + "]\n"
	}
	text += "paths:\n"
	for _, name := range claims {
		text += "  - '" + name + "'\n"
	}
	return text + "---\nA note.\n"
}

// writeTree writes a fixture repository under a directory of the test's and returns its root.
func writeTree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for name, data := range files {
		file := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

// loadFixture reads the notes of a fixture repository and fails on a load error.
func loadFixture(t *testing.T, files map[string]string) *Set {
	t.Helper()
	set, err := ReadModules(os.DirFS(writeTree(t, files)))
	if err != nil {
		t.Fatal(err)
	}
	return set
}

// hasProblem says whether a problem names path (any path, where path is "") and holds phrase.
func hasProblem(problems []Problem, path, phrase string) bool {
	return slices.ContainsFunc(problems, func(p Problem) bool {
		return (path == "" || p.Path == path) && strings.Contains(p.Message, phrase)
	})
}

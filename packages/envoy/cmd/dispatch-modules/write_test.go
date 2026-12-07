package main

//ci:reads .dispatch/architecture/** TestNoRuleIsWrittenWithoutAFile builds write's model from the real module notes.
//ci:reads packages/envoy/** TestNoRuleIsWrittenWithoutAFile walks packages/envoy through tables.TreePackages and tables.LintPackages, and reads packages/envoy/go.mod and cmd/dispatch-modules/baseline.txt; TestWriteKeepsEveryLineOutsideItsMarkers copies packages/envoy/.golangci-boundaries.yml into its fixture.

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/tables"
)

// realEnvoy is packages/envoy of this checkout, from the test's package directory.
const realEnvoy = "../.."

func TestTwoOwnersInOnePackage(t *testing.T) {
	t.Parallel()
	const braced = "route_api_v2_issues_{key}_claim+put.go"
	alpha := dispatchDir + "/alpha"
	root := writeRepo(t, moduleRepo(map[string]*moduleSpec{
		"alpha": {nil, []string{alpha}},
		"beta":  {nil, []string{dispatchDir + "/beta", alpha + "/" + braced}},
		"gamma": {[]string{"dispatch-alpha"}, []string{dispatchDir + "/gamma"}},
		"delta": {[]string{"dispatch-beta"}, []string{dispatchDir + "/delta"}},
	}, map[string]string{
		alpha + "/a.go":             "package alpha\n",
		alpha + "/other.go":         "package alpha\n",
		alpha + "/" + braced:        "package alpha\n",
		dispatchDir + "/beta/b.go":  "package beta\n",
		dispatchDir + "/gamma/g.go": "package gamma\n",
		dispatchDir + "/delta/d.go": "package delta\n",
	}))
	rules := mustWrite(t, root)

	escaped := "**/" + alpha + `/route_api_v2_issues_\{key\}_claim+put.go`
	beta, alphaRule := rules[orderPrefix+"beta"], rules[orderPrefix+"alpha"]
	if !slices.Contains(beta.Files, escaped) {
		t.Errorf("%sbeta files = %v, want %s, its braces escaped", orderPrefix, beta.Files, escaped)
	}
	if !slices.Contains(alphaRule.Files, "!"+escaped) {
		t.Errorf("%salpha files = %v, want the same entry excluded, !%s", orderPrefix, alphaRule.Files, escaped)
	}
	betaRule, alphaCompiled := compiled(t, beta), compiled(t, alphaRule)
	for _, name := range []string{"a.go", "other.go", braced} {
		file := alpha + "/" + name
		if got, want := betaRule.matchesFile("/"+file), name == braced; got != want {
			t.Errorf("%sbeta matches %s: %v, want %v", orderPrefix, file, got, want)
		}
		if got, want := alphaCompiled.matchesFile("/"+file), name != braced; got != want {
			t.Errorf("%salpha matches %s: %v, want %v", orderPrefix, file, got, want)
		}
	}

	alphaPath, betaPath := fixtureMod+"/internal/dispatch/alpha$", fixtureMod+"/internal/dispatch/beta$"
	if got := entriesNaming(rules, alphaPath); !slices.Equal(got, []string{orderPrefix + "beta", orderPrefix + "delta"}) {
		t.Errorf("the rules that name %s are %v, want beta's and delta's, which may not import alpha, the package's module", alphaPath, got)
	}
	if got := entriesNaming(rules, betaPath); !slices.Equal(got, []string{orderPrefix + "alpha", orderPrefix + "gamma"}) {
		t.Errorf("the rules that name %s are %v, want alpha's and gamma's", betaPath, got)
	}
	for name, r := range rules {
		for _, entry := range slices.Concat(r.Deny, r.Allow) {
			if strings.Contains(entry, "route_api") {
				t.Errorf("%s names the file claim %s in a list; a file claim is in no deny or allow list", name, entry)
			}
		}
	}
}

// TestATreeEntryMatchesAsDepguardsGlobDoes holds the entries to what gobwas glob v0.2.3, which
// depguard compiles a files entry with, was measured to match: **/a/**.go matches each .go file at
// or below a, and an alternation is refused, since gobwas matches no file with **/a/{**/,}*.go.
func TestATreeEntryMatchesAsDepguardsGlobDoes(t *testing.T) {
	t.Parallel()
	entry := treeFiles(tables.EnvoyTree + "/a")
	tree := compiled(t, rule{Name: "tree", Files: []string{entry}})
	for file, want := range map[string]bool{
		"/r/" + tables.EnvoyTree + "/a/b.go":     true,
		"/r/" + tables.EnvoyTree + "/a/c/d/b.go": true,
		"/r/" + tables.EnvoyTree + "/ab/b.go":    false,
		"/r/" + tables.EnvoyTree + "/a/b.gox":    false,
	} {
		if got := tree.matchesFile(file); got != want {
			t.Errorf("%s matches %s: %v, want %v", entry, file, got, want)
		}
	}
	if _, err := compileRule(rule{Name: "alternation", Files: []string{"**/" + tables.EnvoyTree + "/a/{**/,}*.go"}}); err == nil {
		t.Error("compileRule reads the alternation {**/,}, which gobwas glob v0.2.3 matches to no file")
	}
}

// TestAStandardLibraryEntryMatchesNoDottedImport holds a rule's lists to depguard v2.2.1's
// strInPrefixList: an entry with no . and no /, as $gostd expands to, matches no import that holds
// a dot, so $gostd's entry go allows no golang.org/x package.
func TestAStandardLibraryEntryMatchesNoDottedImport(t *testing.T) {
	t.Parallel()
	std := compiled(t, rule{Name: "std", ListMode: "strict", Files: []string{"**/*.go"}, Allow: []string{gostd, "github.com/zz/"}})
	for imp, want := range map[string]bool{
		"fmt":                        true,
		"net/http":                   true,
		"go/ast":                     true,
		"github.com/zz/kit":          true,
		"golang.org/x/sync/errgroup": false,
		"google.golang.org/grpc":     false,
		"gopkg.in/yaml.v3":           false,
		"github.com/other/kit":       false,
	} {
		if got := std.allows(imp); got != want {
			t.Errorf("a strict rule that allows %s and github.com/zz/ allows %s: %v, want %v", gostd, imp, got, want)
		}
	}
}

// TestARuleWithNoAllowEntryAllowsAsDepguardDoes holds a rule with deny entries and no allow entry
// to depguard v2.2.1's importAllowed: strict refuses every import, the standard library's and a
// third party's that no entry denies among them; original (also "") and lax refuse only a denied
// one.
func TestARuleWithNoAllowEntryAllowsAsDepguardDoes(t *testing.T) {
	t.Parallel()
	// Each import, and whether a deny entry matches it.
	imports := map[string]bool{"fmt": false, "net/http": true, "github.com/other/kit": false, "github.com/jackc/pgx/v5": true}
	for _, mode := range []string{"strict", "original", "", "lax"} {
		r := compiled(t, rule{Name: "empty-allow", ListMode: mode, Files: []string{"**/*.go"}, Deny: []string{"github.com/jackc/pgx/", "net/http$"}})
		for imp, denied := range imports {
			if got, want := r.allows(imp), mode != "strict" && !denied; got != want {
				t.Errorf("a rule of the list-mode %q with no allow entry that denies pgx and net/http allows %s: %v, want %v", mode, imp, got, want)
			}
		}
	}
}

func TestAModuleOwnsOnlyItsEventsFile(t *testing.T) {
	t.Parallel()
	events := tables.WireRoot + "/events"
	repo := func(eventsClaim string) map[string]string {
		return moduleRepo(map[string]*moduleSpec{
			"lib":        {nil, []string{tables.WireRoot, events}},
			"asks":       {[]string{"dispatch-lib"}, []string{dispatchDir + "/asks", tables.WireRoot + "/asks", eventsClaim}},
			"priorities": {[]string{"dispatch-lib"}, []string{tables.WireRoot + "/priorities", events + "/priorities.go"}},
			"solo":       {nil, []string{dispatchDir + "/solo"}},
		}, map[string]string{
			events + "/asks.go":                     "package events\n",
			events + "/issues.go":                   "package events\n",
			events + "/zz_closed_set_generated.go":  "// Code generated by the events generator. DO NOT EDIT.\n\npackage events\n",
			events + "/priorities.go":               "package events\n",
			tables.WireRoot + "/kit.go":             "package dispatchwire\n",
			tables.WireRoot + "/asks/asks.go":       "package asks\n",
			tables.WireRoot + "/zzother/zzother.go": "package zzother\n",
			dispatchDir + "/asks/asks.go":           "package asks\n",
			dispatchDir + "/solo/solo.go":           "package solo\n",
		})
	}
	root := writeRepo(t, repo(events+"/asks.go"))
	rules := mustWrite(t, root)

	entry := "**/" + events + "/asks.go"
	asks, lib, wire := rules[orderPrefix+"asks"], rules[orderPrefix+"lib"], rules[wireRule]
	if !slices.Contains(asks.Files, entry) || !slices.Contains(lib.Files, "!"+entry) || !slices.Contains(wire.Files, entry) {
		t.Errorf("files: asks %v, lib %v, wire %v; want %s in asks' and the wire rule's, and !%s in lib's", asks.Files, lib.Files, wire.Files, entry, entry)
	}
	for name, want := range map[string][3]bool{ // asks', lib's and the wire rule's
		"asks.go":                    {true, false, true},
		"issues.go":                  {false, true, false},
		"zz_closed_set_generated.go": {false, true, false},
	} {
		file := "/" + events + "/" + name
		got := [3]bool{compiled(t, asks).matchesFile(file), compiled(t, lib).matchesFile(file), compiled(t, wire).matchesFile(file)}
		if got != want {
			t.Errorf("%s matched by asks', lib's and the wire rule's files: %v, want %v", name, got, want)
		}
	}

	eventsPath := fixtureMod + "/dispatchwire/events$"
	if got := entriesNaming(rules, eventsPath); !slices.Equal(got, []string{libEnvoyRule, orderPrefix + "solo"}) {
		t.Errorf("the rules that name %s are %v, want only lib's allow list and solo's deny list: the package is lib's, whose directory holds it", eventsPath, got)
	}

	priorities, ok := rules[orderPrefix+"priorities"]
	if !ok || !slices.Contains(priorities.Files, "**/"+events+"/priorities.go") {
		t.Fatalf("%spriorities = %+v, %v; want a rule whose files name %s/priorities.go, the module's only source", orderPrefix, priorities, ok, events)
	}
	if !compiled(t, priorities).refuses(events+"/priorities.go", fixtureMod+"/dispatchwire/asks") {
		t.Errorf("%spriorities does not refuse an import of dispatchwire/asks in %s/priorities.go", orderPrefix, events)
	}
	if compiled(t, lib).refuses(events+"/priorities.go", fixtureMod+"/dispatchwire/asks") {
		t.Errorf("%slib decides %s/priorities.go, which priorities claims", orderPrefix, events)
	}

	t.Run("a package directly under dispatchwire that no module claims", func(t *testing.T) {
		// lib's claim of the root holds the root's own package, and a package below it only where lib
		// or the module of that name claims its directory.
		rootPath, zzother := fixtureMod+"/dispatchwire$", fixtureMod+"/dispatchwire/zzother$"
		if got := entriesNaming(rules, rootPath); !slices.Equal(got, []string{libEnvoyRule, orderPrefix + "solo", wireRule}) {
			t.Errorf("the rules that name %s are %v, want lib's allow list, solo's deny list and the wire rule's fixed allow entry: lib's claim of the root holds the root's package", rootPath, got)
		}
		if got := entriesNaming(rules, zzother); len(got) > 0 {
			t.Errorf("the rules that name %s are %v, want none: no module holds dispatchwire/zzother", zzother, got)
		}
		if file := tables.WireRoot + "/zzother/zzother.go"; compiled(t, lib).matchesFile("/" + file) {
			t.Errorf("%slib's files match %s, which no module holds", orderPrefix, file)
		}
	})

	for _, claim := range []string{events + "/issues.go", events} {
		other := writeRepo(t, repo(claim))
		before := outputs(t, other)
		if status, stderr := runCommand(t, other, "write"); status != 1 || !strings.Contains(stderr, claim) {
			t.Errorf("write with asks claiming %s exits %d: %s; want 1, naming the claim", claim, status, stderr)
		}
		if after := outputs(t, other); !maps.Equal(before, after) {
			t.Errorf("write with asks claiming %s changed its outputs", claim)
		}
		for _, args := range [][]string{{"check"}, {"check", "--exact"}} {
			if status, stderr := runCommand(t, other, args...); status != 1 || !strings.Contains(stderr, fmt.Sprintf("%q", claim)) {
				t.Errorf("%v with asks claiming %s exits %d: %s; want 1, naming the claim", args, claim, status, stderr)
			}
		}
	}
}

func TestNoRuleIsWrittenWithoutAFile(t *testing.T) {
	t.Parallel()
	usecases := dispatchDir + "/usecases"
	base := func(extra map[string]string) map[string]string {
		files := moduleRepo(map[string]*moduleSpec{
			"lib":    {nil, []string{dispatchDir + "/text"}},
			"asks":   {[]string{"dispatch-lib"}, []string{dispatchDir + "/asks"}},
			"issues": {[]string{"dispatch-lib"}, []string{tables.WireRoot + "/issues", tables.WireRoot + "/events/issues.go"}},
			"lone":   {nil, []string{dispatchDir + "/lone"}},
		}, map[string]string{
			dispatchDir + "/asks/asks.go":                         "package asks\n",
			dispatchDir + "/lone/lone_test.go":                    "package lone\n",
			dispatchDir + "/text/text.go":                         "package text\n",
			tables.EnvoyTree + "/internal/weborigin/weborigin.go": "package weborigin\n",
		})
		maps.Copy(files, extra)
		return files
	}
	usecaseNote := moduleNotes(map[string]*moduleSpec{"usecases": {[]string{"dispatch-asks"}, []string{usecases}}})

	t.Run("a module with no package and an absent family", func(t *testing.T) {
		t.Parallel()
		root := writeRepo(t, base(nil))
		rules := mustWrite(t, root)
		if _, ok := rules[orderPrefix+"issues"]; ok {
			t.Errorf("issues, which claims only an absent family and events file, gets %sissues", orderPrefix)
		}
		if family := "**/" + tables.WireRoot + "/issues/**.go"; !slices.Contains(rules[wireRule].Files, family) {
			t.Errorf("%s files = %v, want issues' absent family %s", wireRule, rules[wireRule].Files, family)
		}
		for name, r := range rules {
			if !slices.ContainsFunc(r.Files, func(entry string) bool { return !strings.HasPrefix(entry, "!") }) {
				t.Errorf("%s has no positive files entry: %v", name, r.Files)
			}
		}
	})

	t.Run("a module whose closure holds every other module that holds a package", func(t *testing.T) {
		t.Parallel()
		root := writeRepo(t, moduleRepo(map[string]*moduleSpec{
			"lib":  {nil, []string{dispatchDir + "/text", tables.EnvoyTree + "/cmd/dispatch"}},
			"asks": {[]string{"dispatch-lib"}, []string{dispatchDir + "/asks"}},
		}, map[string]string{
			dispatchDir + "/text/text.go":              "package text\n",
			dispatchDir + "/asks/asks.go":              "package asks\n",
			tables.EnvoyTree + "/cmd/dispatch/main.go": "package main\n",
		}))
		mustWrite(t, root)
		data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(fixtureLint)))
		if err != nil {
			t.Fatal(err)
		}
		read, err := readSections(lintFile, data)
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, r := range read.rules {
			names = append(names, r.Name)
		}
		slices.Sort(names)
		// asks' closure holds lib, the one other module that holds a package, so its order rule would
		// deny nothing; and no package of test support exists to deny.
		if !slices.Contains(names, orderPrefix+"lib") || slices.Contains(names, orderPrefix+"asks") || slices.Contains(names, testSupportRule) {
			t.Errorf("write makes the rules %v; want %slib, and neither %sasks nor %s, which would deny nothing", names, orderPrefix, orderPrefix, testSupportRule)
		}
		fsys := os.DirFS(root)
		set, err := tables.ReadModules(fsys)
		if err != nil {
			t.Fatal(err)
		}
		pol, err := newPolicy(set, fsys, fixtureMod)
		if err != nil {
			t.Fatal(err)
		}
		if got := pol.Rules(); !slices.Equal(got, names) {
			t.Errorf("Rules() = %v, want the rules that write makes, %v", got, names)
		}
		check, exact := checkBoth(t, root)
		requirePasses(t, check)
		requirePasses(t, exact)
	})

	t.Run("a directory of test files alone", func(t *testing.T) {
		t.Parallel()
		root := writeRepo(t, base(nil))
		rules := mustWrite(t, root)
		lone := fixtureMod + "/internal/dispatch/lone$"
		if _, ok := rules[orderPrefix+"lone"]; ok {
			t.Errorf("lone, whose only directory holds test files alone, gets %slone", orderPrefix)
		}
		if got := entriesNaming(rules, lone); len(got) > 0 {
			t.Errorf("%v name %s, a directory of test files alone", got, lone)
		}
		putFiles(t, root, map[string]string{dispatchDir + "/lone/lone.go": "package lone\n"})
		rules = mustWrite(t, root)
		if _, ok := rules[orderPrefix+"lone"]; !ok {
			t.Errorf("lone's first non-test file gives no %slone", orderPrefix)
		}
		if got := entriesNaming(rules, lone); !slices.Equal(got, []string{libEnvoyRule, orderPrefix + "asks", orderPrefix + "lib"}) {
			t.Errorf("after lone's first non-test file, the rules that name %s are %v, want lib's allow list and asks' and lib's deny lists", lone, got)
		}
	})

	t.Run("a new directory of test support", func(t *testing.T) {
		t.Parallel()
		root := writeRepo(t, base(nil))
		mustWrite(t, root)
		before := outputs(t, root)
		putFiles(t, root, map[string]string{dispatchDir + "/asks/newtest/new_test.go": "package newtest\n"})
		mustWrite(t, root)
		if after := outputs(t, root); !maps.Equal(before, after) {
			t.Errorf("a first test file in asks/newtest changed write's outputs")
		}
		putFiles(t, root, map[string]string{dispatchDir + "/asks/newtest/newtest.go": "package newtest\n"})
		rules := mustWrite(t, root)
		if entry := fixtureMod + "/internal/dispatch/asks/newtest$"; !slices.Contains(rules[testSupportRule].Deny, entry) {
			t.Errorf("%s deny = %v, want %s after asks/newtest's first non-test file", testSupportRule, rules[testSupportRule].Deny, entry)
		}
	})

	t.Run("a glob claim of test files beside a shared package", func(t *testing.T) {
		t.Parallel()
		plain := writeRepo(t, base(nil))
		mustWrite(t, plain)
		claimed := base(nil)
		maps.Copy(claimed, moduleNotes(map[string]*moduleSpec{
			"asks": {[]string{"dispatch-lib"}, []string{dispatchDir + "/asks", tables.EnvoyTree + "/internal/weborigin/dispatch_*_test.go"}},
		}))
		root := writeRepo(t, claimed)
		mustWrite(t, root)
		if got, want := outputs(t, root), outputs(t, plain); !maps.Equal(got, want) {
			t.Errorf("a claim internal/weborigin/dispatch_*_test.go changed write's outputs")
		}
		putFiles(t, root, map[string]string{tables.EnvoyTree + "/internal/weborigin/dispatch_first_test.go": "package weborigin\n"})
		mustWrite(t, root)
		if got, want := outputs(t, root), outputs(t, plain); !maps.Equal(got, want) {
			t.Errorf("a first test file that the claim matches changed write's outputs")
		}
	})

	t.Run("use cases", func(t *testing.T) {
		t.Parallel()
		files := base(map[string]string{usecases + "/group/op/op.go": "package op\n"})
		maps.Copy(files, usecaseNote)
		rules := mustWrite(t, writeRepo(t, files))
		if got := ruleNames(rules, usecasePrefix); !slices.Equal(got, []string{usecasePrefix + "group-op"}) {
			t.Errorf("use-case rules = %v, want %sgroup-op", got, usecasePrefix)
		}

		files = base(map[string]string{usecases + "/a-b/ab.go": "package ab\n", usecases + "/a/b/b.go": "package b\n"})
		maps.Copy(files, usecaseNote)
		status, stderr := runCommand(t, writeRepo(t, files), "write")
		if status != 1 || !strings.Contains(stderr, usecases+"/a-b") || !strings.Contains(stderr, usecases+"/a/b") {
			t.Errorf("write with use cases a-b and a/b exits %d: %s; want 1, naming both", status, stderr)
		}
	})

	t.Run("a baseline out of order", func(t *testing.T) {
		t.Parallel()
		lines := []string{
			"internal/dispatch/text internal/dispatch/asks dispatch-module-order-lib INFRA-2",
			"internal/dispatch/asks internal/cipher/oauthwire dispatch-cipher-published-only INFRA-1",
		}
		root := writeRepo(t, base(map[string]string{fixtureBase: lines[0] + "\n" + lines[1] + "\n"}))
		mustWrite(t, root)
		if got, want := outputs(t, root)[fixtureBase], lines[1]+"\n"+lines[0]+"\n"; got != want {
			t.Errorf("the baseline after write is %q, want %q", got, want)
		}
	})

	t.Run("an entry under a fixed prefix", func(t *testing.T) {
		t.Parallel()
		files := base(nil)
		files[tables.EnvoyTree+"/go.mod"] = "module github.com/jackc/pgx/zzfixture\n\ngo 1.26\n"
		status, stderr := runCommand(t, writeRepo(t, files), "write")
		if entry := "github.com/jackc/pgx/zzfixture/internal/dispatch/asks$"; status != 1 || !strings.Contains(stderr, entry) || !strings.Contains(stderr, "prefix entry github.com/jackc/pgx/,") || !strings.Contains(stderr, orderPrefix+"lib") {
			t.Errorf("write over the module github.com/jackc/pgx/zzfixture exits %d: %s; want 1, naming %s, github.com/jackc/pgx/ and %slib", status, stderr, entry, orderPrefix)
		}
	})

	t.Run("the real notes", func(t *testing.T) {
		t.Parallel()
		repo, err := findRepository(realEnvoy)
		if err != nil {
			t.Fatal(err)
		}
		m, err := buildModel(repo)
		if err != nil {
			t.Fatal(err)
		}
		own := repo.modulePath + "/"
		fixed := []string{"github.com/jackc/pgx/", "net/http$", "net/http/"}
		for _, r := range m.Rules {
			if !strings.HasPrefix(r.Name, orderPrefix) && r.Name != libEnvoyRule {
				continue
			}
			if strings.HasPrefix(r.Name, orderPrefix) && len(r.Allow) > 0 {
				t.Errorf("%s has an allow list: %v", r.Name, r.Allow)
			}
			entries := r.Deny
			if r.Name == libEnvoyRule {
				entries = r.Allow
			}
			var others []string
			for _, entry := range entries {
				rel, ok := strings.CutPrefix(entry, own)
				if !ok {
					others = append(others, entry)
					continue
				}
				dir, exact := strings.CutSuffix(rel, "$")
				if !exact || !importable(filepath.Join(repo.envoy, filepath.FromSlash(dir))) {
					t.Errorf("%s holds %s, which is not one exact entry for an importable package", r.Name, entry)
				}
			}
			var want []string
			if r.Name == orderPrefix+"lib" {
				want = fixed
			}
			if !slices.Equal(others, want) {
				t.Errorf("%s holds the entries %v outside %s, want %v", r.Name, others, own, want)
			}
		}
		// The wire rule allows the root kit by a fixed entry, dispatchwire$; every other rule names a
		// package of this Go module only where it is importable.
		for _, absent := range []string{"dispatchwire$", "dispatchwire/blocks$", "dispatchwire/doctree$", "internal/dispatch/cmd/seed-issue-shape$"} {
			for _, r := range m.Rules {
				if r.Name != wireRule && (slices.Contains(r.Deny, own+absent) || slices.Contains(r.Allow, own+absent)) {
					t.Errorf("%s names %s%s, which holds no importable package", r.Name, own, absent)
				}
			}
		}
	})
}

func TestWriteKeepsEveryLineOutsideItsMarkers(t *testing.T) {
	t.Parallel()
	real, err := os.ReadFile(filepath.Join(realEnvoy, lintFile))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, lint string
	}{{"a file written by hand", handLintFile}, {tables.EnvoyTree + "/" + lintFile, string(real)}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := writeRepo(t, moduleRepo(map[string]*moduleSpec{
				"lib":  {nil, []string{dispatchDir + "/text"}},
				"asks": {[]string{"dispatch-lib"}, []string{dispatchDir + "/asks"}},
			}, map[string]string{
				fixtureLint:                   tc.lint,
				fixtureBase:                   "internal/dispatch/text internal/dispatch/asks dispatch-module-order-lib INFRA-1\n",
				dispatchDir + "/asks/asks.go": "package asks\n",
				dispatchDir + "/text/text.go": "package text\n",
			}))
			rules := mustWrite(t, root)
			written := outputs(t, root)[fixtureLint]
			if got, want := outsideMarkers(written), outsideMarkers(tc.lint); got != want {
				t.Errorf("write changed the lint file outside its markers:\n%s\nwant:\n%s", got, want)
			}
			sections, err := readSections(lintFile, []byte(written))
			if err != nil {
				t.Fatal(err)
			}
			if len(sections.rules) == 0 || len(sections.exclusions) == 0 || written == tc.lint {
				t.Errorf("write printed %d rules and %d exclusions between the markers, want both sections filled", len(sections.rules), len(sections.exclusions))
			}
			if _, ok := rules["hand-written-before"]; tc.lint == handLintFile && !ok {
				t.Errorf("the rule written by hand is gone")
			}
			if _, ok := rules["stale-rule-that-write-replaces"]; ok {
				t.Errorf("write kept a rule between its markers")
			}

			before := outputs(t, root)
			if status, stdout, stderr := runCommandOutput(t, root, "write"); status != 0 || stdout != "" {
				t.Errorf("a second write exits %d and says %q, %q; want 0 and nothing written", status, stdout, stderr)
			}
			if after := outputs(t, root); !maps.Equal(before, after) {
				t.Errorf("a second write changed its outputs")
			}
		})
	}

	for _, marker := range []string{rulesSection.begin, rulesSection.end, exclusionsSection.begin, exclusionsSection.end} {
		t.Run("without "+marker, func(t *testing.T) {
			t.Parallel()
			var kept []string
			for line := range strings.Lines(handLintFile) {
				if strings.TrimSpace(line) != marker {
					kept = append(kept, line)
				}
			}
			files := fixture(map[string]string{fixtureLint: strings.Join(kept, "")})
			root := writeRepo(t, files)
			before := outputs(t, root)
			status, stderr := runCommand(t, root, "write")
			if status != 1 || !strings.Contains(stderr, lintFile) || !strings.Contains(stderr, marker) || !strings.Contains(stderr, "absent") {
				t.Errorf("write exits %d: %s; want 1, naming %s and the absent marker %q", status, stderr, lintFile, marker)
			}
			if after := outputs(t, root); !maps.Equal(before, after) {
				t.Errorf("a write that failed changed its outputs")
			}
		})
	}
}

func TestTheCommandsRefuseBadUsageAndARunOutsidePackagesEnvoy(t *testing.T) {
	t.Parallel()
	root := writeRepo(t, fixture(nil))
	for _, tc := range []struct {
		name   string
		remove string
		args   []string
		status int
		want   string
	}{
		{"no go.mod", tables.EnvoyTree + "/go.mod", []string{"write"}, 1, "go.mod is absent"},
		{"no notes", tables.ArchitectureDir, []string{"write"}, 1, "../../.dispatch/architecture is absent"},
		{"no command", "", nil, 2, "no command"},
		{"an unknown command", "", []string{"zzunknown"}, 2, `unknown command "zzunknown"`},
		{"an argument to write", "", []string{"write", "extra"}, 2, "write takes no argument"},
		{"an argument to check but --exact", "", []string{"check", "--fast"}, 2, "check takes no argument but --exact"},
		{"an argument to patterns", "", []string{"patterns", "extra"}, 2, "patterns takes no argument"},
		{"check without go.mod", tables.EnvoyTree + "/go.mod", []string{"check"}, 1, "go.mod is absent"},
		{"patterns without notes", tables.ArchitectureDir, []string{"patterns"}, 1, "../../.dispatch/architecture is absent"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := root
			if tc.remove != "" {
				dir = writeRepo(t, fixture(nil))
				if err := os.RemoveAll(filepath.Join(dir, filepath.FromSlash(tc.remove))); err != nil {
					t.Fatal(err)
				}
			}
			if status, stderr := runCommand(t, dir, tc.args...); status != tc.status || !strings.Contains(stderr, tc.want) {
				t.Errorf("dispatch-modules %v exits %d: %s; want %d, saying %s", tc.args, status, stderr, tc.status, tc.want)
			}
		})
	}
}

// outsideMarkers gives a lint file with the lines between each pair of markers left out.
func outsideMarkers(text string) string {
	var b strings.Builder
	inside := false
	for line := range strings.Lines(text) {
		switch strings.TrimSpace(line) {
		case rulesSection.begin, exclusionsSection.begin:
			inside = true
			b.WriteString(line)
			continue
		case rulesSection.end, exclusionsSection.end:
			inside = false
		}
		if !inside {
			b.WriteString(line)
		}
	}
	return b.String()
}

// importable says whether dir holds a non-test .go file, so that Go can import it.
func importable(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	return slices.ContainsFunc(entries, func(entry os.DirEntry) bool { return !entry.IsDir() && tables.IsNonTestGo(entry.Name()) })
}

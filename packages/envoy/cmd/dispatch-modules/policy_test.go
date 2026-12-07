package main

//ci:reads .dispatch/architecture/** TestTheBaselineHoldsEachRefusedPairAtTheHead reads the real module notes, whose closures Refusals reads.
//ci:reads packages/envoy/** TestTheBaselineHoldsEachRefusedPairAtTheHead reads cmd/dispatch-modules/baseline.txt and packages/envoy/go.mod, walks packages/envoy through tables.Set.Packages and tables.TreePackages, and reads each non-test Go file's imports.

import (
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/tables"
)

// pairGaps is what the refused pairs of a tree, by Refusals, and its baseline say of each other.
type pairGaps struct {
	// missing names each refused pair that no line holds, with its files.
	missing []string
	// kinds counts the missing pairs by their rule's kind.
	kinds map[string]int
	// unused are the lines that no refused pair needs.
	unused []string
}

// baselineGaps reads the repository whose packages/envoy is envoy: for each non-test Go file of
// tables.Set.Packages' walk and each claimed file, and each of its imports, every rule that
// Refusals gives makes a refused pair, which a line of baseline.txt with that rule must hold.
func baselineGaps(t *testing.T, envoy string) pairGaps {
	t.Helper()
	repo, err := findRepository(envoy)
	if err != nil {
		t.Fatal(err)
	}
	fsys := os.DirFS(repo.root)
	set, err := tables.ReadModules(fsys)
	if err != nil {
		t.Fatal(err)
	}
	pol, err := newPolicy(set, fsys, repo.modulePath)
	if err != nil {
		t.Fatal(err)
	}
	files, err := sourceFiles(set, fsys, nil)
	if err != nil {
		t.Fatal(err)
	}
	refused := map[refusedPair][]string{}
	for _, file := range files {
		imports, err := fileImports(fsys, file)
		if err != nil {
			t.Errorf("%s: %v", file, err)
			continue
		}
		importer, _ := tables.EnvoyRel(path.Dir(file))
		for _, imp := range imports {
			rules, err := pol.Refusals(file, imp)
			if err != nil {
				t.Errorf("%s: %v", file, err)
			}
			for _, rule := range rules {
				key := refusedPair{importer, baselineName(repo.modulePath, imp), rule}
				refused[key] = append(refused[key], file)
			}
		}
	}

	lines, err := readBaseline(repo.envoy, set)
	if err != nil {
		t.Fatal(err)
	}
	held := map[refusedPair]bool{}
	gaps := pairGaps{kinds: map[string]int{}}
	for _, line := range lines {
		key := refusedPair{line.Importer, baselineName(repo.modulePath, line.Imported), line.Rule}
		held[key] = true
		if _, ok := refused[key]; !ok {
			gaps.unused = append(gaps.unused, line.String())
		}
	}
	for key, files := range refused {
		if held[key] {
			continue
		}
		gaps.missing = append(gaps.missing, fmt.Sprintf("%s %s %s: no line of %s holds the pair, which the rule refuses in %s",
			key.importer, key.imported, key.rule, baselineFile, strings.Join(files, ", ")))
		switch {
		case strings.HasPrefix(key.rule, orderPrefix):
			gaps.kinds["the module order"]++
		default:
			gaps.kinds[key.rule]++
		}
	}
	slices.Sort(gaps.missing)
	return gaps
}

func TestTheBaselineHoldsEachRefusedPairAtTheHead(t *testing.T) {
	t.Parallel()

	t.Run("the real checkout", func(t *testing.T) {
		t.Parallel()
		gaps := baselineGaps(t, realEnvoy)
		for _, line := range gaps.unused {
			t.Logf("%s: no refused pair needs the line %s", baselineFile, line)
		}
		for _, missing := range gaps.missing {
			t.Error(missing)
		}
		if len(gaps.missing) > 0 {
			var kinds []string
			for kind, count := range gaps.kinds {
				kinds = append(kinds, fmt.Sprintf("%d of %s", count, kind))
			}
			slices.Sort(kinds)
			t.Errorf("%d refused pairs have no line of %s: %s", len(gaps.missing), baselineFile, strings.Join(kinds, ", "))
		}
	})

	files := func(baseline string) map[string]string {
		return moduleRepo(map[string]*moduleSpec{
			"lib":  {nil, []string{dispatchDir + "/text"}},
			"asks": {[]string{"dispatch-lib"}, []string{dispatchDir + "/asks"}},
		}, map[string]string{
			dispatchDir + "/text/text.go": "package text\n\nimport _ \"" + fixtureMod + "/internal/dispatch/asks\"\n",
			dispatchDir + "/asks/asks.go": "package asks\n\nimport _ \"" + fixtureMod + "/internal/dispatch/text\"\n",
			fixtureBase:                   baseline,
		})
	}

	t.Run("a fixture tree with no line for its refused import", func(t *testing.T) {
		t.Parallel()
		root := writeRepo(t, files(""))
		gaps := baselineGaps(t, filepath.Join(root, tables.EnvoyTree))
		want := []string{"internal/dispatch/text internal/dispatch/asks dispatch-module-order-lib: no line of " + baselineFile +
			" holds the pair, which the rule refuses in " + dispatchDir + "/text/text.go"}
		if !slices.Equal(gaps.missing, want) || len(gaps.unused) > 0 {
			t.Errorf("the gaps are %v, with the unused lines %v; want only %v: asks' import of text, which the policy allows, needs no line", gaps.missing, gaps.unused, want)
		}
	})

	t.Run("the same tree with the line", func(t *testing.T) {
		t.Parallel()
		root := writeRepo(t, files("internal/dispatch/text internal/dispatch/asks dispatch-module-order-lib INFRA-1\n"))
		if gaps := baselineGaps(t, filepath.Join(root, tables.EnvoyTree)); len(gaps.missing) > 0 || len(gaps.unused) > 0 {
			t.Errorf("the gaps are %v, with the unused lines %v; want none", gaps.missing, gaps.unused)
		}
	})
}

func TestRefusalsAgreeWithTheRulesWriteMakes(t *testing.T) {
	t.Parallel()
	imports := func(paths ...string) string {
		text := ""
		for _, p := range paths {
			text += "import _ \"" + p + "\"\n"
		}
		return text
	}
	own := func(rel string) string { return fixtureMod + "/" + rel }
	d := func(rel string) string { return own("internal/dispatch/" + rel) }
	root := writeRepo(t, moduleRepo(map[string]*moduleSpec{
		"lib":      {[]string{"clock"}, []string{dispatchDir + "/text", tables.WireRoot, tables.WireRoot + "/events"}},
		"platform": {[]string{"dispatch-lib"}, []string{dispatchDir + "/outbox"}},
		"asks":     {[]string{"dispatch-lib", "dispatch-platform"}, []string{dispatchDir + "/asks", tables.WireRoot + "/asks", tables.WireRoot + "/events/asks.go"}},
		"usecases": {[]string{"dispatch-asks", "dispatch-lib", "dispatch-platform"}, []string{dispatchDir + "/usecases"}},
		"model":    {[]string{"dispatch-lib"}, []string{dispatchDir + "/model"}},
	}, map[string]string{
		tables.ArchitectureDir + "/clock.md":                 "---\ntitle: Clock\npaths:\n  - '" + tables.EnvoyTree + "/internal/clock'\n---\nA note.\n",
		tables.EnvoyTree + "/internal/clock/clock.go":        "package clock\n",
		tables.EnvoyTree + "/internal/pglisten/pglisten.go":  "package pglisten\n",
		tables.EnvoyTree + "/internal/contracts/c.go":        "package contracts\n",
		tables.EnvoyTree + "/internal/cipher/oauthwire/o.go": "package oauthwire\n",
		dispatchDir + "/text/text.go": "package text\n\n" + imports(d("asks"), "github.com/jackc/pgx/v5", "net/http", "net/http/httptest", "fmt",
			own("internal/pglisten"), own("internal/clock"), own("internal/contracts"), own("internal/cipher/oauthwire"),
			d("outbox/outboxtest"), own("dispatchwire"), own("dispatchwire/asks")),
		dispatchDir + "/model/model.go":                  "package model\n",
		dispatchDir + "/outbox/outbox.go":                "package outbox\n\n" + imports(d("text"), d("asks"), "github.com/jackc/pgx/v5"),
		dispatchDir + "/outbox/outboxtest/outboxtest.go": "package outboxtest\n\n" + imports(d("model"), d("outbox")),
		dispatchDir + "/asks/asks.go":                    "package asks\n\n" + imports(d("model"), d("outbox"), d("outbox/outboxtest"), own("internal/cipher/oauthwire")),
		dispatchDir + "/asks/contract/contract.go": "package contract\n\n" + imports("net/http", "fmt", "github.com/jackc/pgx/v5", d("model"), d("text"),
			d("outbox"), d("asks"), own("dispatchwire/asks"), own("dispatchwire")),
		tables.WireRoot + "/root.go":             "package dispatchwire\n",
		tables.WireRoot + "/asks/asks.go":        "package asks\n\n" + imports("net/http", "fmt", own("dispatchwire"), d("model"), "github.com/nats-io/nats.go"),
		tables.WireRoot + "/events/events.go":    "package events\n\n" + imports(d("asks"), own("dispatchwire/asks")),
		tables.WireRoot + "/events/asks.go":      "package events\n\n" + imports("github.com/jackc/pgx/v5", d("model"), own("dispatchwire/asks"), d("text")),
		dispatchDir + "/usecases/group/op/op.go": "package op\n\n" + imports("github.com/jackc/pgx/v5", d("usecases/other"), d("asks"), d("model")),
		dispatchDir + "/usecases/other/other.go": "package other\n\n" + imports(d("usecases/group/op"), d("text")),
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
	var rules []compiledRule
	for _, r := range read.rules {
		names = append(names, r.Name)
		rules = append(rules, compiled(t, r))
	}
	slices.Sort(names)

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
	kinds := []string{orderPrefix + "lib", libEnvoyRule, contractPrefix + "asks", usecasePrefix + "group-op", usecasePrefix + "other", wireRule, cipherRule, testSupportRule}
	for _, kind := range kinds {
		if !slices.Contains(names, kind) {
			t.Errorf("write makes no rule %s over the fixture, whose every kind of rule this test compares", kind)
		}
	}
	sources, err := sourceFiles(set, fsys, nil)
	if err != nil {
		t.Fatal(err)
	}
	refusing := map[string]bool{}
	for _, file := range sources {
		found, err := fileImports(fsys, file)
		if err != nil {
			t.Fatal(err)
		}
		for _, imp := range found {
			var want []string
			for _, r := range rules {
				if r.refuses(file, imp) {
					want = append(want, r.name)
				}
			}
			slices.Sort(want)
			got, err := pol.Refusals(file, imp)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, want) {
				t.Errorf("Refusals(%s, %s) = %v, and write's rules refuse it by %v", file, imp, got, want)
			}
			for _, rule := range want {
				refusing[rule] = true
			}
		}
	}
	for _, kind := range kinds {
		if !refusing[kind] {
			t.Errorf("write's rules refuse no import over the fixture by %s; want a fixture that refuses by each kind of rule", kind)
		}
	}
}

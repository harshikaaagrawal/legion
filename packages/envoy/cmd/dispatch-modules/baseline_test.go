package main

//ci:reads .dispatch/architecture/** TestABaselineLineMatchesOnlyItsImport builds write's model, and with it the baseline's exclusions, from the real module notes.
//ci:reads packages/envoy/** TestABaselineLineMatchesOnlyItsImport reads cmd/dispatch-modules/baseline.txt and packages/envoy/go.mod, and walks packages/envoy through tables.TreePackages and tables.LintPackages.

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/tables"
)

func TestTheBaselineParserRefusesEachMalformedLine(t *testing.T) {
	t.Parallel()
	modules := map[string]bool{"lib": true, "asks": true}
	for _, tc := range []struct {
		name, text, want string
	}{
		{"three fields", "internal/dispatch/asks internal/dispatch/api INFRA-1\n", "has 3"},
		{"five fields", "internal/dispatch/asks internal/dispatch/api dispatch-module-order-asks INFRA-1 extra\n", "has 5"},
		{"a blank line", "\n", "has 0"},
		{"a rule of no form write makes", "internal/dispatch/asks internal/dispatch/api dispatch-nothing INFRA-1\n", "the rule dispatch-nothing is of no form that write makes"},
		{"a use case with no name", "internal/dispatch/asks internal/dispatch/api dispatch-usecase- INFRA-1\n", "the rule dispatch-usecase- is of no form"},
		{"an order rule of no module note", "internal/dispatch/asks internal/dispatch/api dispatch-module-order-zz INFRA-1\n", "no module note dispatch-zz.md"},
		{"a contract rule of no module note", "internal/dispatch/asks internal/dispatch/api dispatch-contract-zz INFRA-1\n", "no module note dispatch-zz.md"},
		{"a key in lower case", "internal/dispatch/asks internal/dispatch/api dispatch-module-order-asks infra-1\n", `the issue key "infra-1" is not <PROJECT>-<number>`},
		{"a key with no number", "internal/dispatch/asks internal/dispatch/api dispatch-module-order-asks INFRA\n", `the issue key "INFRA" is not`},
		{"a key with a leading zero", "internal/dispatch/asks internal/dispatch/api dispatch-module-order-asks INFRA-01\n", `the issue key "INFRA-01" is not`},
		{"a link for a key", "internal/dispatch/asks internal/dispatch/api dispatch-module-order-asks dispatch://INFRA-1\n", "is not <PROJECT>-<number>"},
		{"two lines for one pair and rule", "internal/dispatch/asks internal/dispatch/api dispatch-module-order-asks INFRA-1\ninternal/dispatch/asks internal/dispatch/api dispatch-module-order-asks INFRA-2\n", "baseline.txt:2: line 1 names the same import"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if lines, err := parseBaseline("baseline.txt", []byte(tc.text), modules); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("parseBaseline(%q) = %v, %v; want an error with %q", tc.text, lines, err, tc.want)
			}
		})
	}

	t.Run("every form write makes", func(t *testing.T) {
		t.Parallel()
		text := strings.Join([]string{
			"internal/dispatch/text internal/dispatch/asks dispatch-module-order-lib INFRA-7487",
			"internal/dispatch/asks internal/dispatch/api dispatch-module-order-asks INFRA-7501",
			"internal/dispatch/asks internal/dispatch/api dispatch-contract-asks INFRA-7501",
			"internal/dispatch/usecases/group/op github.com/jackc/pgx/v5 dispatch-usecase-group-op INFRA-7500",
			"internal/dispatch/text internal/clock/clocktest dispatch-test-support-from-tests-only INFRA-7487",
			"internal/dispatch/text internal/pglisten dispatch-lib-envoy-packages INFRA-7488",
			"dispatchwire/asks net/http dispatch-wire-families INFRA-7104",
			"loadtest internal/cipher/oauthwire dispatch-cipher-published-only INFRA-6724",
		}, "\n") + "\n"
		lines, err := parseBaseline("baseline.txt", []byte(text), modules)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, line := range lines {
			got = append(got, line.String())
		}
		want := strings.Split(strings.TrimSuffix(text, "\n"), "\n")
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("parseBaseline gives %v, want the same lines sorted: %v", got, want)
		}
		if formatted := string(formatBaseline(lines)); formatted != strings.Join(want, "\n")+"\n" {
			t.Errorf("formatBaseline gives %q", formatted)
		}
	})

	t.Run("a malformed baseline fails write", func(t *testing.T) {
		t.Parallel()
		files := fixture(map[string]string{fixtureBase: "internal/dispatch/asks internal/dispatch/api INFRA-1\n"})
		root := writeRepo(t, files)
		if status, stderr := runCommand(t, root, "write"); status != 1 || !strings.Contains(stderr, baselineFile+":1:") {
			t.Errorf("write over a baseline line of three fields exits %d: %s; want 1, naming %s:1", status, stderr, baselineFile)
		}
	})
}

func TestABaselineLineMatchesOnlyItsImport(t *testing.T) {
	t.Parallel()
	type checked struct {
		line      baselineLine
		exclusion exclusion
		// importPath is the imported package's import path.
		importPath string
	}
	var rows []checked

	repo, err := findRepository(realEnvoy)
	if err != nil {
		t.Fatal(err)
	}
	real, err := buildModel(repo)
	if err != nil {
		t.Fatal(err)
	}
	if len(real.Exclusions) != len(real.Baseline) {
		t.Fatalf("the real baseline has %d lines and write makes %d exclusions", len(real.Baseline), len(real.Exclusions))
	}
	for i, line := range real.Baseline {
		rows = append(rows, checked{line, real.Exclusions[i], importPathOf(repo, line.Imported)})
	}

	root := writeRepo(t, moduleRepo(map[string]*moduleSpec{
		"lib":    {nil, []string{dispatchDir + "/text"}},
		"github": {[]string{"dispatch-lib"}, []string{dispatchDir + "/githubapi"}},
		"api":    {[]string{"dispatch-lib", "dispatch-github"}, []string{dispatchDir + "/api"}},
	}, map[string]string{
		fixtureBase: strings.Join([]string{
			"internal/dispatch/githubapi internal/dispatch/api dispatch-module-order-github INFRA-7487",
			"internal/dispatch/githubapi internal/cipher/oauthwire dispatch-cipher-published-only INFRA-6724",
			"internal/dispatch/text github.com/jackc/pgx/v5 dispatch-module-order-lib INFRA-7488",
		}, "\n") + "\n",
		dispatchDir + "/api/api.go":                          "package api\n",
		dispatchDir + "/githubapi/githubapi.go":              "package githubapi\n",
		dispatchDir + "/text/text.go":                        "package text\n",
		tables.EnvoyTree + "/internal/cipher/oauthwire/o.go": "package oauthwire\n",
	}))
	mustWrite(t, root)
	_, exclusions := readFixtureLint(t, root)
	fixtureRepo, err := findRepository(root + "/" + tables.EnvoyTree)
	if err != nil {
		t.Fatal(err)
	}
	fixtureModel, err := buildModel(fixtureRepo)
	if err != nil {
		t.Fatal(err)
	}
	if len(exclusions) != 4 || !slices.Equal(exclusions[1:], fixtureModel.Exclusions) {
		t.Fatalf("the fixture's lint file holds the depguard exclusions %v, want the hand-written one and then %v", exclusions, fixtureModel.Exclusions)
	}
	for i, line := range fixtureModel.Baseline {
		rows = append(rows, checked{line, fixtureModel.Exclusions[i], importPathOf(fixtureRepo, line.Imported)})
	}
	if got := rows[len(rows)-1].exclusion.Text; got != `^import 'github\.com/jackc/pgx/v5' is not allowed from list 'dispatch-module-order-lib'` {
		t.Errorf("the exclusion text of an import outside this Go module is %s", got)
	}

	for _, row := range rows {
		path, text := regexp.MustCompile(row.exclusion.Path), regexp.MustCompile(row.exclusion.Text)
		for file, want := range map[string]bool{
			row.line.Importer + "/x.go":            true,
			row.line.Importer + "/below/x.go":      false,
			row.line.Importer + "zz/x.go":          false,
			"other/" + row.line.Importer + "/x.go": false,
			row.line.Importer + "/x.go.orig":       false,
		} {
			if got := path.MatchString(file); got != want {
				t.Errorf("%s: path %s matches %s: %v, want %v", row.line, row.exclusion.Path, file, got, want)
			}
		}
		otherRule := cipherRule
		if row.line.Rule == cipherRule {
			otherRule = testSupportRule
		}
		for message, want := range map[string]bool{
			depguardMessage(row.importPath, row.line.Rule):              true,
			depguardMessage(row.importPath, row.line.Rule) + ": a desc": true,
			// A path no package holds, so no line of the real baseline names it.
			depguardMessage("github.com/sjawhar/envoy/internal/dispatch/nolinenamesthis", row.line.Rule): false,
			depguardMessage(row.importPath, otherRule):                                                   false,
			depguardMessage(row.importPath+"code", row.line.Rule):                                        false,
			depguardMessage(row.importPath+"/below", row.line.Rule):                                      false,
		} {
			if got := text.MatchString(message); got != want {
				t.Errorf("%s: text %s matches %q: %v, want %v", row.line, row.exclusion.Text, message, got, want)
			}
		}
	}
}

// importPathOf gives the import path of a baseline line's imported package: a directory of
// packages/envoy is a package of its Go module, and any other path is an import path as written.
func importPathOf(repo repository, imported string) string {
	if info, err := os.Stat(filepath.Join(repo.envoy, filepath.FromSlash(imported))); err == nil && info.IsDir() {
		return repo.modulePath + "/" + imported
	}
	return imported
}

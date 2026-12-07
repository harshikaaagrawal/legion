package main

//ci:reads .dispatch/architecture/** TestPatternsPrintsTheCoveringPatterns runs patterns over the real checkout, which reads the module notes through tables.CoverageOf and tables.SameCoverage.
//ci:reads packages/envoy/** TestPatternsPrintsTheCoveringPatterns reads internal/dispatch/tables/lint-packages.txt and packages/envoy/go.mod, and walks packages/envoy through tables.CoverageOf and tables.SameCoverage.

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/tables"
)

func TestPatternsPrintsTheCoveringPatterns(t *testing.T) {
	t.Parallel()
	// printed runs patterns from envoy and returns the lines it prints.
	printed := func(t *testing.T, envoy string) []string {
		t.Helper()
		var stdout, stderr strings.Builder
		if status := run(envoy, []string{"patterns"}, &stdout, &stderr); status != 0 {
			t.Fatalf("patterns exits %d: %s", status, stderr.String())
		}
		return listPatterns([]byte(stdout.String()))
	}
	// sameCoverageInOrder holds that the printed patterns are the list's in its order, and cover
	// the packages that the whole list covers.
	sameCoverageInOrder := func(t *testing.T, envoy string, got []string) {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(envoy, filepath.FromSlash(lintPackagesFile)))
		if err != nil {
			t.Fatal(err)
		}
		list := listPatterns(data)
		at := 0
		for _, pattern := range got {
			i := slices.Index(list[at:], pattern)
			if i < 0 {
				t.Errorf("patterns printed %s out of the list's order, or not in the list %v", pattern, list)
				continue
			}
			at += i + 1
		}
		differences, err := tables.SameCoverage(filepath.Join(envoy, "..", ".."), got, list)
		if err != nil {
			t.Fatal(err)
		}
		for _, difference := range differences {
			t.Errorf("the printed patterns and the whole list differ: %s, the first list being the printed one", difference)
		}
	}
	modules := map[string]*moduleSpec{
		"lib":  {nil, []string{dispatchDir + "/text", tables.EnvoyTree + "/cmd/dispatch"}},
		"asks": {[]string{"dispatch-lib"}, []string{dispatchDir + "/asks"}},
	}
	files := map[string]string{
		dispatchDir + "/text/text.go":                         "package text\n",
		dispatchDir + "/asks/asks.go":                         "package asks\n",
		tables.EnvoyTree + "/cmd/dispatch/main.go":            "package main\n",
		dispatchDir + "/empty/only_test.go":                   "package empty\n",
		tables.EnvoyTree + "/internal/sharedpiece/shared.go":  "package sharedpiece\n",
		tables.EnvoyTree + "/internal/sharedpiece/README.txt": "a shared directory that no module claims\n",
	}

	t.Run("a list with patterns that cover no package", func(t *testing.T) {
		t.Parallel()
		repo := moduleRepo(modules, files)
		repo[fixtureList] = strings.Join([]string{
			"./internal/dispatch/...",
			"./internal/dispatch/text/...",
			"./internal/dispatch/gone/...",
			"./internal/dispatch/empty/...",
			"./internal/sharedpiece/...",
			"./internal/dispatch/asks/...",
		}, "\n") + "\n"
		root := writeRepo(t, repo)
		envoy := filepath.Join(root, tables.EnvoyTree)
		got := printed(t, envoy)
		// ./internal/sharedpiece/... loads the package of shared.go, which holds no claimed file.
		want := []string{"./internal/dispatch/...", "./internal/dispatch/text/...", "./internal/sharedpiece/...", "./internal/dispatch/asks/..."}
		if !slices.Equal(got, want) {
			t.Errorf("patterns prints %v, want %v: the list's patterns but the one whose root is absent and the one whose root holds no package", got, want)
		}
		sameCoverageInOrder(t, envoy, got)
	})

	t.Run("a list whose every pattern covers a package", func(t *testing.T) {
		t.Parallel()
		root := writeRepo(t, moduleRepo(modules, files))
		mustWrite(t, root)
		envoy := filepath.Join(root, tables.EnvoyTree)
		got := printed(t, envoy)
		if want := listPatterns([]byte(outputs(t, root)[fixtureList])); len(want) < 4 || !slices.Equal(got, want) {
			t.Errorf("patterns prints %v, want every line of the list write wrote, %v", got, want)
		}
	})

	t.Run("the two-file fixture of TestAPreparedCarryPassesCheck at its carry's head", func(t *testing.T) {
		t.Parallel()
		root := sharedPieceCarryHead(t)
		envoy := filepath.Join(root, tables.EnvoyTree)
		got := printed(t, envoy)
		// The carry emptied internal/sharedpiece/part.go, its one claimed file, and deleted it.
		if !slices.Contains(got, "./internal/sharedpiece/...") {
			t.Errorf("patterns prints %v, want ./internal/sharedpiece/...: shared.go's package holds no claimed file and still loads", got)
		}
		sameCoverageInOrder(t, envoy, got)
	})

	t.Run("the real checkout", func(t *testing.T) {
		t.Parallel()
		got := printed(t, realEnvoy)
		if len(got) == 0 {
			t.Fatal("patterns prints no pattern over the real checkout")
		}
		sameCoverageInOrder(t, realEnvoy, got)
	})
}

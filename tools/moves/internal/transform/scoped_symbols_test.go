package transform_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/sjawhar/legion/tools/moves/internal/manifest"
	"github.com/sjawhar/legion/tools/moves/internal/refuse"
	"github.com/sjawhar/legion/tools/moves/internal/testrepo"
	"github.com/sjawhar/legion/tools/moves/internal/transform"
)

// twoModuleLegs is a legs file shaped like .github/go-legs.yaml: a header comment, then one
// section per module, each listing its packages by module-relative path.
const twoModuleLegs = `# The packages each leg of a Go job runs, by module. Each module lists internal/redact
# in exactly one leg.
packages/daemon:
  daemon-go:
    1:
      - internal/redact
      - internal/clock
      - internal/clock/clocktest
    2:
      - internal/store
packages/envoy:
  envoy-go:
    1:
      - internal/redact
      - internal/clock
      - internal/clock/clocktest
    2:
      - internal/dispatch
`

const twoModuleDocsPages = `name: docs-pages
on:
  pull_request:
    paths:
      - 'packages/daemon/internal/redact/**'
      - 'packages/envoy/internal/redact/**'
jobs:
  build:
    runs-on: ubuntu-latest
`

const twoModuleLegsScript = `def legs(packages):
    packages.remove("internal/clock")
    return packages + ["packages/daemon/internal/clock"]
`

// twoModulePaths names the daemon's internal/redact through the daemon's directory with one more
// segment between it and the key, and through the daemon's module path.
const twoModulePaths = `packages/daemon/cmd/internal/redact
github.com/sjawhar/legion/daemon/internal/redact
`

// twoModuleOtherLegs is a legs file keyed by module directory that also has a top-level key
// naming no module, with a comment above its first key and a comment line at column 0 inside
// the envoy section.
const twoModuleOtherLegs = `# Each section lists internal/redact once.
packages/daemon:
  daemon-go:
    1:
      - internal/redact
packages/envoy:
  envoy-go:
# The envoy module runs internal/redact in leg 1.
    1:
      - internal/redact
other:
  other-go:
    1:
      - internal/redact
`

// twoModuleFiles is a tree of two modules, packages/daemon (module
// github.com/sjawhar/legion/daemon) and packages/envoy (module github.com/sjawhar/envoy), each
// holding internal/redact, internal/clock and internal/clock/clocktest, with five non-Go files
// that name those packages.
func twoModuleFiles() map[string]string {
	files := map[string]string{
		".github/go-legs.yaml":              twoModuleLegs,
		".github/other-legs.yaml":           twoModuleOtherLegs,
		".github/workflows/docs-pages.yaml": twoModuleDocsPages,
		".github/scripts/legs.py":           twoModuleLegsScript,
		".github/scripts/paths.txt":         twoModulePaths,
	}
	for module, modulePath := range map[string]string{"daemon": "github.com/sjawhar/legion/daemon", "envoy": "github.com/sjawhar/envoy"} {
		root := "packages/" + module
		files[root+"/go.mod"] = "module " + modulePath + "\n\ngo 1.27\n"
		files[root+"/internal/redact/redact.go"] = "package redact\n"
		files[root+"/internal/clock/clock.go"] = "package clock\n"
		files[root+"/internal/clock/clocktest/clocktest.go"] = "package clocktest\n"
	}
	return files
}

// envoyScopedMap moves envoy's internal/redact and internal/clock up a level, with its symbols
// written relative to the envoy module and scoped to it.
func envoyScopedMap() manifest.Manifest {
	targets := []string{".github/go-legs.yaml", ".github/other-legs.yaml", ".github/workflows/docs-pages.yaml", ".github/scripts/legs.py", ".github/scripts/paths.txt"}
	return manifest.Manifest{
		ID: "20261207120000-envoy-redact", Kind: manifest.FileRename,
		Sources:      []string{"packages/envoy/internal/redact", "packages/envoy/internal/clock"},
		Destinations: []string{"packages/envoy/redact", "packages/envoy/clock"},
		NonGoTargets: targets,
		Symbols:      map[string]string{"internal/redact": "redact", "internal/clock": "clock"},
		SymbolsScope: manifest.ScopeModule,
		Writes:       append([]string{"packages/envoy"}, targets...),
	}
}

// A map whose symbols are scoped to its module rewrites a symbols key only in that module's text:
// in the legs file's envoy section and nowhere in its daemon section or header, under
// packages/envoy and not under packages/daemon in a workflow's paths, and in a script where no
// module's directory or module path comes before it. In this two-module tree, a key whose path
// passes through the daemon's directory or its module path as whole segments, and through no
// directory or module path of envoy's, is the daemon's, wherever in the path they stand. In a file
// keyed by module directory, only the envoy section is rewritten, its column-0 comment included,
// and neither a section whose key names no module nor the lines above the first key. Its second
// application changes nothing. A TypeScript file that the specifier pass reads is scoped the same
// way.
func TestRenameScopesSymbolsToTheMovesModule(t *testing.T) {
	testrepo.Isolate(t)
	ctx := context.Background()
	r, dir, tree := repo(t, twoModuleFiles())
	m := envoyScopedMap()
	got, err := transform.Apply(ctx, r, tree, m)
	if err != nil {
		t.Fatalf("Apply = %v, want the moved tree", err)
	}

	rows := []struct {
		name  string
		check func(t *testing.T)
	}{
		{"go-legs: the envoy section is rewritten and the daemon section and the header are not", func(t *testing.T) {
			want := strings.Replace(twoModuleLegs, `  envoy-go:
    1:
      - internal/redact
      - internal/clock
      - internal/clock/clocktest
`, `  envoy-go:
    1:
      - redact
      - clock
      - clock/clocktest
`, 1)
			testrepo.SameLines(t, ".github/go-legs.yaml", testrepo.Show(t, dir, got, ".github/go-legs.yaml"), strings.TrimSuffix(want, "\n"))
		}},
		{"docs-pages: the envoy path is rewritten and the daemon path is not", func(t *testing.T) {
			want := strings.Replace(twoModuleDocsPages, "'packages/envoy/internal/redact/**'", "'packages/envoy/redact/**'", 1)
			testrepo.SameLines(t, ".github/workflows/docs-pages.yaml", testrepo.Show(t, dir, got, ".github/workflows/docs-pages.yaml"), strings.TrimSuffix(want, "\n"))
		}},
		{"other text: a module-relative name is rewritten and the daemon's path is not", func(t *testing.T) {
			want := strings.Replace(twoModuleLegsScript, `remove("internal/clock")`, `remove("clock")`, 1)
			testrepo.SameLines(t, ".github/scripts/legs.py", testrepo.Show(t, dir, got, ".github/scripts/legs.py"), strings.TrimSuffix(want, "\n"))
		}},
		{"another module's path: a key under the daemon's directory and one more segment, or under its module path, is not rewritten", func(t *testing.T) {
			testrepo.SameLines(t, ".github/scripts/paths.txt", testrepo.Show(t, dir, got, ".github/scripts/paths.txt"), strings.TrimSuffix(twoModulePaths, "\n"))
		}},
		{"other-legs: the envoy section and its comment are rewritten, and the daemon and other sections and the header are not", func(t *testing.T) {
			const want = `# Each section lists internal/redact once.
packages/daemon:
  daemon-go:
    1:
      - internal/redact
packages/envoy:
  envoy-go:
# The envoy module runs redact in leg 1.
    1:
      - redact
other:
  other-go:
    1:
      - internal/redact`
			testrepo.SameLines(t, ".github/other-legs.yaml", testrepo.Show(t, dir, got, ".github/other-legs.yaml"), want)
		}},
		{"second application: the map applied to its own result gives the same tree", func(t *testing.T) {
			again, err := transform.Apply(ctx, r, got, m)
			if err != nil || again != got {
				t.Fatalf("the map applied to its own result gave %s, %v; want the same tree %s", again, err, got)
			}
		}},
		{"specifier pass: in a TypeScript file the pass reads, the own key and the source path are rewritten, and the daemon's path, its cmd path and its import path are not", func(t *testing.T) {
			ctx := testrepo.Bridge(t)
			const paths = `import { other } from "./other";
export const own = "internal/redact";
export const source = "packages/envoy/internal/redact";
export const daemon = "packages/daemon/internal/redact";
export const daemonCmd = "packages/daemon/cmd/internal/redact";
export const daemonImport = "github.com/sjawhar/legion/daemon/internal/redact";
export { other };
`
			const want = `import { other } from "./other";
export const own = "redact";
export const source = "packages/envoy/redact";
export const daemon = "packages/daemon/internal/redact";
export const daemonCmd = "packages/daemon/cmd/internal/redact";
export const daemonImport = "github.com/sjawhar/legion/daemon/internal/redact";
export { other };`
			r, dir, tree := repo(t, map[string]string{
				"packages/envoy/go.mod":                     "module github.com/sjawhar/envoy\n\ngo 1.27\n",
				"packages/envoy/internal/redact/redact.go":  "package redact\n",
				"packages/daemon/go.mod":                    "module github.com/sjawhar/legion/daemon\n\ngo 1.27\n",
				"packages/daemon/internal/redact/redact.go": "package redact\n",
				"web/src/other.ts":                          "export const other = 1;\n",
				"web/src/paths.ts":                          paths,
			})
			m := manifest.Manifest{
				ID:           "20261207120000-envoy-redact-web",
				Kind:         manifest.FileRename,
				Sources:      []string{"packages/envoy/internal/redact"},
				Destinations: []string{"packages/envoy/redact"},
				NonGoTargets: []string{"web/src/paths.ts"},
				Symbols:      map[string]string{"internal/redact": "redact"},
				SymbolsScope: manifest.ScopeModule,
				Reads:        []string{"web/**"},
				Writes:       []string{"packages/envoy", "web"},
			}
			got, err := transform.Apply(ctx, r, tree, m)
			if err != nil {
				t.Fatalf("Apply = %v, want the moved tree", err)
			}
			testrepo.SameLines(t, "web/src/paths.ts", testrepo.Show(t, dir, got, "web/src/paths.ts"), want)
			if again, err := transform.Apply(ctx, r, got, m); err != nil || again != got {
				t.Fatalf("the map applied to its own result gave %s, %v; want the same tree %s", again, err, got)
			}
		}},
	}
	if len(rows) == 0 {
		t.Fatal("the table holds no row")
	}
	ran := map[string]int{}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			ran[row.name]++
			row.check(t)
		})
	}
	for name, count := range ran {
		if count != 1 {
			t.Errorf("row %q ran %d times, want once", name, count)
		}
	}
}

// A map whose symbols are scoped to its module is refused (symbols-scope), naming the map, where
// its sources sit in two modules, where a source sits in no module, and where a source is a
// module's root or its go.mod, which the map would move.
func TestRenameRefusesASymbolsScopeWithNoOneModule(t *testing.T) {
	testrepo.Isolate(t)
	ctx := context.Background()
	scoped := func(sources, destinations []string) manifest.Manifest {
		m := envoyScopedMap()
		m.Sources, m.Destinations = sources, destinations
		m.Writes = append(append(m.Writes, sources...), destinations...)
		return m
	}
	noModule := twoModuleFiles()
	noModule["tools/lint/lint.go"] = "package lint\n"

	rows := []struct {
		name  string
		files map[string]string
		m     manifest.Manifest
		names []string
	}{
		{
			name:  "sources in two modules",
			files: twoModuleFiles(),
			m:     scoped([]string{"packages/daemon/internal/redact", "packages/envoy/internal/redact"}, []string{"packages/daemon/redact", "packages/envoy/redact"}),
			names: []string{"packages/daemon", "packages/envoy"},
		},
		{
			name:  "a source in no module",
			files: noModule,
			m:     scoped([]string{"tools/lint"}, []string{"tools/check"}),
			names: []string{"tools/lint"},
		},
		{
			name:  "a source that is a module's root",
			files: twoModuleFiles(),
			m:     scoped([]string{"packages/envoy"}, []string{"packages/relay"}),
			names: []string{"packages/envoy"},
		},
		{
			name:  "a source that is a module's go.mod",
			files: twoModuleFiles(),
			m:     scoped([]string{"packages/envoy/go.mod"}, []string{"packages/envoy/module.mod"}),
			names: []string{"packages/envoy/go.mod"},
		},
	}
	if len(rows) == 0 {
		t.Fatal("the table holds no row")
	}
	ran := map[string]int{}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			ran[row.name]++
			r, _, tree := repo(t, row.files)
			got, err := transform.Apply(ctx, r, tree, row.m)
			var refusal *refuse.Refusal
			if !errors.As(err, &refusal) {
				t.Fatalf("Apply = %s, %v; want a symbols-scope refusal", got, err)
			}
			if refusal.Kind != "symbols-scope" || refusal.Subject != row.m.ID || strings.TrimSpace(refusal.Next) == "" {
				t.Fatalf("Apply refused [%s] %s with Next %q, want [symbols-scope] %s with a Next line", refusal.Kind, refusal.Subject, refusal.Next, row.m.ID)
			}
			for _, name := range row.names {
				if !strings.Contains(refusal.Reason, refuse.Path(name)) {
					t.Errorf("the reason %q does not name %s", refusal.Reason, refuse.Path(name))
				}
			}
		})
	}
	for name, count := range ran {
		if count != 1 {
			t.Errorf("row %q ran %d times, want once", name, count)
		}
	}
}

package transform_test

import (
	"context"
	"strings"
	"testing"

	"github.com/sjawhar/legion/tools/moves/internal/manifest"
	"github.com/sjawhar/legion/tools/moves/internal/testrepo"
	"github.com/sjawhar/legion/tools/moves/internal/transform"
)

// A root Go module's "." key opens a module section just as a nested module's
// directory does. The next top-level key ends that section.
func TestRenameScopesRootModuleSymbolsToItsYAMLSection(t *testing.T) {
	testrepo.Isolate(t)
	const target = ".github/go-legs.yaml"
	const before = `# Keep internal/redact outside the module section.
".":
  root-go:
    1:
      - internal/redact
unrelated:
  - internal/redact
`
	const want = `# Keep internal/redact outside the module section.
".":
  root-go:
    1:
      - redact
unrelated:
  - internal/redact`
	r, dir, tree := repo(t, map[string]string{
		"go.mod":                    "module example.com/root\n\ngo 1.27\n",
		"internal/redact/redact.go": "package redact\n",
		target:                      before,
	})
	m := manifest.Manifest{
		ID:           "20261207190000-root-redact",
		Kind:         manifest.FileRename,
		Sources:      []string{"internal/redact/redact.go"},
		Destinations: []string{"redact/redact.go"},
		NonGoTargets: []string{target},
		Symbols:      map[string]string{"internal/redact": "redact"},
		SymbolsScope: manifest.ScopeModule,
		Writes:       []string{"internal/redact", "redact", target},
	}
	got, err := transform.Apply(context.Background(), r, tree, m)
	if err != nil {
		t.Fatal(err)
	}
	if text := strings.TrimSuffix(testrepo.Show(t, dir, got, target), "\n"); text != want {
		t.Fatalf("root module scope changed text outside its YAML section:\n%s\nwant:\n%s", text, want)
	}
}

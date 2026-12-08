package carry_test

import (
	"slices"
	"testing"

	"github.com/sjawhar/legion/tools/moves/internal/carry"
	"github.com/sjawhar/legion/tools/moves/internal/manifest"
	"github.com/sjawhar/legion/tools/moves/internal/testrepo"
)

// The legs file of a tree of two modules, as B holds it, as the branch H changes it (envoy's
// internal/redact moved from leg 1 to leg 2, and a daemon line added), and as the carry must leave
// it: H's file with envoy's internal/redact and internal/clock rewritten and nothing else.
const (
	baseLegs = `# The packages each leg of a Go job runs, by module. Each module lists internal/redact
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
	branchLegs = `# The packages each leg of a Go job runs, by module. Each module lists internal/redact
# in exactly one leg.
packages/daemon:
  daemon-go:
    1:
      - internal/redact
      - internal/redact/extra
      - internal/clock
      - internal/clock/clocktest
    2:
      - internal/store
packages/envoy:
  envoy-go:
    1:
      - internal/clock
      - internal/clock/clocktest
    2:
      - internal/dispatch
      - internal/redact
`
	carriedLegs = `# The packages each leg of a Go job runs, by module. Each module lists internal/redact
# in exactly one leg.
packages/daemon:
  daemon-go:
    1:
      - internal/redact
      - internal/redact/extra
      - internal/clock
      - internal/clock/clocktest
    2:
      - internal/store
packages/envoy:
  envoy-go:
    1:
      - clock
      - clock/clocktest
    2:
      - internal/dispatch
      - redact`
)

// A branch that moves a line of the legs file's envoy section and adds one to its daemon section
// carries clean over a move whose symbols are scoped to the envoy module: the moved line is
// rewritten at the branch's new place, and the daemon section stays as the branch has it.
func TestCarryScopesSymbolsToTheMovesModule(t *testing.T) {
	testrepo.Isolate(t)
	m := manifest.Manifest{
		ID: "20261207120000-envoy-redact", Kind: manifest.FileRename,
		Sources:      []string{"packages/envoy/internal/redact", "packages/envoy/internal/clock"},
		Destinations: []string{"packages/envoy/redact", "packages/envoy/clock"},
		NonGoTargets: []string{".github/go-legs.yaml"},
		Symbols:      map[string]string{"internal/redact": "redact", "internal/clock": "clock"},
		SymbolsScope: manifest.ScopeModule,
		Writes:       []string{"packages/envoy", ".github/go-legs.yaml"},
	}

	rows := []struct {
		name  string
		check func(t *testing.T)
	}{
		{"the branch's legs file carries with the envoy line at its new place and the daemon lines as they are", func(t *testing.T) {
			files := map[string]string{".github/go-legs.yaml": baseLegs}
			for _, module := range []string{"daemon", "envoy"} {
				root := "packages/" + module
				files[root+"/go.mod"] = "module example.com/" + module + "\n\ngo 1.27\n"
				files[root+"/internal/redact/redact.go"] = "package redact\n"
				files[root+"/internal/clock/clock.go"] = "package clock\n"
				files[root+"/internal/clock/clocktest/clocktest.go"] = "package clocktest\n"
			}
			dir := testrepo.Init(t, files)
			r := openRepo(t, dir)
			base := testrepo.Git(t, dir, "rev-parse", "HEAD")
			upstream := testrepo.MoveCommit(t, r, base, m)
			testrepo.Git(t, dir, "update-ref", "refs/heads/main", upstream)
			testrepo.Git(t, dir, "checkout", "-q", "-b", "branch", base)
			testrepo.Commit(t, dir, map[string]string{
				".github/go-legs.yaml":                           branchLegs,
				"packages/daemon/internal/redact/extra/extra.go": "package extra\n",
			}, nil, "branch work")

			o := runCarry(t, carry.Options{Dir: dir, Target: "main"})
			if o.err != nil || o.code != 0 || len(o.result.Conflicted) != 0 {
				t.Fatalf("the carry did not carry clean:\n%s", o)
			}
			if !slices.Equal(o.result.Moves, []string{m.ID}) {
				t.Fatalf("Moves = %v, want [%s]", o.result.Moves, m.ID)
			}
			testrepo.SameLines(t, "the carried .github/go-legs.yaml", testrepo.Show(t, dir, "HEAD", ".github/go-legs.yaml"), carriedLegs)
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

package selection

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/legion/tools/models/internal/checker"
	"github.com/sjawhar/legion/tools/models/internal/manifest"
)

func catalog() []manifest.Model {
	return []manifest.Model{
		{ID: "fixture", Kind: "quint", Dir: "models/fixture", Properties: []manifest.Property{{Name: "mutex"}}, GoTests: []manifest.GoTest{{Module: "packages/fixture", Package: "./fixturechecks"}}},
		{ID: "airlock", Kind: "lean", Dir: "models/airlock", Lean: manifest.Lean{AxiomsScript: "scripts/axioms.sh"}, Properties: []manifest.Property{{Name: "T1", Theorem: "M.T1"}}, GoTests: []manifest.GoTest{{Module: "products/app", Package: "./checks"}}},
	}
}

func fixturePackages(_ context.Context, test manifest.GoTest) (map[string][]string, error) {
	switch test.Package {
	case "./fixturechecks":
		return map[string][]string{"packages/fixture/fixturechecks": nil}, nil
	case "./checks":
		return map[string][]string{"products/app/checks": nil, "products/app/library": {"templates/x.html"}}, nil
	default:
		return nil, errors.New("unexpected Go test")
	}
}

func moduleRoot(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	for _, module := range []string{"packages/fixture", "products/app"} {
		dir := filepath.Join(root, module)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.com/"+filepath.Base(module)+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func TestRunSelectsTheTouchedModel(t *testing.T) {
	models := catalog()
	m := &models[1]
	m.Dir = "models/example"
	m.Code = []string{"products/app/code"}
	m.Faults = []manifest.Fault{{Patch: "faults/example.patch"}}
	m.Inputs = []manifest.Input{{Path: "inputs/seeds"}}
	options := Options{Depth: "ci", All: true, Jobs: 1}
	selected, err := Select(t.Context(), "", models, options, nil, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"models/example/Proofs.lean", "products/app/code/new.go", "faults/example.patch", "inputs/seeds/new", "products/app/checks/test.go", "products/app/go.mod", m.Lean.AxiomsScript, "products/app/library/dependency.go", "products/app/library/data.txt", "docs/model-notes.md", "models/example-other/file", "products/app/library/sub/file.go"} {
		t.Run(p, func(t *testing.T) {
			got := Changed(t.Context(), moduleRoot(t), selected, []string{p}, fixturePackages, io.Discard)
			want := !slices.Contains([]string{"docs/model-notes.md", "models/example-other/file", "products/app/library/sub/file.go"}, p)
			if want && (len(got) != 1 || got[0].ID != "airlock") || !want && len(got) != 0 {
				t.Fatalf("selected: %+v", got)
			}
		})
	}
}

func TestChangedEmbeddedFileSelectsModel(t *testing.T) {
	model := []Model{{Model: catalog()[1]}}
	for _, tc := range []struct {
		path string
		want int
	}{{"products/app/library/templates/x.html", 1}, {"products/app/library/templates/y.html", 0}} {
		if got := Changed(t.Context(), moduleRoot(t), model, []string{tc.path}, fixturePackages, io.Discard); len(got) != tc.want {
			t.Fatalf("%s selects %+v", tc.path, got)
		}
	}
}

func TestChangedShardTemplateContainment(t *testing.T) {
	models := []Model{{Model: manifest.Model{Dir: "models/fixture", Inputs: []manifest.Input{
		{Family: "approved", Path: "./data/{shard}.json/input.qnt", Shards: 16},
	}}}}
	for _, tc := range []struct {
		path string
		want int
	}{
		{"data", 1},
		{"data/3.json", 1},
		{"data/3.json/input.qnt", 1},
		{"data/3.json/input.qnt/child", 1},
		{"data/3.json/other.qnt", 0},
		{"data/03.json/input.qnt", 0},
		{"data/+3.json/input.qnt", 0},
		{"data/-1.json/input.qnt", 0},
		{"data/16.json/input.qnt", 0},
	} {
		if got := Changed(t.Context(), moduleRoot(t), models, []string{tc.path}, nil, io.Discard); len(got) != tc.want {
			t.Errorf("change to %s selected %d model(s), want %d", tc.path, len(got), tc.want)
		}
	}
}

func TestChangedShardTemplateDoesNotAllocatePerShard(t *testing.T) {
	inputs := []manifest.Input{{Family: "approved", Path: "approved_{shard}.qnt", Shards: 16}}
	models := []Model{{Model: manifest.Model{Dir: "models/fixture", Inputs: inputs}}}
	root := moduleRoot(t)
	changed := []string{"unrelated.qnt", "approved_3.qnt"}
	allocs := func() float64 {
		return testing.AllocsPerRun(1, func() {
			if got := Changed(t.Context(), root, models, changed, nil, io.Discard); len(got) != 1 {
				t.Fatalf("selected %d model(s), want 1", len(got))
			}
		})
	}
	small := allocs()
	inputs[0].Shards = 1_000_000
	if large := allocs(); large > small {
		t.Errorf("one million shards allocated %g times, 16 shards allocated %g times", large, small)
	}
	changed[1] = "approved_999999.qnt"
	if got := Changed(t.Context(), root, models, changed, nil, io.Discard); len(got) != 1 {
		t.Errorf("change to %s selected %d model(s), want 1", changed[1], len(got))
	}
}

func TestUnrelatedChangesDoNotSelectKnownGoDependencies(t *testing.T) {
	list := fixturePackages
	if got := Changed(t.Context(), moduleRoot(t), []Model{{Model: catalog()[0]}}, []string{"unknown.go"}, list, io.Discard); len(got) != 0 {
		t.Fatal(got)
	}
}

func TestFiltersApplyBeforeListingGoPackages(t *testing.T) {
	root := t.TempDir()
	bin := t.TempDir()
	git := `#!/bin/sh
case "$1" in
  rev-parse) [ "$2" = --verify ] && [ "$3" = --end-of-options ] && [ "$4" = 'base^{commit}' ] || exit 8; printf 'basehash\n';;
  diff) [ "$*" = 'diff --name-only -z --no-renames basehash HEAD --' ] || exit 9; printf 'products/app/compiled/unknown.go\0';;
  *) exit 7;;
esac
`
	if err := os.WriteFile(filepath.Join(bin, "git"), []byte(git), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	if err := os.MkdirAll(filepath.Join(root, "products/app"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "products/app/go.mod"), []byte("module example.com/app\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	models := catalog()
	models[0].GoTests[0].Module = "products/app"
	base := "base"
	for _, filter := range []Options{{Stages: []string{"build"}}, {Properties: []string{"T1"}}} {
		filter.Depth, filter.All, filter.Jobs, filter.ChangedSince = "ci", true, 1, &base
		calls := 0
		p := Packages{Root: root, Run: func(_ context.Context, c checker.Command) checker.Output {
			calls++
			if c.Args[len(c.Args)-1] != "./checks" {
				t.Fatalf("go list: %v", c.Args)
			}
			return checker.Output{Text: filepath.Join(root, "products/app/compiled") + "\n"}
		}}
		got, err := Select(t.Context(), root, models, filter, &p, io.Discard)
		if err != nil || calls != 1 || len(got) != 1 || got[0].ID != "airlock" {
			t.Fatalf("calls %d, selected %+v (%v)", calls, got, err)
		}
	}
}

func TestSharedInputsSelectEveryModel(t *testing.T) {
	var models []Model
	for _, m := range catalog() {
		models = append(models, Model{Model: m})
	}
	for _, p := range []string{manifest.Path, "tools/models/cmd/models/main.go", "tools/models/internal/report/report_test.go", manifest.ToolRows, ".github/scripts/ci-tools.sh", ".github/workflows/ci.yaml", ".github/workflows/ci-job-formal-models.yaml", ".github/actions/go-test-events-upload/action.yml", "tools/go.mod", "tools/go.sum"} {
		if got := Changed(t.Context(), moduleRoot(t), models, []string{p}, nil, io.Discard); !reflect.DeepEqual(got, models) {
			t.Errorf("%s selected %+v", p, got)
		}
	}
}

func TestToolChangesSelectModelsThatUseThem(t *testing.T) {
	// The catalog's Go tests need their modules: an unreadable workspace selects its model.
	root := moduleRoot(t)
	bin := t.TempDir()
	files := map[string]string{
		filepath.Join(bin, "git"): `#!/bin/sh
case "$1" in
  rev-parse) [ "$4" = 'base^{commit}' ] && printf 'hash\n';;
  diff) [ "$*" = 'diff --name-only -z --no-renames hash HEAD --' ] || exit 2
        printf '%s\0' "$CHANGED_PATH";;
  *) exit 3;;
esac
`,
		filepath.Join(root, ".bun-version"): "1.3.0\n",
		filepath.Join(root, "bun"):          "",
	}
	for path, content := range files {
		if err := os.WriteFile(path, []byte(content), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	// Reading a Go test's workspace runs go, so keep its directory and no other.
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+filepath.Dir(goBin))
	models := append(catalog(), manifest.Model{
		ID: "other-quint", Kind: "quint", Dir: "models/other",
		Properties: []manifest.Property{{Name: "hold", Kind: "hold"}},
	})
	models[0].Inputs = []manifest.Input{{Family: "generated", Depth: "deep", Path: "shards/generated_{shard}.qnt", Generate: []string{"bun", "shard_{shard}.ts"}}}
	models[2].Inputs = []manifest.Input{{Family: "generated", Depth: "deep", Path: "other-shards/generated_{shard}.qnt", Generate: []string{"./bun", "{shard}"}}}
	options := Options{Depth: "ci", ChangedSince: new("base")}
	for _, tc := range []struct {
		path string
		want []string
	}{
		{".github/actions/install-elan/action.yml", []string{"airlock"}},
		{".github/actions/install-model-tools/install.sh", []string{"fixture", "other-quint"}},
		{".bun-version", []string{"fixture"}},
		{".github/actions/setup-bun/action.yml", []string{"fixture"}},
		{manifest.ToolRows, []string{"fixture", "airlock", "other-quint"}},
	} {
		t.Run(tc.path, func(t *testing.T) {
			t.Setenv("CHANGED_PATH", tc.path)
			legs, err := Matrix(t.Context(), root, models, options, &Packages{}, io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			var ids []string
			for _, leg := range legs {
				ids = append(ids, leg.ID)
			}
			if !slices.Equal(ids, tc.want) {
				t.Fatalf("selected %v, want %v", ids, tc.want)
			}
			t.Logf("select --depth ci --changed-since base: %s selected %v", tc.path, ids)
		})
	}
	t.Run("unpinned repository generator named bun", func(t *testing.T) {
		if err := os.Remove(filepath.Join(root, ".bun-version")); err != nil {
			t.Fatal(err)
		}
		t.Setenv("CHANGED_PATH", ".github/actions/setup-bun/action.yml")
		if legs, err := Matrix(t.Context(), root, models, options, &Packages{}, io.Discard); err != nil || len(legs) != 0 {
			t.Fatalf("selected %v (%v), want no models", legs, err)
		}
	})
}

func TestRouterOnlyInputsDoNotSelectModelLegs(t *testing.T) {
	models := []Model{{Model: catalog()[0]}, {Model: catalog()[1]}}
	for _, path := range []string{".github/scripts/edited-migrations-base.sh"} {
		if got := Changed(t.Context(), moduleRoot(t), models, []string{path}, nil, io.Discard); len(got) != 0 {
			t.Errorf("%s selected %v", path, got)
		}
	}
}

func TestPostgresSettingsSelectOnlyModelsNeedingPostgres(t *testing.T) {
	for _, path := range []string{".github/scripts/postgres-service-settings.sh", ".github/scripts/fetch-depth-if-shallow.sh"} {
		t.Run(path, func(t *testing.T) {
			models := []Model{{Model: catalog()[0]}, {Model: catalog()[1]}}
			paths := []string{path}
			if got := Changed(t.Context(), moduleRoot(t), models, paths, nil, io.Discard); len(got) != 0 {
				t.Fatal(got)
			}
			models[0].GoTests[0].Postgres = true
			if got := Changed(t.Context(), moduleRoot(t), models, paths, nil, io.Discard); !reflect.DeepEqual(got, models[:1]) {
				t.Fatal(got)
			}
		})
	}
}

func TestMatrixFlagsFollowSelectedFamiliesStagesAndProperties(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, ".bun-version"), []byte("1.3.0\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	models := catalog()
	models[0].Properties = []manifest.Property{{Name: "mutex", Kind: "hold"}, {Name: "violation", Kind: "violate"}}
	models[0].Inputs = []manifest.Input{{Family: "approved", Depth: "deep", Generate: []string{"bun", "shard_{shard}.ts"}}}
	models[1].Depths = map[string]manifest.Depth{"ci": {Fuzz: "10s"}, "deep": {Fuzz: "10s"}}
	models[1].GoTests[0] = manifest.GoTest{Name: "compare", Fuzz: "FuzzCompare", Postgres: true}
	models[1].Properties = append(models[1].Properties, manifest.Property{Name: "compare", GoTest: "compare"})
	for _, row := range []struct {
		o    Options
		want []Leg
	}{
		{Options{Depth: "ci", Models: []string{"fixture"}}, []Leg{{ID: "fixture", Model: "fixture", Kind: "quint"}}},
		{Options{Depth: "deep", Models: []string{"fixture"}}, []Leg{{ID: "fixture", Model: "fixture", Kind: "quint", Java: true, Bun: true}}},
		{Options{Depth: "deep", Stages: []string{"simulate"}}, []Leg{{ID: "fixture", Model: "fixture", Kind: "quint"}}},
		{Options{Depth: "deep", Properties: []string{"violation"}}, []Leg{{ID: "fixture", Model: "fixture", Kind: "quint"}}},
		{Options{Depth: "deep", Stages: []string{"go-tests"}, Properties: []string{"compare"}}, []Leg{{ID: "airlock", Model: "airlock", Kind: "lean", Lean: true, Postgres: true}}},
		{Options{Depth: "deep", Stages: []string{"fuzz"}, Properties: []string{"compare"}}, []Leg{{ID: "airlock", Model: "airlock", Kind: "lean", Lean: true, Fuzz: true, Postgres: true}}},
		{Options{Depth: "deep", Properties: []string{"T1"}}, []Leg{{ID: "airlock", Model: "airlock", Kind: "lean", Lean: true}}},
	} {
		got, err := Matrix(t.Context(), root, models, row.o, nil, io.Discard)
		if err != nil || !slices.Equal(got, row.want) {
			t.Errorf("%+v: got %v (%v), want %v", row.o, got, err, row.want)
		}
	}
	models[0].Inputs[0].Generate[0] = "go"
	if got, err := Matrix(t.Context(), root, models[:1], Options{Depth: "deep"}, nil, io.Discard); err != nil || !slices.Equal(got, []Leg{{ID: "fixture", Model: "fixture", Kind: "quint", Java: true}}) {
		t.Fatalf("non-Bun generator: %v (%v)", got, err)
	}
	models[0].Inputs[0].Generate[0] = "bun"
	root = t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "bun"), nil, 0o700); err != nil {
		t.Fatal(err)
	}
	if got, err := Matrix(t.Context(), root, models[:1], Options{Depth: "deep"}, nil, io.Discard); err != nil || !slices.Equal(got, []Leg{{ID: "fixture", Model: "fixture", Kind: "quint", Java: true}}) {
		t.Fatalf("repository file named bun: %v (%v)", got, err)
	}
}

func TestUnknownGoReadsSelectTheModelAndSayWhy(t *testing.T) {
	var stderr bytes.Buffer
	models := []Model{{Model: catalog()[0]}}
	got := Changed(t.Context(), moduleRoot(t), models, []string{"packages/fixture/unknown.go"}, func(context.Context, manifest.GoTest) (map[string][]string, error) {
		return nil, errors.New("go list failed")
	}, &stderr)
	if !reflect.DeepEqual(got, models) || stderr.String() != "Selecting fixture: the Go packages its tests compile are unknown: go list failed\n" {
		t.Fatalf("%v %s", got, &stderr)
	}
}

func TestDefaultStagesForEachModelKind(t *testing.T) {
	got, err := Select(t.Context(), "", catalog(), Options{All: true, Depth: "ci", Jobs: 1}, nil, io.Discard)
	if err != nil || len(got) != 2 {
		t.Fatalf("selected %+v (%v)", got, err)
	}
	for i, want := range []struct {
		id     string
		stages []string
	}{
		{"fixture", []string{"typecheck", "test", "simulate", "exhaustive", "go-tests"}},
		{"airlock", []string{"build", "axioms", "go-tests", "fuzz"}},
	} {
		if got[i].ID != want.id || !slices.Equal(got[i].Stages, want.stages) {
			t.Errorf("%s selected stages %v; want %s %v", got[i].ID, got[i].Stages, want.id, want.stages)
		}
	}
}

func TestSimAllSelectsQuintModelsOnly(t *testing.T) {
	got, err := Select(t.Context(), "", catalog(), Options{All: true, Depth: "sim", Seed: new("0x51a7"), Samples: new(100), Jobs: 1}, nil, io.Discard)
	if err != nil || len(got) != 1 || got[0].ID != "fixture" || !slices.Equal(got[0].Stages, []string{"simulate"}) {
		t.Fatalf("%v %v", got, err)
	}
}

func TestSimRefusesExplicitLeanModel(t *testing.T) {
	_, err := Select(t.Context(), "", catalog(), Options{Models: []string{"fixture", "airlock"}, Depth: "sim", Seed: new("0x51a7"), Samples: new(100), Jobs: 1}, nil, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "sim runs only the simulate stage of Quint models") {
		t.Fatal(err)
	}
}

func TestRunRefusesInvalidSelections(t *testing.T) {
	for _, tc := range []struct {
		o    Options
		want string
	}{
		{Options{}, "name one or more models or use --all"},
		{Options{Models: []string{"fixture"}, All: true}, "name one or more models or use --all"},
		{Options{Models: []string{"unknown"}}, "unknown model unknown"},
		{Options{Models: []string{"fixture"}, Stages: []string{"build"}}, "no selected model has stage build"},
		{Options{Models: []string{"fixture"}, Properties: []string{"T1"}}, "no selected model has property T1"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			tc.o.Depth, tc.o.Jobs = "ci", 1
			_, err := Select(t.Context(), "", catalog(), tc.o, nil, io.Discard)
			var refusal *Error
			if !errors.As(err, &refusal) || refusal.Message != "run: "+tc.want {
				t.Fatal(err)
			}
		})
	}
}

func TestPackageListingKeepsTestEmbedsAndTags(t *testing.T) {
	root := t.TempDir()
	module := filepath.Join(root, "mod")
	// go list names directories that exist, which the listing resolves.
	for _, dir := range []string{"mod/check", "mod-other/packages"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(module, "go.mod"), []byte("module example.com/mod\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	test := manifest.GoTest{Module: "mod", Package: "./check", Tags: []string{"a", "b"}}
	calls := 0
	p := Packages{Root: root, Run: func(_ context.Context, c checker.Command) checker.Output {
		calls++
		if c.Dir != module || !manifest.RegularFile(c.Env["GOWORK"]) || !c.SplitStderr || !slices.Equal(c.Args[:6], []string{"go", "list", "-tags", "a,b", "-deps", "-test"}) {
			t.Fatalf("Go listing: %+v", c)
		}
		for _, kind := range []string{".EmbedFiles", ".TestEmbedFiles", ".XTestEmbedFiles"} {
			if !strings.Contains(c.Args[7], kind) {
				t.Fatalf("missing %s: %s", kind, c.Args[7])
			}
		}
		return checker.Output{Text: module + "/check\tmain.txt\ttest.txt\n" + module + "/check\ttest.txt\texternal.txt\n" + root + "/mod-other/packages\tother.txt\n"}
	}}
	for range 2 {
		got, err := p.List(t.Context(), test)
		if err != nil || !reflect.DeepEqual(got, map[string][]string{"mod/check": {"external.txt", "main.txt", "test.txt"}}) {
			t.Fatalf("%v %v", got, err)
		}
	}
	if calls != 1 {
		t.Fatalf("go list called %d times", calls)
	}
}

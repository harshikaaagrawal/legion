package main

// The files of testdata/golangci are the real executables' outputs, which prove's reader and
// version rule must read. They were captured in the official image golang:1.27.3 at the digest
// sha256:e519d3b0a5b285e5aa53ab9eef02bc6bbb9cb04608389b743a136a9ce75f0d1e (go1.27.3 linux/amd64),
// with GOTOOLCHAIN=local GOFLAGS= GOWORK=off, and golangci-lint v2.15.0 installed by
//
//	GOBIN=/work/bin go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0
//
// whose `golangci-lint run --help` lists --enable-only ("Override linters configuration section to
// only run the specific linter(s)"). The module was made for them: go.mod `module example.com/fix`
// (go 1.27.3); target/t.go and other/o.go, package clauses alone; refused/r.go, a blank import of
// example.com/fix/target; allowed/a.go, of example.com/fix/other; missing/m.go, of
// example.com/fix/nothere, which no package is; ignored/shared.go, a package clause, beside
// ignored/part_windows.go, a blank import of example.com/fix/target; and config.yml, whose
// run.relative-path-mode is cfg and run.tests false, which enables depguard alone with two lax
// rules, fixture-rule-a and fixture-rule-b, each with files $all and !$test and a deny entry
// example.com/fix/target$ with a desc, and sets issues.max-issues-per-linter and
// issues.max-same-issues to 0 and issues.uniq-by-line to false. In that module:
//
//	version-short.txt         golangci-lint version --short
//	report-refusals.json      golangci-lint run -c config.yml --enable-only depguard --output.json.path report-refusals.json --output.text.path stderr ./refused/...  (exit 1)
//	report-clean.json         the same over ./allowed/...  (exit 0)
//	report-missing.json       the same over ./missing/...  (exit 0: depguard loads in syntax mode, so no typecheck finding)
//	golist-missing.json       go list -e -json -deps ./missing/...
//	golist-ok.json            go list -e -json -deps ./allowed/...
//	golist-ignored.json       GOOS=linux go list -e -json -deps ./ignored/...
//	version-short-custom.txt  custom-gcl version --short
//
// where custom-gcl is what `golangci-lint custom -v --destination <dir>` built, over its
// .custom-gcl.yml, in a checkout of cybermonklabs/legion at
// bff7e8e4c6e1d78b4d97dd589098572fe5058f27: prove takes a custom build of GolangciVersion as well
// as the stock build, which the lint step passes by --golangci-lint.
//
// typecheck.json.out is copied from tools/quality/internal/tools/testdata/golangci/, where
// TestGolangciTypecheckIsUnreadable reads it: what `GOWORK=off golangci-lint run --config
// .golangci.yml --output.json.path typecheck.json.out --output.text.path stderr ./cmd/tidy` wrote,
// with golangci-lint v2.15.0 and the repository's .golangci.yml, over a module example.com/capture
// whose cmd/tidy/main.go holds `var count int = "three"`: one finding of the linter typecheck. It
// exited 1.

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/tables"
	"github.com/sjawhar/envoy/testexec"
)

// golangciCapture reads a captured output of testdata/golangci.
func golangciCapture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "golangci", name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// captureRow is a row of the captured module example.com/fix, whose packages/envoy is that module:
// file plants imp, and the policy refuses it by refused.
func captureRow(name, file, imp string, refused ...string) *proofRow {
	return &proofRow{Name: name, File: tables.EnvoyTree + "/" + file, Imports: []string{imp},
		Refused: map[string][]string{imp: refused}, Dropped: map[string][]string{}}
}

// The captured module's rules and packages.
const (
	captureModule = "example.com/fix"
	captureTarget = captureModule + "/target"
	captureRuleA  = "fixture-rule-a"
	captureRuleB  = "fixture-rule-b"
)

func TestProveReadsEveryRefusalOfTheReport(t *testing.T) {
	t.Parallel()
	rules := []string{captureRuleA, captureRuleB}
	read := func(t *testing.T, exit int, name string) []reportFinding {
		t.Helper()
		findings, err := readReport(exit, golangciCapture(t, name), nil, rules)
		if err != nil {
			t.Fatalf("readReport of %s: %v", name, err)
		}
		return findings
	}
	refused := tables.EnvoyTree + "/refused/r.go"

	t.Run("a report with two rules' refusals on one line gives both", func(t *testing.T) {
		t.Parallel()
		got := read(t, 1, "report-refusals.json")
		want := []reportFinding{{refused, captureTarget, captureRuleA}, {refused, captureTarget, captureRuleB}}
		if !slices.Equal(got, want) {
			t.Errorf("the findings of report-refusals.json are %v, want %v", got, want)
		}
		if problems := compareReport("", []*proofRow{captureRow("refused", "refused/r.go", captureTarget, captureRuleA, captureRuleB)}, got); len(problems) > 0 {
			t.Errorf("a row that expects both rules' refusals: %q", problems)
		}
		only, err := readReport(1, golangciCapture(t, "report-refusals.json"), nil, []string{captureRuleA})
		if want := want[:1]; err != nil || !slices.Equal(only, want) {
			t.Errorf("with write's rules %s alone, the findings are %v, %v; want %v, since a finding of another rule is no rule's that write made", captureRuleA, only, err, want)
		}
	})

	t.Run("a clean report gives none", func(t *testing.T) {
		t.Parallel()
		if got := read(t, 0, "report-clean.json"); len(got) > 0 {
			t.Errorf("the findings of report-clean.json are %v, want none", got)
		}
	})

	t.Run("a real typecheck report fails", func(t *testing.T) {
		t.Parallel()
		_, err := readReport(1, golangciCapture(t, "typecheck.json.out"), nil, rules)
		if err == nil || !strings.Contains(err.Error(), "could not type-check") || !strings.Contains(err.Error(), "packages/envoy/cmd/tidy/main.go:1") {
			t.Errorf("readReport of typecheck.json.out: %v; want a failure that names the typecheck finding", err)
		}
	})

	t.Run("the report over a missing import holds no typecheck finding, and the load check catches it", func(t *testing.T) {
		t.Parallel()
		row := captureRow("missing", "missing/m.go", captureModule+"/nothere")
		findings := read(t, 0, "report-missing.json")
		if problems := compareReport("", []*proofRow{row}, findings); len(findings) > 0 || len(problems) > 0 {
			t.Errorf("report-missing.json gives the findings %v and the problems %q; want none, since depguard reads the file in syntax mode", findings, problems)
		}
		problems, err := loadProblems(captureModule, "", []*proofRow{row}, golangciCapture(t, "golist-missing.json"))
		if err != nil {
			t.Fatal(err)
		}
		if got := holding(problems, `the row "missing"`, "its import of example.com/fix/nothere does not load", "no required module provides package"); len(got) != 1 || len(problems) != 1 {
			t.Errorf("the load check on golist-missing.json names %q; want the row named once, by its import", problems)
		}
	})

	t.Run("the load check passes on golist-ok.json", func(t *testing.T) {
		t.Parallel()
		problems, err := loadProblems(captureModule, "", []*proofRow{captureRow("allowed", "allowed/a.go", captureModule+"/other")}, golangciCapture(t, "golist-ok.json"))
		if err != nil || len(problems) > 0 {
			t.Errorf("the load check on golist-ok.json: %q, %v; want no problem", problems, err)
		}
	})

	t.Run("the load check names a planted file that the build leaves out", func(t *testing.T) {
		t.Parallel()
		part := captureRow("part_windows.go", "ignored/part_windows.go", captureTarget)
		shared := &proofRow{Name: "shared.go", File: tables.EnvoyTree + "/ignored/shared.go"}
		problems, err := loadProblems(captureModule, contextLabel("linux", ""), []*proofRow{part, shared}, golangciCapture(t, "golist-ignored.json"))
		if err != nil {
			t.Fatal(err)
		}
		if got := holding(problems, `the row "part_windows.go"`, "the build under GOOS=linux leaves out "+part.File, "IgnoredGoFiles"); len(got) != 1 || len(problems) != 1 {
			t.Errorf("the load check on golist-ignored.json names %q; want part_windows.go alone, as a file the build leaves out, though its package loads", problems)
		}
	})

	t.Run("an exit of 3 fails", func(t *testing.T) {
		t.Parallel()
		_, err := readReport(3, nil, []byte("Error: unknown flag: --no-such-flag\n"), rules)
		if err == nil || !strings.Contains(err.Error(), "exited 3") || !strings.Contains(err.Error(), "unknown flag") {
			t.Errorf("readReport of an exit of 3: %v; want a failure that names the exit and the standard error", err)
		}
	})

	t.Run("a report that does not parse fails", func(t *testing.T) {
		t.Parallel()
		for _, report := range []struct{ text, want string }{
			{`{"Issues":[`, "does not parse"},
			{`{}`, "holds no Issues list"},
			{`{"Issues":null}`, "holds no Issues list"},
			{`{"Issues":[{"FromLinter":"depguard","Text":"import of something","Pos":{"Filename":"a/a.go","Line":3}}]}`, "is not of the form"},
			{`{"Issues":[{"FromLinter":"depguard","Text":"import 'x' is not allowed from list 'fixture-rule-a'","Pos":{"Filename":"../a.go","Line":3}}]}`, "outside packages/envoy"},
		} {
			if _, err := readReport(1, []byte(report.text), nil, rules); err == nil || !strings.Contains(err.Error(), report.want) {
				t.Errorf("readReport of %s: %v; want a failure that says it %s", report.text, err, report.want)
			}
		}
	})

	t.Run("a finding in a file that is not a fixture is not a row's", func(t *testing.T) {
		t.Parallel()
		row := captureRow("allowed", "allowed/a.go", captureModule+"/other")
		if problems := compareReport("", []*proofRow{row}, read(t, 1, "report-refusals.json")); len(problems) > 0 {
			t.Errorf("refused/r.go's findings, with a row of allowed/a.go alone: %q; want no problem", problems)
		}
	})

	t.Run("an expected refusal that the report lacks fails and names the row", func(t *testing.T) {
		t.Parallel()
		row := captureRow("allowed, expected refused", "allowed/a.go", captureModule+"/other", captureRuleA)
		problems := compareReport("", []*proofRow{row}, read(t, 0, "report-clean.json"))
		if got := holding(problems, `the row "allowed, expected refused"`, "holds no refusal of example.com/fix/other by "+captureRuleA); len(got) != 1 || len(problems) != 1 {
			t.Errorf("a clean report and a row that expects a refusal: %q; want the row named", problems)
		}
	})

	t.Run("a refusal that no row expects fails and names the row", func(t *testing.T) {
		t.Parallel()
		findings := read(t, 1, "report-refusals.json")
		for _, tc := range []struct {
			name     string
			expected []string
			want     [][]string
		}{
			{"no refusal expected", nil, [][]string{
				{"refuses " + captureTarget + " by " + captureRuleA, "expects a pass"},
				{"refuses " + captureTarget + " by " + captureRuleB, "expects a pass"},
			}},
			{"one rule's refusal expected", []string{captureRuleA}, [][]string{
				{"refuses " + captureTarget + " by " + captureRuleB, "expects a refusal by " + captureRuleA},
			}},
			{"another rule's refusal expected", []string{captureRuleA, "fixture-rule-c"}, [][]string{
				{"holds no refusal of " + captureTarget + " by fixture-rule-c"},
				{"refuses " + captureTarget + " by " + captureRuleB},
			}},
		} {
			problems := compareReport("", []*proofRow{captureRow(tc.name, "refused/r.go", captureTarget, tc.expected...)}, findings)
			if len(problems) != len(tc.want) {
				t.Errorf("%s: %q; want %d problems", tc.name, problems, len(tc.want))
			}
			for _, parts := range tc.want {
				if got := holding(problems, append([]string{`the row "` + tc.name + `"`}, parts...)...); len(got) != 1 {
					t.Errorf("%s: %q; want one problem that names the row and holds %q", tc.name, problems, parts)
				}
			}
		}
	})

	t.Run("a stub over a fixture proof", func(t *testing.T) {
		t.Parallel()
		bin := t.TempDir()
		log := filepath.Join(bin, "calls.log")
		stub := writeStub(t, bin, "golangci-lint", `if [ "$1" = version ]; then echo 2.15.0; exit 0; fi
printf 'dir=%s GOWORK=%s args=%s\n' "$(pwd -P)" "$GOWORK" "$*" >> '`+log+`'
while [ $# -gt 0 ]; do
  if [ "$1" = --output.json.path ]; then printf '{"Issues":[]}\n' > "$2"; fi
  shift
done
`)
		files := proofFiles()
		files[golangciPinFile] = "package tools\n\nconst GolangciVersion = \"v2.15.0\"\n"
		root := proofRepo(t, proofModules(), files)
		status, stdout, stderr := runCommandOutput(t, root, "prove", "--golangci-lint", stub)
		if status != 1 {
			t.Fatalf("prove with a stub that reports no finding exits %d, want 1: %s", status, stderr)
		}
		if !strings.HasPrefix(stdout, "golangci-lint: "+stub+", version 2.15.0\n") {
			t.Errorf("prove's output begins %q; want the executable and its version", stdout[:min(len(stdout), 200)])
		}
		pairs := scratchDir("loadtest") + "/zzpairs/zzpairs.go"
		if want := `the row "pair loadtest to app": the report holds no refusal of ` + fixtureMod + `/internal/dispatch/zzprove/appp by ` + orderPrefix + `loadtest in ` + pairs; !strings.Contains(stderr, want) {
			t.Errorf("prove's problems are %s; want %s", stderr, want)
		}
		data, err := os.ReadFile(log)
		if err != nil {
			t.Fatal(err)
		}
		call := regexp.MustCompile(`^dir=\S+/run([12])/packages/envoy GOWORK=off args=run -c \.golangci-boundaries\.yml --enable-only depguard --output\.json\.path /\S+\.json --output\.text\.path stderr( \./\S+)+$`)
		var runs []string
		for line := range strings.Lines(strings.TrimSpace(string(data))) {
			m := call.FindStringSubmatch(strings.TrimSpace(line))
			if m == nil {
				t.Errorf("the stub ran as %q; want golangci-lint run over the run's fixture packages in its tree's packages/envoy, with GOWORK=off and depguard alone", line)
				continue
			}
			runs = append(runs, m[1])
		}
		if !slices.Equal(runs, []string{"1", "2"}) {
			t.Errorf("the stub ran for the runs %v; want once for each run's default build context", runs)
		}
		if !strings.Contains(string(data), " ./internal/dispatch/zzprove/loadtestp/zzpairs") {
			t.Errorf("the stub's runs %s pass no pattern of %s", data, pairs)
		}
	})
}

// writeStub writes an executable shell script name into dir and returns its path. testexec writes
// it under the fork lock, since the package's other tests start commands beside it.
func writeStub(t *testing.T, dir, name, script string) string {
	t.Helper()
	file := filepath.Join(dir, name)
	if err := testexec.WriteFile(file, []byte("#!/bin/sh\n"+script), 0o755); err != nil {
		t.Fatal(err)
	}
	return file
}

func TestProveRefusesAnotherGolangciLint(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	putFiles(t, root, map[string]string{
		golangciPinFile:              "package tools\n\n// GolangciVersion pins it.\nconst GolangciVersion = \"v2.15.0\"\n",
		tables.EnvoyTree + "/go.mod": "module " + fixtureMod + "\n",
	})
	repo := repository{envoy: filepath.Join(root, tables.EnvoyTree), root: root}
	capture := func(name string) string {
		file, err := filepath.Abs(filepath.Join("testdata", "golangci", name))
		if err != nil {
			t.Fatal(err)
		}
		return "cat '" + file + "'\n"
	}
	prints := func(version string) string { return "printf '%s\\n' '" + version + "'\n" }
	const custom = "v2.15.0-custom-gcl-CtywVqAonYyfHiH1BjUxlwGRxTd17RLpoPkL5DRqoC0"

	for _, tc := range []struct {
		name string
		// path holds the script of the golangci-lint in each directory of PATH, "" for a
		// directory with none; flag the script of the executable --golangci-lint names, or "".
		path []string
		flag string
		// want is the version found, and refused the parts of the refusal, where it is refused.
		want    string
		refused []string
	}{
		{name: "2.15.0 on PATH with no flag", path: []string{"", prints("2.15.0")}, want: "2.15.0"},
		{name: "v2.15.0 on PATH with no flag", path: []string{prints("v2.15.0")}, want: "v2.15.0"},
		{name: "the first golangci-lint on PATH", path: []string{prints("2.15.0"), prints("2.14.0")}, want: "2.15.0"},
		{name: "2.15.0 by --golangci-lint beside 2.14.0 on PATH", path: []string{prints("2.14.0")}, flag: prints("2.15.0"), want: "2.15.0"},
		{name: "2.15.1", path: []string{prints("2.15.1")}, refused: []string{"is the release 2.15.1", "pins v2.15.0"}},
		{name: "2.14.0", path: []string{prints("2.14.0")}, refused: []string{"is the release 2.14.0", "pins v2.15.0"}},
		{name: "2.15.1 by --golangci-lint beside 2.15.0 on PATH", path: []string{prints("2.15.0")}, flag: prints("2.15.1"), refused: []string{"is the release 2.15.1", "pins v2.15.0"}},
		{name: "the captured version-short.txt", path: []string{capture("version-short.txt")}, want: "2.15.0"},
		{name: "the captured version-short-custom.txt", flag: capture("version-short-custom.txt"), want: custom},
		{name: "a v2.15.0-custom-gcl-<hash> string", flag: prints("v2.15.0-custom-gcl-0123456789abcdef"), want: "v2.15.0-custom-gcl-0123456789abcdef"},
		{name: "a version with no release number", path: []string{prints("golangci-lint has version (devel)")}, refused: []string{"holds no release number", "pins v2.15.0"}},
		{name: "an executable that fails", path: []string{"echo 'golangci-lint: cannot start' >&2\nexit 3\n"}, refused: []string{"fails", "exited 3", "cannot start"}},
		{name: "no flag and no golangci-lint on PATH", path: []string{""}, refused: []string{"no golangci-lint on PATH", "--golangci-lint <path>", "pins, v2.15.0"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			base := t.TempDir()
			var dirs []string
			first := ""
			for i, script := range tc.path {
				dir := filepath.Join(base, "path", string(rune('a'+i)))
				if err := os.MkdirAll(dir, 0o755); err != nil {
					t.Fatal(err)
				}
				dirs = append(dirs, dir)
				if script != "" {
					stub := writeStub(t, dir, golangciName, script)
					if first == "" {
						first = stub
					}
				}
			}
			flag, wantPath := "", first
			if tc.flag != "" {
				flag = writeStub(t, base, "custom-gcl", tc.flag)
				wantPath = flag
			}
			got, err := findGolangci(repo, flag, strings.Join(dirs, string(os.PathListSeparator)))
			if tc.refused == nil {
				if err != nil || got.version != tc.want || got.path != wantPath {
					t.Errorf("findGolangci gives %+v, %v; want %s at %s", got, err, tc.want, wantPath)
				}
				return
			}
			if err == nil {
				t.Fatalf("findGolangci gives %+v; want a refusal", got)
			}
			for _, part := range tc.refused {
				if !strings.Contains(err.Error(), part) {
					t.Errorf("findGolangci refuses with %q; want it to hold %q", err, part)
				}
			}
		})
	}
}

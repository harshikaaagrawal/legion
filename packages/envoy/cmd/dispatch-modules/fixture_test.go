package main

import (
	"bytes"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/tables"
)

// The paths of a fixture repository, from its root.
const (
	dispatchDir = tables.EnvoyTree + "/internal/dispatch"
	fixtureLint = tables.EnvoyTree + "/" + lintFile
	fixtureBase = tables.EnvoyTree + "/" + baselineFile
	fixtureMod  = "example.com/fixture"
)

// fixtureList is the fixture's lint-packages.txt, from its root.
var fixtureList = tables.EnvoyTree + "/" + lintPackagesFile

// handLintFile is a lint file with rules and exclusions written by hand before and after each pair
// of markers.
var handLintFile = `version: "2"
linters:
  default: none
  enable: [depguard, forbidigo]
  settings:
    depguard:
      rules:
        hand-written-before:
          files: ['$all']
          deny:
            - pkg: example.com/forbidden
              desc: written by hand
        ` + rulesSection.begin + `
        stale-rule-that-write-replaces:
          files: ['$all']
        ` + rulesSection.end + `
    forbidigo:
      forbid:
        - pattern: ^fmt\.Print
  exclusions:
    rules:
      - path: ^hand\.go$
        linters: [depguard]
        text: ^import 'example\.com/forbidden'
      ` + exclusionsSection.begin + `
      ` + exclusionsSection.end + `
      - path: ^after\.go$
        linters: [forbidigo]
issues:
  max-same-issues: 0
`

// fixture is a repository with dispatch-server.md, packages/envoy/go.mod of the module
// example.com/fixture, the lint file, an empty baseline and lint list, and files added.
func fixture(files map[string]string) map[string]string {
	repo := map[string]string{
		tables.ArchitectureDir + "/dispatch-server.md": "---\ntitle: Dispatch server\n---\nDispatch.\n",
		tables.EnvoyTree + "/go.mod":                   "module " + fixtureMod + "\n\ngo 1.26\n",
		fixtureLint:                                    handLintFile,
		fixtureBase:                                    "",
		fixtureList:                                    "",
	}
	for name, data := range files {
		repo[name] = data
	}
	return repo
}

// moduleSpec is one module note of a fixture: its depends_on and its claims.
type moduleSpec struct {
	deps   []string
	claims []string
}

// moduleRepo is a fixture repository with the module notes and the files.
func moduleRepo(modules map[string]*moduleSpec, files map[string]string) map[string]string {
	repo := fixture(files)
	maps.Copy(repo, moduleNotes(modules))
	return repo
}

// moduleNotes are the module notes' files alone, to write over a fixture's notes.
func moduleNotes(modules map[string]*moduleSpec) map[string]string {
	notes := map[string]string{}
	for id, m := range modules {
		name, text := moduleNote(id, m.deps, m.claims...)
		notes[name] = text
	}
	return notes
}

// moduleNote is the note dispatch-<id>.md of a module, with its depends_on and claims.
func moduleNote(id string, dependsOn []string, claims ...string) (string, string) {
	return tables.ArchitectureDir + "/dispatch-" + id + ".md", noteText("dispatch-server", dependsOn, claims...)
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

// writeRepo writes a fixture repository under a directory of the test's and returns its root.
func writeRepo(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	putFiles(t, root, files)
	return root
}

func putFiles(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for name, data := range files {
		if err := putFile(root, name, data); err != nil {
			t.Fatal(err)
		}
	}
}

// runCommand runs the command line from the fixture's packages/envoy and returns its exit status
// and its standard error.
func runCommand(t *testing.T, root string, args ...string) (int, string) {
	t.Helper()
	status, _, stderr := runCommandOutput(t, root, args...)
	return status, stderr
}

// runCommandOutput runs the command line from the fixture's packages/envoy and returns its exit
// status, its standard output and its standard error.
func runCommandOutput(t *testing.T, root string, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	status := run(filepath.Join(root, tables.EnvoyTree), args, &stdout, &stderr)
	return status, stdout.String(), stderr.String()
}

// mustWrite runs write in the fixture, fails the test where it fails, and returns the rules it
// wrote, by name.
func mustWrite(t *testing.T, root string) map[string]rule {
	t.Helper()
	if status, stderr := runCommand(t, root, "write"); status != 0 {
		t.Fatalf("write exits %d: %s", status, stderr)
	}
	rules, _ := readFixtureLint(t, root)
	return rules
}

// readFixtureLint reads back the rules and the depguard exclusions of the fixture's lint file.
func readFixtureLint(t *testing.T, root string) (map[string]rule, []exclusion) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(fixtureLint)))
	if err != nil {
		t.Fatal(err)
	}
	rules, exclusions, err := readLintFile(data)
	if err != nil {
		t.Fatal(err)
	}
	return rules, exclusions
}

// outputs returns the bytes of write's three outputs in the fixture.
func outputs(t *testing.T, root string) map[string]string {
	t.Helper()
	read := map[string]string{}
	for _, name := range []string{fixtureLint, fixtureList, fixtureBase} {
		data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(name)))
		if err != nil {
			t.Fatal(err)
		}
		read[name] = string(data)
	}
	return read
}

// compiled compiles a rule as depguard reads it.
func compiled(t *testing.T, r rule) compiledRule {
	t.Helper()
	c, err := compileRule(r)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// ruleNames gives the names of the rules that start with prefix, sorted.
func ruleNames(rules map[string]rule, prefix string) []string {
	var names []string
	for name := range rules {
		if strings.HasPrefix(name, prefix) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

// entriesNaming gives the rules whose deny or allow list holds entry.
func entriesNaming(rules map[string]rule, entry string) []string {
	var names []string
	for name, r := range rules {
		if slices.Contains(r.Deny, entry) || slices.Contains(r.Allow, entry) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

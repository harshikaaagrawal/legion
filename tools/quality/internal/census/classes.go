// Package census reads each tracked path's quality class. The root .gitattributes gives every
// path one value of the attribute quality-class, and only Git reads it (git check-attr), so no
// program of this repository matches a pattern itself. Table names, for each class, the tools of
// the quality report that read its files, or the reason no tool reads them.
package census

import "slices"

// The tools of the quality report, by the names Table and each tool's adapter use.
const (
	Golangci     = "golangci-lint"
	Tsc          = "tsc"
	Depcruise    = "dependency-cruiser"
	Knip         = "knip"
	ShellCheck   = "shellcheck"
	Sqruff       = "sqruff"
	Ryl          = "ryl"
	Markdownlint = "markdownlint"
)

// ToolNames lists every tool of the report, in the order the summary prints them; tools.All()
// builds the adapters in this order.
var ToolNames = []string{Golangci, Tsc, Depcruise, Knip, ShellCheck, Sqruff, Ryl, Markdownlint}

// Class is one value of quality-class: the tools that read its files, or the reason none does.
// A class has tools or a reason, never both and never neither.
type Class struct {
	Name   string
	Tools  []string
	Reason string
}

var jsTools = []string{Tsc, Depcruise, Knip}

var table = []Class{
	{Name: "go", Tools: []string{Golangci}},
	// A change to a module file reads the whole module.
	{Name: "go-module", Tools: []string{Golangci}},
	{Name: "go-script", Reason: "A Go file under .github/scripts/ or packages/pi-legion/scripts/, which `go run` runs alone or as an overlay inside packages/daemon, outside any module. golangci-lint reads Go by package inside a module, and the lint job's gofmt step holds these files."},
	{Name: "typescript", Tools: jsTools},
	{Name: "javascript", Tools: jsTools},
	{Name: "json", Reason: "Biome checks it in the lint job, at zero findings."},
	{Name: "css", Reason: "Biome checks it in the lint job, at zero findings."},
	{Name: "html", Reason: "The Dispatch web app's entry page and the approval service's Go templates. The report pins no HTML linter."},
	{Name: "shell", Tools: []string{ShellCheck}},
	{Name: "sql", Tools: []string{Sqruff}},
	{Name: "yaml", Tools: []string{Ryl}},
	{Name: "markdown", Tools: []string{Markdownlint}},
	{Name: "python", Reason: "The report runs no Python tool and installs no Python: each Python file is to be deleted, and no change is to add one, so a Python linter would measure only files on their way out."},
	{Name: "lean", Reason: "The formal-models job builds Lean models with warnings as errors and checks their axioms."},
	{Name: "quint", Reason: "The formal-models job checks Quint models with the pinned tools."},
	{Name: "jq", Reason: "No standard jq linter. Each program runs under the test of the script that calls it."},
	{Name: "toml", Reason: "Bun and tool settings. The report pins no TOML linter."},
	{Name: "dockerfile", Reason: "The report pins no Dockerfile linter."},
	{Name: "c", Reason: "Two helpers that their callers compile. The Dispatch end-to-end suite compiles one, and the worker image's tar stage and scripts/e2e/tar-pin.sh compile packages/daemon/docker/tar/openat2-enosys.c."},
	{Name: "patch", Reason: "`bun patch` writes it from the patched package. The worker image's tar stage checks the header of each one under packages/daemon/docker/tar/patches/, then applies it over Ubuntu's series."},
	{Name: "media", Reason: "A binary asset."},
	{Name: "text", Reason: "Plain text that tests or people read. No linter applies."},
	{Name: "config", Reason: "A settings file that its own program parses."},
	{Name: "generated", Reason: "A program writes it. Its owner regenerates and compares."},
	{Name: "link", Reason: "A symbolic link. Its target has its own class."},
	{Name: "history", Reason: "A dated record that no change edits for style (AGENTS.md, \"Documentation\")."},
	{Name: "research", Reason: "A study kept as a record."},
	{Name: "vendored", Reason: "An upstream copy that this repository does not edit."},
	{Name: "test-data", Reason: "Bytes that a test reads as written."},
}

// Table returns every class, in the order the census prints them.
func Table() []Class { return slices.Clone(table) }

// ClassesOf returns the classes whose changed files select tool, in the table's order. The table
// is the one place a tool's classes are written.
func ClassesOf(tool string) []string {
	var classes []string
	for _, c := range table {
		if slices.Contains(c.Tools, tool) {
			classes = append(classes, c.Name)
		}
	}
	return classes
}

// Lookup returns the class named name, and whether the table holds it.
func Lookup(name string) (Class, bool) {
	for _, c := range table {
		if c.Name == name {
			return c, true
		}
	}
	return Class{}, false
}

// Command dispatch-modules makes Dispatch's lint of the module order from the module notes under
// .dispatch/architecture, and holds the committed lint to them. Run it from packages/envoy:
//
//	go run ./cmd/dispatch-modules write
//	go run ./cmd/dispatch-modules check [--exact]
//	go run ./cmd/dispatch-modules patterns
//	go run ./cmd/dispatch-modules prove [--golangci-lint <path> | --rows]
//
// write prints the depguard rules that the module notes and the source tree make, and an exclusion
// for each line of cmd/dispatch-modules/baseline.txt, between the marker comments of
// .golangci-boundaries.yml; writes internal/dispatch/tables/lint-packages.txt whole; and rewrites
// baseline.txt with its lines sorted. It changes no byte of .golangci-boundaries.yml outside the
// markers.
//
// check writes nothing. It fails on the notes' order problems; on a Go file that does not parse;
// on a Go file under internal/dispatch, a cmd/dispatch* or dispatchwire that no module holds; where
// the committed list and write's cover different packages that the lint must load; where the
// committed sections decide a file otherwise than write's rules and exclusions; and on a refused
// import that no line of the baseline holds. It prints a warning, which leaves its status as it
// is, for what a move leaves and the next write drops. check --exact also fails where a byte of a
// generated section, of the list or of the sorted baseline differs from write's.
//
// patterns prints each pattern of the committed lint-packages.txt that covers a package that go's
// ... wildcard loads, in the list's order: the lint's input.
//
// prove plants the proof's rows in two scratch trees, each a copy of the notes and of the tracked
// files of packages/envoy, makes each tree's rules with write's code, and gives each row its
// expected set from Refusals. It checks with go list that each planted file loads, runs
// golangci-lint's depguard over each tree's fixture packages, and fails where the report and a row's
// expected set differ, or where a named row's literal, Rules and write's rules, or a planted file
// disagree. It takes golangci-lint from PATH, or the executable that --golangci-lint names (the
// lint step's golangci-lint), and refuses one whose release is not GolangciVersion of
// tools/quality/internal/tools/golangci.go, whether that executable is the stock build or a custom
// build of that release. prove --rows prints the rows and runs neither go list
// nor golangci-lint. prove writes nothing in the checkout.
package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const usage = `usage: go run ./cmd/dispatch-modules <command>, from packages/envoy

commands:
  write           print the module rules and the baseline's exclusions into .golangci-boundaries.yml,
                  write internal/dispatch/tables/lint-packages.txt, and sort cmd/dispatch-modules/baseline.txt
  check [--exact] compare what the committed outputs decide with what write makes, writing nothing;
                  --exact also compares their bytes
  patterns        print the patterns of internal/dispatch/tables/lint-packages.txt that cover a package
  prove           plant the proof's rows in two scratch trees, check that each loads, run golangci-lint's
                  depguard over them and hold its report to each row's expected refusals; --golangci-lint
                  <path> names the executable (else golangci-lint on PATH), and --rows only prints the rows
`

// commands are the subcommands, each run with the working directory and its own arguments.
var commands = map[string]func(dir string, args []string, stdout io.Writer) error{
	"write":    runWrite,
	"check":    runCheck,
	"patterns": runPatterns,
	"prove":    runProve,
}

// errUsage is a command line that names no command or a wrong one.
var errUsage = errors.New("usage")

func main() {
	dir, err := os.Getwd()
	if err != nil {
		fmt.Fprintln(os.Stderr, "dispatch-modules:", err)
		os.Exit(1)
	}
	os.Exit(run(dir, os.Args[1:], os.Stdout, os.Stderr))
}

// run runs the command that args name from dir, which must be packages/envoy, and returns the
// exit status: 2 for a usage error, 1 for a failure.
func run(dir string, args []string, stdout, stderr io.Writer) int {
	var err error
	if len(args) == 0 {
		err = fmt.Errorf("%w: no command", errUsage)
	} else if command, ok := commands[args[0]]; !ok {
		err = fmt.Errorf("%w: unknown command %q", errUsage, args[0])
	} else {
		err = command(dir, args[1:], stdout)
	}
	switch {
	case err == nil:
		return 0
	case errors.Is(err, errUsage):
		fmt.Fprintf(stderr, "dispatch-modules: %v\n%s", err, usage)
		return 2
	default:
		fmt.Fprintln(stderr, "dispatch-modules:", err)
		return 1
	}
}

// repository is the checkout that the command reads and writes.
type repository struct {
	// envoy is packages/envoy, the command's working directory.
	envoy string
	// root is the repository's root, two directories above envoy.
	root string
	// modulePath is the module path of packages/envoy/go.mod.
	modulePath string
}

// findRepository takes the repository's root from dir, which must be packages/envoy: it refuses a
// dir where go.mod or ../../.dispatch/architecture is absent, naming it.
func findRepository(dir string) (repository, error) {
	repo := repository{envoy: dir, root: filepath.Join(dir, "..", "..")}
	for _, need := range []struct {
		name string
		dir  bool
	}{{"go.mod", false}, {"../../.dispatch/architecture", true}} {
		info, err := os.Stat(filepath.Join(dir, filepath.FromSlash(need.name)))
		if err == nil && info.IsDir() != need.dir {
			err = errors.New("wrong file type")
		}
		if err != nil {
			return repository{}, fmt.Errorf("dispatch-modules runs from packages/envoy, and %s is absent from %s: %w", need.name, dir, err)
		}
	}
	data, err := os.ReadFile(filepath.Join(dir, "go.mod"))
	if err != nil {
		return repository{}, err
	}
	if repo.modulePath, err = modulePath(data); err != nil {
		return repository{}, fmt.Errorf("%s: %w", filepath.Join(dir, "go.mod"), err)
	}
	return repo, nil
}

// modulePath reads the module directive of a go.mod file.
func modulePath(goMod []byte) (string, error) {
	for line := range strings.Lines(string(goMod)) {
		code, _, _ := strings.Cut(line, "//")
		fields := strings.Fields(code)
		if len(fields) != 2 || fields[0] != "module" {
			continue
		}
		path := fields[1]
		if strings.HasPrefix(path, `"`) || strings.HasPrefix(path, "`") {
			unquoted, err := strconv.Unquote(path)
			if err != nil {
				return "", fmt.Errorf("module directive %s: %w", path, err)
			}
			path = unquoted
		}
		return path, nil
	}
	return "", errors.New("no module directive")
}

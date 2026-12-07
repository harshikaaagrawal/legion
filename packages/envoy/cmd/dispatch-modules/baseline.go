package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/sjawhar/envoy/internal/dispatch/tables"
)

// baselineFile is the baseline, under packages/envoy.
const baselineFile = "cmd/dispatch-modules/baseline.txt"

// The names of the rules that write makes: four fixed rules, and three forms that end in a module
// note's id or a use case's name.
const (
	libEnvoyRule    = "dispatch-lib-envoy-packages"
	wireRule        = "dispatch-wire-families"
	cipherRule      = "dispatch-cipher-published-only"
	testSupportRule = "dispatch-test-support-from-tests-only"
	orderPrefix     = "dispatch-module-order-"
	usecasePrefix   = "dispatch-usecase-"
	contractPrefix  = "dispatch-contract-"
)

// baselineLine is one line of the baseline: an import that a rule refuses today, and the issue
// that removes it.
type baselineLine struct {
	// Importer is the importing package, as its path under packages/envoy.
	Importer string
	// Imported is the imported package: its path under packages/envoy for a package of this Go
	// module, and its import path for any other.
	Imported string
	Rule     string
	Key      string
}

func (l baselineLine) String() string {
	return l.Importer + " " + l.Imported + " " + l.Rule + " " + l.Key
}

// issueKey is the form of an issue's key: <PROJECT>-<number>.
var issueKey = regexp.MustCompile(`^[A-Z][A-Z0-9]*-[1-9][0-9]*$`)

// readBaseline reads the baseline of the packages/envoy at envoy and returns its lines sorted, by
// parseBaseline over the module notes that set holds.
func readBaseline(envoy string, set *tables.Set) ([]baselineLine, error) {
	data, err := os.ReadFile(filepath.Join(envoy, filepath.FromSlash(baselineFile)))
	if err != nil {
		return nil, err
	}
	return parseBaseline(baselineFile, data, moduleIDs(set))
}

// moduleIDs holds the id of each module note that set holds.
func moduleIDs(set *tables.Set) map[string]bool {
	ids := make(map[string]bool, len(set.Modules))
	for _, m := range set.Modules {
		ids[m.ID] = true
	}
	return ids
}

// parseBaseline reads the baseline named name and returns its lines sorted. It refuses, naming each
// line, a line of another count of fields than four, a rule of no form that write makes, an order or
// contract rule that names no module (modules holds the ids of the module notes), a key that is not
// <PROJECT>-<number>, and two lines for one pair and rule. A line whose rule write does not make at
// the head is no failure here.
func parseBaseline(name string, data []byte, modules map[string]bool) ([]baselineLine, error) {
	var lines []baselineLine
	var problems []error
	seen := map[[3]string]int{}
	number := 0
	for text := range strings.Lines(string(data)) {
		number++
		fields := strings.Fields(text)
		if len(fields) != 4 {
			problems = append(problems, fmt.Errorf("%s:%d: a line has four fields, <importing package> <imported package> <rule> <issue key>, and this one has %d", name, number, len(fields)))
			continue
		}
		line := baselineLine{Importer: fields[0], Imported: fields[1], Rule: fields[2], Key: fields[3]}
		if err := ruleForm(line.Rule, modules); err != nil {
			problems = append(problems, fmt.Errorf("%s:%d: %w", name, number, err))
		}
		if !issueKey.MatchString(line.Key) {
			problems = append(problems, fmt.Errorf("%s:%d: the issue key %q is not <PROJECT>-<number>", name, number, line.Key))
		}
		pair := [3]string{line.Importer, line.Imported, line.Rule}
		if first, ok := seen[pair]; ok {
			problems = append(problems, fmt.Errorf("%s:%d: line %d names the same import, %s of %s, and the same rule %s", name, number, first, line.Importer, line.Imported, line.Rule))
			continue
		}
		seen[pair] = number
		lines = append(lines, line)
	}
	if err := errors.Join(problems...); err != nil {
		return nil, err
	}
	sortBaseline(lines)
	return lines, nil
}

// ruleForm refuses a rule name of no form that write makes, and an order or contract rule whose
// module has no note.
func ruleForm(rule string, modules map[string]bool) error {
	switch rule {
	case libEnvoyRule, wireRule, cipherRule, testSupportRule:
		return nil
	}
	for _, prefix := range []string{orderPrefix, contractPrefix} {
		if id, ok := strings.CutPrefix(rule, prefix); ok {
			if !modules[id] {
				return fmt.Errorf("the rule %s names the module %q, which has no module note dispatch-%s.md", rule, id, id)
			}
			return nil
		}
	}
	if op, ok := strings.CutPrefix(rule, usecasePrefix); ok && op != "" {
		return nil
	}
	return fmt.Errorf("the rule %s is of no form that write makes (%s, %s, %s, %s, %s<module>, %s<op> or %s<module>)",
		rule, libEnvoyRule, wireRule, cipherRule, testSupportRule, orderPrefix, usecasePrefix, contractPrefix)
}

func sortBaseline(lines []baselineLine) {
	slices.SortFunc(lines, func(a, b baselineLine) int { return strings.Compare(a.String(), b.String()) })
}

// formatBaseline gives the baseline's text: one line each, in the order given.
func formatBaseline(lines []baselineLine) []byte {
	var b strings.Builder
	for _, line := range lines {
		b.WriteString(line.String())
		b.WriteByte('\n')
	}
	return []byte(b.String())
}

package tables

import "slices"

// Coverage is what one pattern of a lint list covers, by SameCoverage's rule: go's ... wildcard
// read from packages/envoy.
type Coverage struct {
	Pattern string
	// Loads says whether the pattern covers a package that go's ... wildcard loads: a directory of
	// packages/envoy's walk (TreePackages) outside any directory whose name starts with . or _ or is
	// testdata, not below an element vendor, that no ignore line of packages/envoy/go.mod matches,
	// and that holds a non-test .go file that build.Default.MatchFile accepts.
	Loads bool
	// Lints says whether it covers a package that the lint must load, of those SameCoverage
	// compares: one that holds a non-test file that a module claims, or that lies under
	// ./internal/dispatch/... or ./cmd/dispatch/....
	Lints bool
}

// CoverageOf reads the module notes and the tree in the repository at root and returns, for each
// pattern of a list, from packages/envoy and in the list's order, what it covers. A pattern whose
// root is absent, or holds no package that go's ... wildcard loads, loads nothing. It runs no go
// list.
func CoverageOf(root string, patterns []string) ([]Coverage, error) {
	set, tree, err := readLintTree(root)
	if err != nil {
		return nil, err
	}
	targets, err := set.lintTargets(tree)
	if err != nil {
		return nil, err
	}
	walked, err := set.TreePackages()
	if err != nil {
		return nil, err
	}
	var loaded []string
	for _, pkg := range walked {
		if tree.loads(pkg) {
			loaded = append(loaded, pkg.Dir)
		}
	}
	coverage := make([]Coverage, 0, len(patterns))
	for _, pattern := range patterns {
		match := matchers([]string{pattern})
		covers := func(dir string) bool { rel, _ := EnvoyRel(dir); return covered(match, rel) }
		coverage = append(coverage, Coverage{Pattern: pattern, Loads: slices.ContainsFunc(loaded, covers), Lints: slices.ContainsFunc(targets, covers)})
	}
	return coverage, nil
}

// LoadingPatterns reads the module notes and the tree in the repository at root and returns, in the
// list's order, each pattern of patterns that covers a package that go's ... wildcard loads
// (Coverage.Loads): a list for go list or the lint, with no pattern that would give an error
// package or a warning. It runs no go list.
func LoadingPatterns(root string, patterns []string) ([]string, error) {
	coverage, err := CoverageOf(root, patterns)
	if err != nil {
		return nil, err
	}
	var loading []string
	for _, pattern := range coverage {
		if pattern.Loads {
			loading = append(loading, pattern.Pattern)
		}
	}
	return loading, nil
}

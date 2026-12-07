package main

import (
	"fmt"
	"go/build"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
)

// This file reads a rule as depguard v2.2.1 does (settings.go: fileMatch, strInPrefixList and
// importAllowed), the version that golangci-lint at GolangciVersion requires, so that the command
// can say which rules refuse an import in a file without running the lint.

// depguardMessage is depguard's finding for an import that a rule refuses. depguard appends
// ": <desc>" where the matched deny entry has a desc; write gives none.
func depguardMessage(importPath, rule string) string {
	return fmt.Sprintf("import '%s' is not allowed from list '%s'", importPath, rule)
}

// depguardFiles are depguard's names for sets of files, as it expands them.
var depguardFiles = map[string]string{"$all": "**/*.go", "$test": "**/*_test.go"}

// gostd is depguard's name for the standard library in a list.
const gostd = "$gostd"

// compiledRule is one rule as depguard reads it.
type compiledRule struct {
	name            string
	listMode        string
	files, negFiles []*regexp.Regexp
	allow, deny     []string // sorted, with $gostd expanded
}

func compileRule(r rule) (compiledRule, error) {
	c := compiledRule{name: r.Name, listMode: r.ListMode}
	for _, entry := range r.Files {
		negated := strings.HasPrefix(entry, "!")
		entry = strings.TrimPrefix(entry, "!")
		if expanded, ok := depguardFiles[entry]; ok {
			entry = expanded
		}
		re, err := globRegexp(entry)
		if err != nil {
			return compiledRule{}, fmt.Errorf("rule %s: %w", r.Name, err)
		}
		if negated {
			c.negFiles = append(c.negFiles, re)
		} else {
			c.files = append(c.files, re)
		}
	}
	var err error
	if c.allow, err = expandList(r.Allow); err != nil {
		return compiledRule{}, err
	}
	if c.deny, err = expandList(r.Deny); err != nil {
		return compiledRule{}, err
	}
	return c, nil
}

// expandList expands $gostd and sorts the list, as depguard does before it matches an import.
func expandList(list []string) ([]string, error) {
	var expanded []string
	for _, entry := range list {
		if entry != gostd {
			expanded = append(expanded, entry)
			continue
		}
		tops, err := stdTops()
		if err != nil {
			return nil, err
		}
		expanded = append(expanded, tops...)
	}
	slices.Sort(expanded)
	return expanded, nil
}

// stdTops returns the names of the top directories of GOROOT/src: each package of the standard
// library starts with one, so each is a prefix entry that $gostd's expansion holds or implies.
var stdTops = sync.OnceValues(func() ([]string, error) {
	src := filepath.Join(build.Default.GOROOT, "src")
	entries, err := os.ReadDir(src)
	if err != nil {
		return nil, fmt.Errorf("read the standard library for %s: %w", gostd, err)
	}
	var tops []string
	for _, entry := range entries {
		if entry.IsDir() && entry.Name() != "testdata" {
			tops = append(tops, entry.Name())
		}
	}
	return tops, nil
})

// matchesFile is depguard's fileMatch: a rule with no positive files entry matches every file
// that no ! entry matches. name is the file's absolute path.
func (c compiledRule) matchesFile(name string) bool {
	inAllowed := len(c.files) == 0 || slices.ContainsFunc(c.files, func(re *regexp.Regexp) bool { return re.MatchString(name) })
	inDenied := slices.ContainsFunc(c.negFiles, func(re *regexp.Regexp) bool { return re.MatchString(name) })
	return inAllowed && !inDenied
}

// allows is depguard's importAllowed for the rule's list mode: lax refuses an import that a deny
// entry matches unless an allow entry longer than it matches too; strict refuses one that no allow
// entry matches, so every import where the allow list is empty, and one that a deny entry matches
// unless the allow entry is longer; and original refuses one that a deny entry matches, and, where
// the allow list holds an entry, one that no allow entry matches.
func (c compiledRule) allows(imp string) bool {
	inAllowed, allowIdx := inPrefixList(imp, c.allow)
	inDenied, denyIdx := inPrefixList(imp, c.deny)
	longerAllow := inAllowed && inDenied && len(c.allow[allowIdx]) > len(c.deny[denyIdx])
	switch c.listMode {
	case "lax":
		return !inDenied || longerAllow
	case "strict":
		return inAllowed && (!inDenied || longerAllow)
	default:
		return (len(c.allow) == 0 || inAllowed) && !inDenied
	}
}

// refuses says whether the rule refuses an import of imp in the file named name, a
// repository-relative path; depguard reads a file's absolute path, which the rules' files entries
// match from their leading **/.
func (c compiledRule) refuses(name, imp string) bool {
	return c.matchesFile("/"+name) && !c.allows(imp)
}

// inPrefixList is depguard's strInPrefixList: only the greatest entry at or below str, by sorted
// order, decides. An entry that ends in $ matches str exactly; an entry with no . and no /, a top
// directory of the standard library as $gostd expands, matches no str that holds a dot, as no
// package of the standard library does; any other matches as a prefix.
func inPrefixList(str string, list []string) (bool, int) {
	idx := sort.Search(len(list), func(i int) bool { return strings.TrimRight(list[i], "$") > str }) - 1
	if idx < 0 {
		return false, idx
	}
	entry := list[idx]
	if exact, ok := strings.CutSuffix(entry, "$"); ok {
		return str == exact, idx
	}
	if !strings.ContainsAny(entry, "./") && strings.ContainsRune(str, '.') {
		return false, idx
	}
	return strings.HasPrefix(str, entry), idx
}

// globRegexp compiles a files entry, a gobwas glob with / as its separator as depguard compiles
// it, to an anchored regular expression: ** matches any text, * and ? any text and any one
// character within one path element, [...] a class, and \ escapes the next character. It refuses
// an alternation ({a,b}): gobwas glob v0.2.3 matches no file for some of them (**/a/{**/,}*.go
// matches neither /r/a/b.go nor /r/a/c/b.go), so write writes none and this reader reads none.
func globRegexp(glob string) (*regexp.Regexp, error) {
	var b strings.Builder
	b.WriteString("^")
	runes := []rune(glob)
	for i := 0; i < len(runes); i++ {
		switch r := runes[i]; {
		case r == '\\':
			if i++; i == len(runes) {
				return nil, fmt.Errorf("the glob %q ends in \\", glob)
			}
			b.WriteString(regexp.QuoteMeta(string(runes[i])))
		case r == '*' && i+1 < len(runes) && runes[i+1] == '*':
			b.WriteString(".*")
			i++
		case r == '*':
			b.WriteString("[^/]*")
		case r == '?':
			b.WriteString("[^/]")
		case r == '{' || r == '}':
			return nil, fmt.Errorf("the glob %q holds an alternation, which gobwas glob v0.2.3 does not always match: **/a/{**/,}*.go matches no file", glob)
		case r == '[':
			end := slices.Index(runes[i+1:], ']')
			if end < 0 {
				return nil, fmt.Errorf("the glob %q opens a class it does not close", glob)
			}
			class := runes[i+1 : i+1+end]
			b.WriteString("[")
			if len(class) > 0 && class[0] == '!' {
				b.WriteString("^")
				class = class[1:]
			}
			for _, c := range class {
				if c == '-' {
					b.WriteRune(c)
				} else {
					b.WriteString(regexp.QuoteMeta(string(c)))
				}
			}
			b.WriteString("]")
			i += end + 1
		default:
			b.WriteString(regexp.QuoteMeta(string(r)))
		}
	}
	b.WriteString("$")
	return regexp.Compile(b.String())
}

// escapeGlob writes name so that a files entry matches it literally.
func escapeGlob(name string) string {
	var b strings.Builder
	for _, r := range name {
		if strings.ContainsRune(`{}[]*?\`, r) {
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	return b.String()
}

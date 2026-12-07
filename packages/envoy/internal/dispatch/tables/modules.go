// Package tables reads the architecture notes that claim Dispatch's Go code, holds the module
// order and gives the lint's package patterns.
package tables

import (
	"errors"
	"fmt"
	"io/fs"
	"math"
	"path"
	"strings"

	"github.com/sjawhar/envoy/internal/dispatch/architecture/notes"
)

// ArchitectureDir is the directory of the architecture notes, from the repository's root.
const ArchitectureDir = ".dispatch/architecture"

// EnvoyTree is the Go module packages/envoy, from the repository's root.
const EnvoyTree = "packages/envoy"

// PackageDir is this package's directory, from the repository's root.
const PackageDir = dispatchDir + "/tables"

// LintPackagesFile is the committed list of lint package patterns in PackageDir.
const LintPackagesFile = "lint-packages.txt"

// Set contains the Dispatch modules in note ID order and their path claims.
type Set struct {
	Modules []Module

	repo      fs.FS
	claims    []claim
	notePaths map[string][]string // Every note's paths, as it lists them, by note id.
}

// Module is a note directly under dispatch-server. Paths includes its descendants' claims;
// DependsOn contains the note IDs from the module note, including any outside Dispatch.
type Module struct {
	ID        string
	Paths     []string
	DependsOn []string
}

type claimKind uint8

// A claim whose last element ends in .go is a file claim: literal where the file exists, a glob of *
// and ? where it does not, and a literal claim of an absent file where it does not and holds {, }, [,
// ] or \. A claim of an existing file of another kind (SQL, a web file) is a file claim of the
// architecture note only: no Go rule and no lint pattern reads it. Every other claim is a directory
// claim, with or without its directory.
const (
	directoryClaim claimKind = iota
	fileClaim
	globClaim
	absentFileClaim
)

type claim struct {
	path   string
	note   string
	module string
	kind   claimKind
	depth  int
	exists bool // A directory claim's directory exists.
}

func readArchitectureNotes(repo fs.FS) (notes.Model, error) {
	dir, err := fs.Sub(repo, ArchitectureDir)
	if err != nil {
		return notes.Model{}, fmt.Errorf("%s: %w", ArchitectureDir, err)
	}
	noteSet, err := notes.ReadSet(dir, ArchitectureDir, notes.IsNote)
	if err != nil {
		return notes.Model{}, fmt.Errorf("%s: %w", ArchitectureDir, err)
	}
	model, err := notes.Parse(noteSet.Files)
	if err != nil {
		return notes.Model{}, fmt.Errorf("%s: %w", ArchitectureDir, err)
	}
	return model, nil
}

// setModules reads the modules and their claims. It returns every claim conflict and unreadable
// claim, each named with its notes, and keeps every other claim, so a reader of the set can name
// every other problem too.
func (s *Set) setModules(repo fs.FS, model notes.Model) error {
	s.repo = repo
	var problems []error
	parents := make(map[string]string, len(model.Components))
	modules := make(map[string]int)
	s.notePaths = make(map[string][]string, len(model.Components))
	for _, note := range model.Components {
		parents[note.ID] = note.Parent
		s.notePaths[note.ID] = note.Paths
		if note.Parent == "dispatch-server" {
			id, ok := strings.CutPrefix(note.ID, "dispatch-")
			if !ok || id == "" {
				problems = append(problems, fmt.Errorf("%s.md: a note under dispatch-server must be named dispatch-<module>.md", note.ID))
				continue
			}
			modules[note.ID] = len(s.Modules)
			s.Modules = append(s.Modules, Module{ID: id, DependsOn: note.DependsOn})
		}
	}

	claimedBy := make(map[string]string)
	for _, note := range model.Components {
		var module *Module
		for id := note.ID; id != ""; id = parents[id] {
			if index, ok := modules[id]; ok {
				module = &s.Modules[index]
				break
			}
		}
		if module == nil {
			continue
		}
		for _, raw := range note.Paths {
			name := path.Clean(raw)
			if previous, ok := claimedBy[name]; ok {
				if previous != note.ID {
					problems = append(problems, claimConflict(name, previous, note.ID))
				}
				continue
			}
			c, err := readClaim(repo, name, note.ID)
			if err != nil {
				problems = append(problems, err)
				continue
			}
			c.module = module.ID
			claimedBy[name] = note.ID
			module.Paths = append(module.Paths, raw)
			s.claims = append(s.claims, c)
		}
	}
	return errors.Join(problems...)
}

func readClaim(repo fs.FS, name, note string) (claim, error) {
	c := claim{path: name, note: note}
	info, err := fs.Stat(repo, name)
	switch {
	case err == nil && info.IsDir():
		c.kind, c.exists = directoryClaim, true
	case err == nil:
		c.kind = fileClaim
	case !errors.Is(err, fs.ErrNotExist):
		return claim{}, fmt.Errorf("%s.md: read claim %q: %w", note, name, err)
	case !strings.HasSuffix(name, ".go"):
		c.kind = directoryClaim
	case strings.ContainsAny(name, `{}[]\`):
		c.kind = absentFileClaim
	default:
		c.kind = globClaim
	}
	if c.kind == directoryClaim && name != "." {
		c.depth = strings.Count(name, "/") + 1
	}
	return c, nil
}

// ModuleOf returns the most specific note's module, or an empty string for an unclaimed path.
// name is a file or directory path relative to the repository.
func (s *Set) ModuleOf(name string) (string, error) {
	name = path.Clean(name)
	if !fs.ValidPath(name) {
		return "", fmt.Errorf("%q is not a repository-relative path", name)
	}
	var best, tied *claim
	for i := range s.claims {
		c := &s.claims[i]
		if !c.matches(name) {
			continue
		}
		switch {
		case best == nil || c.rank() > best.rank():
			best, tied = c, nil
		case c.rank() == best.rank() && c.note != best.note:
			tied = c
		}
	}
	if tied != nil {
		return "", claimConflict(name, best.note, tied.note)
	}
	if best == nil {
		return "", nil
	}
	return best.module, nil
}

// PackageModule returns the module that holds the package in dir, a repository-relative
// directory: the module of the deepest directory claim at or above it, or "" where none is. A file
// claim decides which rule checks its file; it does not decide who holds the package.
func (s *Set) PackageModule(dir string) string {
	dir = path.Clean(dir)
	var best *claim
	for i := range s.claims {
		c := &s.claims[i]
		if c.kind == directoryClaim && c.matches(dir) && (best == nil || c.depth > best.depth) {
			best = c
		}
	}
	if best == nil {
		return ""
	}
	return best.module
}

func (c claim) matches(name string) bool {
	switch c.kind {
	case directoryClaim:
		return c.path == "." || name == c.path || strings.HasPrefix(name, c.path) && name[len(c.path)] == '/'
	case fileClaim:
		return name == c.path
	case globClaim:
		matched, _ := path.Match(c.path, name) // A glob claim holds no [ or \, so it is well formed.
		return matched
	default:
		return false // A literal claim of an absent file matches no file.
	}
}

func (c claim) rank() int {
	if c.kind == directoryClaim {
		return c.depth
	}
	return math.MaxInt // Any file or file glob beats any directory.
}

func claimConflict(name, first, second string) error {
	return fmt.Errorf("%q is claimed by both %s.md and %s.md", name, first, second)
}

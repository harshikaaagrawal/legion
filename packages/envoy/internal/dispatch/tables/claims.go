package tables

import (
	"io/fs"
	"slices"
	"strings"
)

// ClaimKind says how the reader reads one path of a note's paths (see claimKind).
type ClaimKind uint8

const (
	// DirectoryClaim claims a directory and everything below it, whether or not it exists.
	DirectoryClaim = ClaimKind(directoryClaim)
	// FileClaim names one existing file, read literally: a Go file, or a file of another kind (SQL,
	// a web file) that only the architecture note reads.
	FileClaim = ClaimKind(fileClaim)
	// GlobClaim is a .go claim that names no existing file: a glob of * and ?.
	GlobClaim = ClaimKind(globClaim)
	// AbsentFileClaim is a .go claim that names no existing file and holds {, }, [, ] or \: a literal
	// claim of an absent file, which matches no file.
	AbsentFileClaim = ClaimKind(absentFileClaim)
)

// ModuleClaim is one claim of a module: a path of its note or of a note under it.
type ModuleClaim struct {
	Module string
	Note   string
	// Path is the claim's repository-relative path, cleaned.
	Path string
	Kind ClaimKind
}

// ReadModules reads the module notes of the repository and their claims. It fails, naming each, on
// a note it cannot read and on two notes that claim one path.
func ReadModules(repo fs.FS) (*Set, error) {
	model, err := readArchitectureNotes(repo)
	if err != nil {
		return nil, err
	}
	set := &Set{}
	if err := set.setModules(repo, model); err != nil {
		return nil, err
	}
	return set, nil
}

// ModuleClaims returns the modules' claims in the order of the notes: the notes by id, each note's
// paths in the order it lists them.
func (s *Set) ModuleClaims() []ModuleClaim {
	claims := make([]ModuleClaim, 0, len(s.claims))
	for _, c := range s.claims {
		claims = append(claims, ModuleClaim{Module: c.module, Note: c.note, Path: c.path, Kind: ClaimKind(c.kind)})
	}
	return claims
}

// NotePaths returns the paths of the note id as it lists them, for any note, a module's or not.
func (s *Set) NotePaths(id string) []string {
	return slices.Clone(s.notePaths[id])
}

// TreePackages walks packages/envoy whole, as Packages walks the Dispatch roots, sorted by
// directory: each directory that holds a .go file, outside testdata, stopping at a directory with a
// go.mod of its own. It runs no go list.
func (s *Set) TreePackages() ([]Package, error) {
	var pkgs []Package
	if err := walkPackages(s.repo, EnvoyTree, map[string]bool{}, &pkgs); err != nil {
		return nil, err
	}
	slices.SortFunc(pkgs, func(a, b Package) int { return strings.Compare(a.Dir, b.Dir) })
	return pkgs, nil
}

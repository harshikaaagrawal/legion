// Package manifest is a move's map: the typed tools/moves/registry/<id>/manifest.json a
// structural move ships, its parser, the enumeration of the maps a carry applies, and the path
// patterns its fields hold.
package manifest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/sjawhar/legion/tools/moves/internal/gitx"
	"github.com/sjawhar/legion/tools/moves/internal/refuse"
)

// RegistryDir holds one directory per move, named by the move's ID.
const RegistryDir = "tools/moves/registry"

// Kind is a move's operation.
type Kind string

// The three operations a map may name; Parse refuses any other.
const (
	FileRename    Kind = "file_rename"
	FileSplit     Kind = "file_split"
	GoDeclExtract Kind = "go_decl_extract"
)

// SymbolsScope is which text of a file_rename's NonGoTargets its Symbols keys may rewrite.
type SymbolsScope string

// ScopeModule scopes each Symbols key to the module of the map's sources; Parse refuses any
// other value.
const ScopeModule SymbolsScope = "module"

// Manifest is one move's map. Paths are repository-relative slash paths. Reads, Writes and
// NonGoTargets hold patterns (Match): an exact path stands for itself and everything under it.
type Manifest struct {
	// ID is <YYYYMMDDHHMMSS>-<slug>, the UTC second the move was made and a name; the registry
	// directory holding the map is named by it.
	ID   string `json:"id"`
	Kind Kind   `json:"kind"`
	// Sources and Destinations pair up: for file_rename each source path (a file, or a
	// directory and everything under it) moves to the destination at the same index.
	Sources      []string `json:"sources"`
	Destinations []string `json:"destinations"`
	// NonGoTargets selects the non-Go files whose text a file_rename rewrites: each source
	// path, each old import path and each key of Symbols, matched at path boundaries, a key of
	// a map with SymbolsScope only in text relative to the sources' module.
	NonGoTargets []string `json:"non_go_targets,omitempty"`
	// Symbols maps an old name to its new one, for references written relative to a module,
	// such as a package path in a CI legs file. Without SymbolsScope a file_rename rewrites each
	// key in every one of its NonGoTargets wherever it starts and ends at a path boundary, as it
	// rewrites a source path. With "symbols_scope": "module" it rewrites a key only in text
	// relative to the module of the sources. A .yaml or .yml file is module-keyed where one of
	// its top-level keys (the text before the first ':' of a line that starts with no space, tab,
	// '#' or line end, trimmed of spaces and of one pair of matching quotes) names a module
	// directory ("." for the root module); in a module-keyed file a key is rewritten only in the
	// section of the sources' module, and every other top-level section, whether its key names a
	// module or not, and the lines above the first top-level key are left alone; a '#' comment
	// line at column 0 ends no section and stays in the section above it. In any file, a key is
	// left alone where another module owns the match, as tools/moves/README.md, "The map", states
	// the rule.
	Symbols map[string]string `json:"symbols,omitempty"`
	// SymbolsScope is unset or "module" (ScopeModule), and set only beside Symbols. A build that
	// predates the field refuses a map holding it as an unknown field.
	SymbolsScope SymbolsScope `json:"symbols_scope,omitempty"`
	// Splitter is a file_split's command, run from the map's registry directory, and Settle the
	// rules it declares for overlaps that only touch comments or add identical entries.
	Splitter []string `json:"splitter,omitempty"`
	Settle   []string `json:"settle,omitempty"`
	// SourcePackage, DestPackage, Types, Funcs, Consts and Aliases describe a go_decl_extract.
	SourcePackage string   `json:"source_package,omitempty"`
	DestPackage   string   `json:"dest_package,omitempty"`
	Types         []string `json:"types,omitempty"`
	Funcs         []string `json:"funcs,omitempty"`
	Consts        []string `json:"consts,omitempty"`
	Aliases       bool     `json:"aliases,omitempty"`
	// Reads and Writes are what the move reads and writes: Writes is the move's whole write set,
	// which its own map test holds the move's diff to.
	Reads  []string `json:"reads,omitempty"`
	Writes []string `json:"writes"`
	// Registry is the tree of the map's registry directory in the revision Read read the map
	// from (the target, for a carry; the move's head, for apply and its map test): a file_split
	// runs its splitter from it. No JSON sets it.
	Registry string `json:"-"`
}

var idPattern = regexp.MustCompile(`^([0-9]{14})-[a-z0-9]+(?:-[a-z0-9]+)*$`)

// Parse reads one map and refuses: an unknown field, an unknown kind, an ID that is not 14 UTC
// digits naming a real second, a dash and a slug, an empty writes, an empty sources or
// destinations, a path that is empty, absolute, unclean or leaves the tree, a symbols_scope other
// than "module" or on a map with no symbols, and a file_rename whose sources and destinations
// differ in length.
func Parse(data []byte) (Manifest, error) {
	var m Manifest
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&m); err != nil {
		return Manifest{}, fmt.Errorf("the map is not the manifest schema: %w", err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return Manifest{}, errors.New("the map holds more than one JSON value")
	}
	stamp := idPattern.FindStringSubmatch(m.ID)
	if stamp == nil {
		return Manifest{}, fmt.Errorf("id %q is not <YYYYMMDDHHMMSS>-<slug>: 14 UTC digits, a dash and a lower-case slug", m.ID)
	}
	if _, err := time.Parse("20060102150405", stamp[1]); err != nil {
		return Manifest{}, fmt.Errorf("id %q: %s is no UTC second: %w", m.ID, stamp[1], err)
	}
	switch m.Kind {
	case FileRename, FileSplit, GoDeclExtract:
	default:
		return Manifest{}, fmt.Errorf("kind %q is none of %s, %s and %s", m.Kind, FileRename, FileSplit, GoDeclExtract)
	}
	if len(m.Writes) == 0 {
		return Manifest{}, errors.New("writes is empty: a move names every path it writes")
	}
	for field, paths := range map[string][]string{"sources": m.Sources, "destinations": m.Destinations} {
		if len(paths) == 0 {
			return Manifest{}, fmt.Errorf("%s is empty", field)
		}
		for _, p := range paths {
			if err := CheckPath(p); err != nil {
				return Manifest{}, fmt.Errorf("%s: %w", field, err)
			}
		}
	}
	for field, patterns := range map[string][]string{"writes": m.Writes, "reads": m.Reads, "non_go_targets": m.NonGoTargets} {
		for _, p := range patterns {
			if err := CheckPath(p); err != nil {
				return Manifest{}, fmt.Errorf("%s: %w", field, err)
			}
		}
	}
	for old, new := range m.Symbols {
		if old == "" || new == "" || old == new {
			return Manifest{}, fmt.Errorf("symbols: %q to %q is no rename: each name and its new name are non-empty and differ", old, new)
		}
	}
	switch m.SymbolsScope {
	case "", ScopeModule:
	default:
		return Manifest{}, fmt.Errorf("symbols_scope %q is not %q, the one scope a map may name", m.SymbolsScope, ScopeModule)
	}
	if m.SymbolsScope != "" && len(m.Symbols) == 0 {
		return Manifest{}, fmt.Errorf("symbols_scope %q is set on a map with no symbols: it scopes the symbols keys, so drop it or add the symbols", m.SymbolsScope)
	}
	if m.Kind == FileRename {
		if len(m.Sources) != len(m.Destinations) {
			return Manifest{}, fmt.Errorf("a file_rename pairs sources with destinations, and it has %d sources and %d destinations", len(m.Sources), len(m.Destinations))
		}
		for i, source := range m.Sources {
			if destination := m.Destinations[i]; Under(destination, source) {
				return Manifest{}, fmt.Errorf("destinations: %s is %s or under it, so the move would not be the same on a tree it already moved", refuse.Path(destination), refuse.Path(source))
			}
		}
		for field, paths := range map[string][]string{"sources": m.Sources, "destinations": m.Destinations} {
			for i, a := range paths {
				for _, b := range paths[i+1:] {
					if Under(a, b) || Under(b, a) {
						return Manifest{}, fmt.Errorf("%s: %s and %s overlap, so one path would move twice", field, refuse.Path(a), refuse.Path(b))
					}
				}
			}
		}
	}
	return m, nil
}

// Under reports whether p is dir or a path below it.
func Under(p, dir string) bool {
	return p == dir || strings.HasPrefix(p, dir+"/")
}

// CheckPath refuses a path that is not a clean repository-relative slash path: one that is empty
// or ".", absolute, unclean, or leaves the tree. Any bytes are a path's name, as git's tree holds
// them: a path need not be valid UTF-8.
func CheckPath(p string) error {
	if p == "" || p == "." || path.IsAbs(p) || path.Clean(p) != p || p == ".." || strings.HasPrefix(p, "../") {
		return fmt.Errorf("%s is not a clean repository-relative path", refuse.Path(p))
	}
	return nil
}

// Read reads and parses the map id from rev's tree, returning it with the directory that held it.
func Read(ctx context.Context, r *gitx.Repo, rev, id string) (Loaded, error) {
	dir := RegistryDir + "/" + id
	file := dir + "/manifest.json"
	data, err := r.Blob(ctx, rev+":"+file)
	if err != nil {
		return Loaded{}, &refuse.Refusal{Kind: "no-move-map", Subject: refuse.Path(file), Reason: fmt.Sprintf("%s holds no map at %s: %v", rev, refuse.Path(file), err),
			Next: "commit the map at " + refuse.Path(file) + " and run the command again"}
	}
	m, err := Parse(data)
	if err != nil {
		return Loaded{}, &refuse.Refusal{Kind: "bad-move-map", Subject: refuse.Path(file), Reason: err.Error(), Next: "fix " + refuse.Path(file) + " and run the command again"}
	}
	if m.ID != id {
		return Loaded{}, &refuse.Refusal{Kind: "bad-move-map", Subject: refuse.Path(file), Reason: fmt.Sprintf("its id is %q, and its directory names %q", m.ID, id),
			Next: "make the map's id and its directory's name one value"}
	}
	if m.Registry, err = r.Line(ctx, "rev-parse", "--verify", "--end-of-options", rev+":"+dir); err != nil {
		return Loaded{}, err
	}
	return Loaded{Manifest: m, Dir: dir}, nil
}

// Loaded is a parsed map with the repository-relative registry directory it came from. Dir is
// display and tree-edit data; callers use it instead of reconstructing a path from the map ID.
type Loaded struct {
	Manifest
	Dir string
}

// RegistryIDs lists the registry directories rev's tree holds, none where it has no registry.
func RegistryIDs(ctx context.Context, r *gitx.Repo, rev string) ([]string, error) {
	out, err := r.Run(ctx, nil, "ls-tree", "-d", "-z", "--full-name", "--name-only", rev, "--", RegistryDir+"/")
	if err != nil {
		return nil, err
	}
	var ids []string
	for name := range strings.SplitSeq(string(out), "\x00") {
		if id, ok := strings.CutPrefix(name, RegistryDir+"/"); ok && id != "" {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

// Enumerate lists the maps a carry over base..target applies: the registry directories target's
// tree holds and base's does not, each read and parsed from target (never from the branch), in
// the order target's first-parent history adds them (ordered).
func Enumerate(ctx context.Context, r *gitx.Repo, base, target string) ([]Loaded, error) {
	atTarget, err := RegistryIDs(ctx, r, target)
	if err != nil {
		return nil, err
	}
	atBase, err := RegistryIDs(ctx, r, base)
	if err != nil {
		return nil, err
	}
	var added []string
	for _, id := range atTarget {
		if !slices.Contains(atBase, id) {
			added = append(added, id)
		}
	}
	if len(added) == 0 {
		return nil, nil
	}
	order, err := ordered(ctx, r, target, base, added)
	if err != nil {
		return nil, err
	}
	var loaded []Loaded
	for _, id := range order {
		m, err := Read(ctx, r, target, id)
		if err != nil {
			return nil, err
		}
		loaded = append(loaded, m)
	}
	for _, id := range added {
		if !slices.Contains(order, id) {
			return nil, &refuse.Refusal{Kind: "unordered-move-map", Subject: refuse.Path(RegistryDir + "/" + id),
				Reason: fmt.Sprintf("%s holds this map and %s does not, but no first-parent commit of %s after %s adds it, so its order among the moves is unknown", target, base, target, base),
				Next:   "choose a target that adds this map on its first-parent history outside the base's history, then run the command again"}
		}
	}
	return loaded, nil
}

// ordered lists the maps of wanted that tip's first-parent history after stop adds, in the order
// it adds them. Where one commit adds several of them and is a merge of two parents, they keep
// the order of its second parent's first-parent history after its first parent, read the same
// way: a stacked parent's carry merge brings every map main added since the parent's base at
// once. One commit that adds several and is no such merge gives them no order, and is refused.
func ordered(ctx context.Context, r *gitx.Repo, tip, stop string, wanted []string) ([]string, error) {
	// Each first-parent commit of tip after stop with the files it adds under the registry,
	// against its first parent: "\x00<commit> <parents>\x00" then its paths, oldest first.
	out, err := r.Run(ctx, nil, "log", "--first-parent", "--diff-merges=first-parent", "--reverse", "--no-renames",
		"--diff-filter=A", "--name-only", "-z", "--format=%x00%H %P", tip, "^"+stop, "--", RegistryDir+"/")
	if err != nil {
		return nil, err
	}
	type commit struct {
		id      string
		parents []string
		adds    []string
	}
	var commits []*commit
	seen := map[string]bool{}
	for _, field := range strings.Split(string(out), "\x00") {
		field = strings.TrimLeft(field, "\n")
		if field == "" {
			continue
		}
		if !strings.Contains(field, "/") {
			words := strings.Fields(field)
			commits = append(commits, &commit{id: words[0], parents: words[1:]})
			continue
		}
		rest, ok := strings.CutPrefix(field, RegistryDir+"/")
		if !ok || len(commits) == 0 {
			continue
		}
		id, _, _ := strings.Cut(rest, "/")
		if !seen[id] && slices.Contains(wanted, id) {
			seen[id] = true
			last := commits[len(commits)-1]
			last.adds = append(last.adds, id)
		}
	}
	var order []string
	for _, c := range commits {
		switch {
		case len(c.adds) == 1:
			order = append(order, c.adds[0])
		case len(c.adds) > 1 && len(c.parents) == 2:
			inner, err := ordered(ctx, r, c.parents[1], c.parents[0], c.adds)
			if err != nil {
				return nil, err
			}
			if len(inner) != len(c.adds) {
				return nil, unordered(c.id, c.adds, "it is a merge whose second parent's first-parent history does not add each of them in its own commit")
			}
			order = append(order, inner...)
		case len(c.adds) > 1:
			return nil, unordered(c.id, c.adds, "it adds them in one commit")
		}
	}
	return order, nil
}

func unordered(commit string, ids []string, why string) error {
	return &refuse.Refusal{Kind: "unordered-move-map", Subject: RegistryDir + "/{" + refuse.Paths(ids) + "}",
		Reason: fmt.Sprintf("commit %s adds these maps together and %s, so their order among the moves is unknown", commit, why),
		Next:   "each move lands its map in a commit of its own (tools/moves/README.md, \"Make a move\"); carry onto a target whose history adds them one by one"}
}

// Match reports whether a map's pattern selects p. A pattern with no *, ? or [ is a path: it
// selects itself and everything under it. Otherwise it is matched segment by segment with
// path.Match, as git's glob pathspec matches: a leading or inner ** segment matches any number
// of segments, none included, and a trailing one matches everything under the directory before
// it, but not that directory itself.
func Match(pattern, p string) bool {
	if !strings.ContainsAny(pattern, "*?[") {
		return Under(p, pattern)
	}
	return matchSegments(strings.Split(pattern, "/"), strings.Split(p, "/"))
}

func matchSegments(pattern, p []string) bool {
	for len(pattern) > 0 {
		if pattern[0] == "**" {
			if len(pattern) == 1 {
				return len(p) > 0
			}
			for skip := 0; skip <= len(p); skip++ {
				if matchSegments(pattern[1:], p[skip:]) {
					return true
				}
			}
			return false
		}
		if len(p) == 0 {
			return false
		}
		if ok, err := path.Match(pattern[0], p[0]); err != nil || !ok {
			return false
		}
		pattern, p = pattern[1:], p[1:]
	}
	return len(p) == 0
}

// MatchAny reports whether any of patterns selects p.
func MatchAny(patterns []string, p string) bool {
	return slices.ContainsFunc(patterns, func(pattern string) bool { return Match(pattern, p) })
}

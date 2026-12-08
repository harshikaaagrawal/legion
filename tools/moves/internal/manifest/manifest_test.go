package manifest_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/legion/tools/moves/internal/gitx"
	"github.com/sjawhar/legion/tools/moves/internal/manifest"
	"github.com/sjawhar/legion/tools/moves/internal/refuse"
	"github.com/sjawhar/legion/tools/moves/internal/testrepo"
)

// A valid map of each kind parses into its fields, and each malformed map is refused.
func TestManifestSchemaAndOperations(t *testing.T) {
	valid := map[manifest.Kind]string{
		manifest.FileRename: `{"id": "20261201120000-asks", "kind": "file_rename",
			"sources": ["internal/dispatch/asks"], "destinations": ["internal/dispatch/modules/asks"],
			"non_go_targets": ["docs/**"], "symbols": {"dispatch/asks": "dispatch/modules/asks"},
			"reads": ["internal/**"], "writes": ["internal/dispatch/**", "docs/**"]}`,
		manifest.FileSplit: `{"id": "20261201120001-split-guide", "kind": "file_split",
			"sources": ["docs/guide.md"], "destinations": ["docs/guide"], "splitter": ["go", "run", "./split"],
			"settle": ["removed", "reason", "appended"], "reads": ["docs/guide.md"], "writes": ["docs/**"]}`,
		manifest.GoDeclExtract: `{"id": "20261201120002-anchors", "kind": "go_decl_extract",
			"sources": ["internal/model"], "destinations": ["wire/anchors/anchors.go"],
			"source_package": "example.com/m/internal/model", "dest_package": "example.com/m/wire/anchors",
			"types": ["Anchor"], "funcs": ["NewAnchor"], "consts": ["AnchorKind"], "aliases": true,
			"reads": ["internal/model/**"], "writes": ["internal/model/**", "wire/anchors/**"]}`,
	}
	for kind, text := range valid {
		m, err := manifest.Parse([]byte(text))
		if err != nil {
			t.Fatalf("Parse refused a valid %s map: %v", kind, err)
		}
		if m.Kind != kind || len(m.Writes) == 0 || len(m.Sources) != 1 || len(m.Destinations) != 1 {
			t.Fatalf("Parse(%s) = %+v", kind, m)
		}
	}
	rename, _ := manifest.Parse([]byte(valid[manifest.FileRename]))
	if rename.ID != "20261201120000-asks" || rename.Sources[0] != "internal/dispatch/asks" ||
		rename.Destinations[0] != "internal/dispatch/modules/asks" || rename.NonGoTargets[0] != "docs/**" ||
		rename.Symbols["dispatch/asks"] != "dispatch/modules/asks" || rename.Reads[0] != "internal/**" {
		t.Fatalf("the file_rename map's fields did not parse: %+v", rename)
	}
	extract, _ := manifest.Parse([]byte(valid[manifest.GoDeclExtract]))
	if extract.SourcePackage != "example.com/m/internal/model" || extract.DestPackage != "example.com/m/wire/anchors" ||
		extract.Types[0] != "Anchor" || extract.Funcs[0] != "NewAnchor" || extract.Consts[0] != "AnchorKind" || !extract.Aliases {
		t.Fatalf("the go_decl_extract map's fields did not parse: %+v", extract)
	}
	split, _ := manifest.Parse([]byte(valid[manifest.FileSplit]))
	if !slices.Equal(split.Splitter, []string{"go", "run", "./split"}) || !slices.Equal(split.Settle, []string{"removed", "reason", "appended"}) {
		t.Fatalf("the file_split map's fields did not parse: %+v", split)
	}

	base := `"sources": ["a"], "destinations": ["b"], "writes": ["a/**", "b/**"]`
	for _, tc := range []struct{ name, text, says string }{
		{"unknown kind", `{"id": "20261201120000-x", "kind": "dir_move", ` + base + `}`, "kind"},
		{"id of ten digits", `{"id": "2026120112-bad", "kind": "file_rename", ` + base + `}`, "id"},
		{"id that is no UTC time", `{"id": "20261341120000-bad", "kind": "file_rename", ` + base + `}`, "id"},
		{"id with no slug", `{"id": "20261201120000", "kind": "file_rename", ` + base + `}`, "id"},
		{"empty writes", `{"id": "20261201120000-x", "kind": "file_rename", "sources": ["a"], "destinations": ["b"], "writes": []}`, "writes"},
		{"no writes", `{"id": "20261201120000-x", "kind": "file_rename", "sources": ["a"], "destinations": ["b"]}`, "writes"},
		{"empty sources", `{"id": "20261201120000-x", "kind": "file_rename", "sources": [], "destinations": ["b"], "writes": ["b/**"]}`, "sources"},
		{"empty destination path", `{"id": "20261201120000-x", "kind": "file_rename", "sources": ["a"], "destinations": [""], "writes": ["a/**"]}`, "destinations"},
		{"two sources and one destination", `{"id": "20261201120000-x", "kind": "file_rename", "sources": ["a", "c"], "destinations": ["b"], "writes": ["a/**"]}`, "destinations"},
		{"a path out of the tree", `{"id": "20261201120000-x", "kind": "file_rename", "sources": ["../a"], "destinations": ["b"], "writes": ["b/**"]}`, "sources"},
		{"an unknown field", `{"id": "20261201120000-x", "kind": "file_rename", "generated": ["x"], ` + base + `}`, "generated"},
		{"overlapping sources", `{"id": "20261201120000-x", "kind": "file_rename", "sources": ["a", "a/b"], "destinations": ["c", "d"], "writes": ["a", "c", "d"]}`, "overlap"},
		{"a destination under its source", `{"id": "20261201120000-x", "kind": "file_rename", "sources": ["a"], "destinations": ["a/b"], "writes": ["a"]}`, "under"},
		{"an empty symbol", `{"id": "20261201120000-x", "kind": "file_rename", "symbols": {"": "x"}, ` + base + `}`, "symbols"},
		{"an unknown symbols_scope", `{"id": "20261201120000-x", "kind": "file_rename", "symbols": {"a": "b"}, "symbols_scope": "repository", ` + base + `}`, `symbols_scope "repository" is not`},
		{"a symbols_scope with no symbols", `{"id": "20261201120000-x", "kind": "file_rename", "symbols_scope": "module", ` + base + `}`, "no symbols"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, err := manifest.Parse([]byte(tc.text))
			if err == nil {
				t.Fatalf("Parse accepted %s: %+v", tc.name, m)
			}
			if !strings.Contains(err.Error(), tc.says) {
				t.Fatalf("Parse refused %s with %q, which does not name %q", tc.name, err, tc.says)
			}
		})
	}
}

func mapJSON(id string, destination string) string {
	return `{"id": "` + id + `", "kind": "file_rename", "sources": ["src"], "destinations": ["` + destination + `"], "writes": ["src/**", "` + destination + `/**"]}`
}

func registry(id string) string { return manifest.RegistryDir + "/" + id + "/manifest.json" }

// Read returns the map together with the repository-relative directory that held it, so callers
// can preserve that exact tree directory without rebuilding a path from the map ID.
func TestReadReturnsLoadedMapAndDirectory(t *testing.T) {
	testrepo.Isolate(t)
	ctx := context.Background()
	id := "20261201120000-read"
	dir := testrepo.Init(t, map[string]string{
		"src/a.txt":  "a\n",
		registry(id): mapJSON(id, "dst"),
	})
	r, err := gitx.Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	head := testrepo.Git(t, dir, "rev-parse", "HEAD")

	loaded, err := manifest.Read(ctx, r, head, id)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.ID != id || loaded.Dir != manifest.RegistryDir+"/"+id || loaded.Registry == "" {
		t.Fatalf("Read = map %q at %q with registry %q; want map %q, directory %q and its tree", loaded.ID, loaded.Dir, loaded.Registry, id, manifest.RegistryDir+"/"+id)
	}
}

// A missing map reports the Git object that was read without presenting its repository path raw.
func TestReadMissingMapKeepsGitDiagnosticSafe(t *testing.T) {
	testrepo.Isolate(t)
	ctx := context.Background()
	dir := testrepo.Init(t, map[string]string{"src/a.txt": "a\n"})
	r, err := gitx.Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	head := testrepo.Git(t, dir, "rev-parse", "HEAD")
	id := "ordinary map café"
	file := registry(id)

	_, err = manifest.Read(ctx, r, head, id)
	var refusal *refuse.Refusal
	if !errors.As(err, &refusal) || refusal.Kind != "no-move-map" {
		t.Fatalf("Read missing map = %v, want no-move-map refusal", err)
	}
	var output strings.Builder
	if code := refuse.Print(&output, err); code != 1 {
		t.Fatalf("Print missing map returned %d, want 1", code)
	}
	diagnostic := output.String()
	if strings.Contains(diagnostic, file) {
		t.Fatalf("missing-map diagnostic contains raw path %q: %q", file, diagnostic)
	}
	if object := refuse.Path(head + ":" + file); !strings.Contains(diagnostic, object) {
		t.Fatalf("missing-map diagnostic does not identify Git object argument %q: %q", object, diagnostic)
	}
}

// The maps a carry applies are the registry directories the target holds and the base does not,
// read from the target, in the order the target's first-parent history added them: a map a
// backdated branch added in a merge comes after the one main took first, a map only the branch
// holds is not listed, and the branch's copy of a map never replaces the target's.
func TestManifestEnumerationFromTargetHistory(t *testing.T) {
	testrepo.Isolate(t)
	ctx := context.Background()
	dir := testrepo.Init(t, map[string]string{"src/a.txt": "a\n", registry("20261201100000-old"): mapJSON("20261201100000-old", "old")})
	base := testrepo.Git(t, dir, "rev-parse", "HEAD")

	// A backdated side branch: its map has the earlier ID and its commit the earlier author date.
	testrepo.Git(t, dir, "checkout", "-q", "-b", "side", base)
	testrepo.Write(t, dir, map[string]string{registry("20261201120000-a"): mapJSON("20261201120000-a", "dst-a")})
	testrepo.Git(t, dir, "add", "-A")
	testrepo.Git(t, dir, "commit", "-q", "--date=2026-12-01T12:00:00Z", "-m", "map a")
	side := testrepo.Git(t, dir, "rev-parse", "HEAD")

	testrepo.Git(t, dir, "checkout", "-q", "main")
	testrepo.Commit(t, dir, map[string]string{registry("20261201130000-b"): mapJSON("20261201130000-b", "dst-b")}, nil, "map b")
	testrepo.Git(t, dir, "merge", "-q", "--no-ff", "-m", "merge the backdated branch", side)
	target := testrepo.Git(t, dir, "rev-parse", "HEAD")

	// The branch: a map of its own, and its own copy of map b naming another destination.
	testrepo.Git(t, dir, "checkout", "-q", "-b", "branch", base)
	testrepo.Commit(t, dir, map[string]string{
		registry("20261201140000-h"): mapJSON("20261201140000-h", "dst-h"),
		registry("20261201130000-b"): mapJSON("20261201130000-b", "branch-b"),
	}, nil, "the branch's maps")

	r, err := gitx.Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := manifest.Enumerate(ctx, r, base, target)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, l := range loaded {
		ids = append(ids, l.ID)
	}
	if !slices.Equal(ids, []string{"20261201130000-b", "20261201120000-a"}) {
		t.Fatalf("Enumerate listed %v, want [20261201130000-b 20261201120000-a]: the target's first-parent order, no base map, no branch map", ids)
	}
	if loaded[0].Destinations[0] != "dst-b" {
		t.Fatalf("map b was read from the branch: destinations %v, want the target's [dst-b]", loaded[0].Destinations)
	}
	if loaded[0].Dir != manifest.RegistryDir+"/20261201130000-b" {
		t.Fatalf("map b: dir %s, want %s/20261201130000-b", loaded[0].Dir, manifest.RegistryDir)
	}
	if want := testrepo.Git(t, dir, "rev-parse", target+":"+manifest.RegistryDir+"/20261201130000-b"); loaded[0].Registry != want {
		t.Fatalf("map b's Registry is %q, want the target's registry directory tree %s", loaded[0].Registry, want)
	}
	none, err := manifest.Enumerate(ctx, r, target, target)
	if err != nil || len(none) != 0 {
		t.Fatalf("Enumerate(target, target) = %v, %v; want nothing", none, err)
	}

	// A stacked parent's carried head: one merge [the parent, main] brings both maps at once,
	// and the child carries over the parent's old head. The two maps keep main's order, map b
	// then map a, though one first-parent commit adds both and map a's ID sorts first.
	testrepo.Git(t, dir, "checkout", "-q", "-b", "parent", base)
	parentOld := testrepo.Commit(t, dir, map[string]string{"p.txt": "p\n"}, nil, "parent work")
	testrepo.Git(t, dir, "merge", "-q", "--no-ff", "-m", "the parent carries main", target)
	parentNew := testrepo.Git(t, dir, "rev-parse", "HEAD")
	stacked, err := manifest.Enumerate(ctx, r, parentOld, parentNew)
	if err != nil {
		t.Fatal(err)
	}
	ids = nil
	for _, l := range stacked {
		ids = append(ids, l.ID)
	}
	if !slices.Equal(ids, []string{"20261201130000-b", "20261201120000-a"}) {
		t.Fatalf("over the parent's carried head Enumerate listed %v, want main's order [20261201130000-b 20261201120000-a]", ids)
	}

	// One commit that is no merge and adds two maps gives no order between them: refused.
	testrepo.Git(t, dir, "checkout", "-q", "-b", "both", base)
	both := testrepo.Commit(t, dir, map[string]string{
		registry("20261201150000-café"): mapJSON("20261201150000-café", "dst-c"),
		registry("20261201160000-d"):    mapJSON("20261201160000-d", "dst-d"),
	}, nil, "two maps in one commit")
	_, err = manifest.Enumerate(ctx, r, base, both)
	var refusal *refuse.Refusal
	if !errors.As(err, &refusal) || refusal.Kind != "unordered-move-map" || !strings.Contains(refusal.Reason, both) {
		t.Fatalf("Enumerate over one commit adding two maps = %v, want an unordered-move-map refusal naming %s", err, both)
	}
	wantSubject := manifest.RegistryDir + `/{"20261201150000-caf\u00e9", "20261201160000-d"}`
	if refusal.Subject != wantSubject {
		t.Fatalf("unordered-move-map subject = %q, want %q", refusal.Subject, wantSubject)
	}
}

// Match takes an exact path as itself and everything under it, and a glob segment by segment,
// with ** for any number of segments.
func TestMatch(t *testing.T) {
	for _, tc := range []struct {
		pattern, path string
		want          bool
	}{
		{"internal/dispatch/asks", "internal/dispatch/asks", true},
		{"internal/dispatch/asks", "internal/dispatch/asks/a.go", true},
		{"internal/dispatch/asks", "internal/dispatch/askstats/a.go", false},
		{"docs/**", "docs/a/b.md", true},
		{"docs/**", "docs", false},
		{"**/*.md", "README.md", true},
		{"**/*.md", "a/b/c.md", true},
		{"*.md", "a/b.md", false},
		{".github/workflows/*.yaml", ".github/workflows/ci.yaml", true},
		{"a/**/z.txt", "a/z.txt", true},
		{"a/**/z.txt", "a/b/c/z.txt", true},
	} {
		if got := manifest.Match(tc.pattern, tc.path); got != tc.want {
			t.Errorf("Match(%q, %q) = %v, want %v", tc.pattern, tc.path, got, tc.want)
		}
	}
}

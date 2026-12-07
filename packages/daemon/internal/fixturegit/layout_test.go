package fixturegit

import (
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

// Changes answers a removal, a change of content, a change of kind and a creation alike, each
// naming the entry's path under the directory, and nothing for two equal snapshots: it is the
// verdict of every row that redirects a path outside a repository, and one that missed a kind of
// change would pass the row it should fail.
func TestChangesNamesEachRemovalChangeAndCreation(t *testing.T) {
	t.Parallel()
	before := map[string]Entry{
		".":    {Kind: fs.ModeDir},
		"kept": {Content: "same\n"},
		"gone": {Content: "ref\n"},
		"edit": {Content: "old\n"},
		"link": {Kind: fs.ModeSymlink, Content: "a"},
		"kind": {Content: "file\n"},
	}
	after := map[string]Entry{
		".":     {Kind: fs.ModeDir},
		"kept":  {Content: "same\n"},
		"edit":  {Content: "new\n"},
		"link":  {Kind: fs.ModeSymlink, Content: "b"},
		"kind":  {Kind: fs.ModeDir},
		"added": {Content: "x\n"},
	}
	got := Changes("/o", before, after)
	want := []string{
		`changed /o/edit from a file holding "old\n" to a file holding "new\n"`,
		`removed /o/gone, a file holding "ref\n"`,
		`changed /o/kind from a file holding "file\n" to a directory`,
		`changed /o/link from a symlink to "a" to a symlink to "b"`,
		`created /o/added, a file holding "x\n"`,
	}
	if !slices.Equal(got, want) {
		t.Fatalf("Changes =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if got := Changes("/o", before, before); got != nil {
		t.Fatalf("Changes of a snapshot and itself = %q, want none", got)
	}
}

// Each redirect leaves what it says at its path in a real git directory, and a place outside that
// holds what git would read through it and the decoys: a directory link names the directory the
// repository's own moved to, or a new one; a file link names the file the repository's own moved
// to, or a new one holding the loose commit; a fifo takes the file's place, the file moved beside
// the decoys; a commondir names a copy of the git directory below the place's top, with no decoy
// at its own top; the reftable configuration has the configuration name the reftable store and
// reftable link to a directory of real tables, more than one, so a pack has a stack to compact;
// config.worktree's link and fifo each come with the configuration that has git read it; an
// include names a fifo outside; an alternate names a copy of the objects outside, its
// info/alternates or its multi-pack-index a fifo; and a held lock is a file this process holds
// open beside the file it locks, with the configuration's timeout for it -1. The repository's
// objects are split (SplitObjects), so the loose-object directory and the loose object are the
// loose commit's and the pack index and the multi-pack-index are files git wrote.
func TestPlantLeavesEachRedirect(t *testing.T) {
	t.Parallel()
	repository := filepath.Join(t.TempDir(), "repository")
	run := Isolated(t, t.TempDir())
	run.Run(filepath.Dir(repository), InitWorkTree(repository, "main")...)
	run.Run(repository, "git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "--quiet", "--allow-empty", "-m", "base")
	base := run.Run(repository, "git", "rev-parse", "HEAD")
	run.Run(repository, "git", "update-ref", "refs/jj/keep/k0", base)
	template := filepath.Join(repository, ".git")
	objects := SplitObjects(run, template, base)
	run.Run(repository, "git", "update-ref", "refs/jj/keep/l0", objects.Loose)
	outside := Outside{Objects: objects, Tables: ReftableTables(t)}
	// pathNamed is the entry of GitLayout named name, failing the row where there is none.
	pathNamed := func(t *testing.T, name string) GitPath {
		t.Helper()
		for _, path := range GitLayout {
			if path.Name == name {
				return path
			}
		}
		t.Fatalf("GitLayout holds no %s", name)
		return GitPath{}
	}
	// file is the content of the regular file at path, failing the row for anything else.
	file := func(t *testing.T, path string) string {
		t.Helper()
		if info, err := os.Lstat(path); err != nil || !info.Mode().IsRegular() {
			t.Fatalf("%s is no regular file (%v, %v)", path, info, err)
		}
		content, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return string(content)
	}
	// linksTo fails the row unless path is a symlink naming named.
	linksTo := func(t *testing.T, path, named string) {
		t.Helper()
		if got, err := os.Readlink(path); err != nil || got != named {
			t.Fatalf("%s names %q (%v), want a symlink to %s", path, got, err, named)
		}
	}
	// fifo fails the row unless path is a fifo.
	fifo := func(t *testing.T, path string) {
		t.Helper()
		if info, err := os.Lstat(path); err != nil || info.Mode()&fs.ModeNamedPipe == 0 {
			t.Fatalf("%s is no fifo (%v, %v)", path, info, err)
		}
	}
	// configEnds fails the row unless the configuration of gitDir ends with lines.
	configEnds := func(t *testing.T, gitDir, lines string) {
		t.Helper()
		if got := file(t, filepath.Join(gitDir, "config")); !strings.HasSuffix(got, lines) {
			t.Fatalf("the configuration holds %q, want it to end with %q", got, lines)
		}
	}
	// heldOpen fails the row unless the regular file at path is there and, on Linux, which alone
	// lists a process's descriptors in /proc/self/fd, one of this process's descriptors is open on
	// it.
	heldOpen := func(t *testing.T, path string) {
		t.Helper()
		file(t, path)
		if runtime.GOOS != "linux" {
			return
		}
		want, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		fds, err := os.ReadDir("/proc/self/fd")
		if err != nil {
			t.Fatal(err)
		}
		for _, fd := range fds {
			if info, err := os.Stat(filepath.Join("/proc/self/fd", fd.Name())); err == nil && os.SameFile(info, want) {
				return
			}
		}
		t.Fatalf("no descriptor of the test's process is open on %s", path)
	}
	for _, row := range []struct {
		name     string
		redirect Redirect
		check    func(t *testing.T, gitDir string, planted Planted)
	}{
		{"refs/jj/keep", LinkToDirectory, func(t *testing.T, gitDir string, planted Planted) {
			linksTo(t, planted.Path, planted.Outside)
			if got := file(t, filepath.Join(planted.Outside, "k0")); got != base+"\n" {
				t.Fatalf("the moved keep ref holds %q", got)
			}
		}},
		{"modules", LinkToDirectory, func(t *testing.T, gitDir string, planted Planted) {
			linksTo(t, planted.Path, planted.Outside)
		}},
		{looseObjects, LinkToDirectory, func(t *testing.T, gitDir string, planted Planted) {
			if want := filepath.Join(gitDir, "objects", objects.Loose[:2]); planted.Path != want {
				t.Fatalf("the loose-object directory is %s, want %s", planted.Path, want)
			}
			if _, err := os.Lstat(filepath.Join(planted.Outside, objects.Loose[2:])); err != nil {
				t.Fatalf("the moved directory holds no object of the loose commit: %v", err)
			}
		}},
		{looseObject, FIFOInPlace, func(t *testing.T, gitDir string, planted Planted) {
			if want := filepath.Join(gitDir, "objects", objects.Loose[:2], objects.Loose[2:]); planted.Path != want {
				t.Fatalf("the loose object is %s, want %s", planted.Path, want)
			}
			fifo(t, planted.Path)
			if got := file(t, filepath.Join(planted.Outside, "target")); got == "" {
				t.Fatal("the moved loose object is empty")
			}
		}},
		{packIndex, LinkToFile, func(t *testing.T, gitDir string, planted Planted) {
			if want := filepath.Join(gitDir, "objects", "pack", "pack-"+objects.Pack+".idx"); planted.Path != want {
				t.Fatalf("the pack index is %s, want %s", planted.Path, want)
			}
			linksTo(t, planted.Path, filepath.Join(planted.Outside, "target"))
			// A version 2 pack index begins with its signature, "\377tOc" (gitformat-pack).
			if got := file(t, filepath.Join(planted.Outside, "target")); !strings.HasPrefix(got, "\377tOc") {
				t.Fatalf("the moved pack index begins %q, want a pack index", got[:min(len(got), 8)])
			}
		}},
		{"objects/pack/multi-pack-index", FIFOInPlace, func(t *testing.T, gitDir string, planted Planted) {
			fifo(t, planted.Path)
			// A multi-pack-index begins with its signature, "MIDX" (gitformat-pack).
			if got := file(t, filepath.Join(planted.Outside, "target")); !strings.HasPrefix(got, "MIDX") {
				t.Fatalf("the moved multi-pack-index begins %q, want a multi-pack-index", got[:min(len(got), 8)])
			}
		}},
		{"HEAD", LinkToFile, func(t *testing.T, gitDir string, planted Planted) {
			linksTo(t, planted.Path, filepath.Join(planted.Outside, "target"))
			if got := file(t, filepath.Join(planted.Outside, "target")); got != "ref: refs/heads/main\n" {
				t.Fatalf("the moved HEAD holds %q", got)
			}
		}},
		{"shallow", LinkToFile, func(t *testing.T, gitDir string, planted Planted) {
			if got := file(t, filepath.Join(planted.Outside, "target")); got != objects.Loose+"\n" {
				t.Fatalf("the file a link to a missing path names holds %q, want the loose commit", got)
			}
		}},
		{"config", FIFOInPlace, func(t *testing.T, gitDir string, planted Planted) {
			fifo(t, planted.Path)
			if got := file(t, filepath.Join(planted.Outside, "target")); !strings.Contains(got, "[core]") {
				t.Fatalf("the moved config holds %q", got)
			}
		}},
		{"config", IncludeFIFO, func(t *testing.T, gitDir string, planted Planted) {
			if want := filepath.Join(planted.Outside, "included"); planted.FIFO != want {
				t.Fatalf("the include's fifo is %s, want %s", planted.FIFO, want)
			}
			fifo(t, planted.FIFO)
			configEnds(t, gitDir, "[include]\n\tpath = \""+planted.FIFO+"\"\n")
		}},
		{"config.worktree", LinkToFile, func(t *testing.T, gitDir string, planted Planted) {
			linksTo(t, planted.Path, filepath.Join(planted.Outside, "target"))
			configEnds(t, gitDir, worktreeConfig)
		}},
		{"config.worktree", FIFOInPlace, func(t *testing.T, gitDir string, planted Planted) {
			fifo(t, planted.Path)
			configEnds(t, gitDir, worktreeConfig)
		}},
		{"objects/info/alternates", AlternateAlternatesFIFO, func(t *testing.T, gitDir string, planted Planted) {
			copied := filepath.Join(planted.Outside, "objects")
			if got := file(t, planted.Path); got != copied+"\n" {
				t.Fatalf("the alternates hold %q, want %s", got, copied)
			}
			if want := filepath.Join(copied, "info", "alternates"); planted.FIFO != want {
				t.Fatalf("the alternate's fifo is %s, want %s", planted.FIFO, want)
			}
			fifo(t, planted.FIFO)
			file(t, filepath.Join(copied, objects.Loose[:2], objects.Loose[2:]))
		}},
		{"objects/info/alternates", AlternateMultiPackIndexFIFO, func(t *testing.T, gitDir string, planted Planted) {
			copied := filepath.Join(planted.Outside, "objects")
			if got := file(t, planted.Path); got != copied+"\n" {
				t.Fatalf("the alternates hold %q, want %s", got, copied)
			}
			if want := filepath.Join(copied, "pack", "multi-pack-index"); planted.FIFO != want {
				t.Fatalf("the alternate's fifo is %s, want %s", planted.FIFO, want)
			}
			fifo(t, planted.FIFO)
			file(t, filepath.Join(copied, "pack", "pack-"+objects.Pack+".idx"))
		}},
		{"packed-refs", PackedRefsLockHeld, func(t *testing.T, gitDir string, planted Planted) {
			if want := filepath.Join(gitDir, "packed-refs.lock"); planted.Path != want {
				t.Fatalf("the held lock is %s, want %s", planted.Path, want)
			}
			heldOpen(t, planted.Path)
			configEnds(t, gitDir, "[core]\n\tpackedRefsTimeout = -1\n")
		}},
		{"refs/jj/keep/k0", RefLockHeld, func(t *testing.T, gitDir string, planted Planted) {
			if want := filepath.Join(gitDir, "refs", "jj", "keep", "k0.lock"); planted.Path != want {
				t.Fatalf("the held lock is %s, want %s", planted.Path, want)
			}
			heldOpen(t, planted.Path)
			configEnds(t, gitDir, "[core]\n\tfilesRefLockTimeout = -1\n")
		}},
		{"commondir", CommonDirFile, func(t *testing.T, gitDir string, planted Planted) {
			common := filepath.Join(planted.Outside, "common")
			if got := file(t, planted.Path); got != common+"\n" {
				t.Fatalf("the commondir holds %q, want %s", got, common)
			}
			if got := file(t, filepath.Join(common, "refs", "jj", "keep", "k0")); got != base+"\n" {
				t.Fatalf("the copy's keep ref holds %q", got)
			}
			if _, err := os.Lstat(filepath.Join(common, "packed-refs.lock")); err == nil {
				t.Fatal("the copy holds a packed-refs.lock at its top, which stops a pack there")
			}
		}},
		{"reftable", RefTableConfig, func(t *testing.T, gitDir string, planted Planted) {
			linksTo(t, planted.Path, planted.Outside)
			if want := filepath.Join(gitDir, "config"); planted.Named != want {
				t.Fatalf("the reftable configuration's refusal names %s, want %s", planted.Named, want)
			}
			configEnds(t, gitDir, refTableConfig)
			if got := file(t, filepath.Join(planted.Outside, "tables.list")); strings.Count(got, "\n") < 2 {
				t.Fatalf("the tables outside list %q, want more than one table", got)
			}
		}},
	} {
		t.Run(row.name+", "+row.redirect.String(), func(t *testing.T) {
			t.Parallel()
			gitDir := filepath.Join(t.TempDir(), ".git")
			CopyTree(t, template, gitDir)
			planted := outside.Plant(t, gitDir, pathNamed(t, row.name), row.redirect)
			row.check(t, gitDir, planted)
			if elsewhere := slices.Contains([]Redirect{IncludeFIFO, AlternateAlternatesFIFO, AlternateMultiPackIndexFIFO}, row.redirect); !elsewhere && planted.FIFO != planted.Path {
				t.Errorf("the redirect's fifo is %s, want its path %s", planted.FIFO, planted.Path)
			}
			held := Snapshot(t, planted.Outside)
			for _, decoy := range []string{"x.lock", "jj/keep/ref1", "refs/jj/keep/packed-refs.new", "objects/pack/tmp_pack_x", "pack/tmp_pack_x"} {
				if _, ok := held[decoy]; !ok {
					t.Errorf("the place outside holds no decoy %s", decoy)
				}
			}
		})
	}
}

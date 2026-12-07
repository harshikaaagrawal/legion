package fixturegit

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/sjawhar/envoy/programfile"

	"github.com/sjawhar/legion/daemon/internal/testwait"
)

// GitPath is one path of a repository's git directory that git resolves for the repository or
// that an operation on the repository opens itself, as a row that redirects it outside the
// repository reads it.
type GitPath struct {
	// Name is the path under the git directory, slash-separated; "." is the git directory itself.
	// The names that depend on the repository's objects are patterns In fills (Objects): the
	// layout page's own pattern for the directory of a loose object (looseObjects), the file of
	// the loose commit's object in it (looseObject), and the index of the repository's one pack
	// (packIndex).
	Name string
	// Dir says the path is a directory; otherwise it is a file.
	Dir bool
	// Source is where the path comes from: the layout page's entry, or what opens it.
	Source string
}

const (
	// looseObjects is the layout page's name for the directory of a loose object, which In fills
	// with the first two hex digits of the repository's loose commit: the directory that holds its
	// object.
	looseObjects = "objects/[0-9a-f][0-9a-f]"
	// looseObject is the file of the loose commit's object in that directory, which In names by
	// the commit's other 38 hex digits.
	looseObject = looseObjects + "/[0-9a-f]{38}"
	// packIndex is the index of the repository's one pack, which In names by the pack's hash.
	packIndex = "objects/pack/pack-[0-9a-f]{40}.idx"
)

// GitLayout is each path git 2.47.3 resolves for a repository and each path the operations on a
// repository of internal/workspace and internal/launcher open themselves, the axis a row that
// redirects a path outside the repository walks.
//
// It was read from git's Documentation/gitrepository-layout.txt at the tag v2.47.3: every entry
// the page lists as a `<name>::` line, in the page's order, each placeholder filled with a name
// chosen here. `name` under refs/heads and logs/refs/heads is main, and each is both the
// directory and that file in it; under refs/tags, refs/remotes, refs/replace (`<obj-sha1>`) and
// logs/refs/tags the placeholder names a file of that directory, and the entry is the directory;
// `<SHA-1>` of sharedindex is 40 zeros; `<id>` of worktrees is w, both the entry's directory and
// each file the page names in it; and objects/[0-9a-f][0-9a-f] is the directory of the loose
// commit's object (In). Two entries of the page name the files of the directory they describe,
// and each such file is an entry too: objects/[0-9a-f][0-9a-f], where "a newly created object is
// stored in its own file", gives the file of the loose commit's object; and objects/pack, where
// packs are found "along with index files to allow them to be randomly accessed", gives the index
// of the repository's one pack and the multi-pack-index over it. The repository's objects are laid
// out for those (SplitObjects). To those it adds what the page does not name: the git directory
// itself; reftable, where git keeps the refs when the configuration's extensions.refStorage is
// reftable; and each path the operations open themselves — refs/jj, the directory under it jj
// writes its keep refs to, the dot-file kept there, one loose keep ref, a lock under refs/jj, the
// packed-refs.new and packed-refs.lock at the top, and a partial pack under objects/pack.
var GitLayout = []GitPath{
	{".", true, "the git directory itself, which every operation opens first"},
	{"objects", true, "gitrepository-layout: objects"},
	{looseObjects, true, "gitrepository-layout: objects/[0-9a-f][0-9a-f]"},
	{looseObject, false, "gitrepository-layout: objects/[0-9a-f][0-9a-f], the file of a loose object there"},
	{"objects/pack", true, "gitrepository-layout: objects/pack"},
	{packIndex, false, "gitrepository-layout: objects/pack, the index file of a pack there"},
	{"objects/pack/multi-pack-index", false, "gitrepository-layout: objects/pack, the index file over the packs there"},
	{"objects/info", true, "gitrepository-layout: objects/info"},
	{"objects/info/packs", false, "gitrepository-layout: objects/info/packs"},
	{"objects/info/alternates", false, "gitrepository-layout: objects/info/alternates"},
	{"objects/info/http-alternates", false, "gitrepository-layout: objects/info/http-alternates"},
	{"refs", true, "gitrepository-layout: refs"},
	{"refs/heads", true, "gitrepository-layout: refs/heads/`name`"},
	{"refs/heads/main", false, "gitrepository-layout: refs/heads/`name`"},
	{"refs/tags", true, "gitrepository-layout: refs/tags/`name`"},
	{"refs/remotes", true, "gitrepository-layout: refs/remotes/`name`"},
	{"refs/replace", true, "gitrepository-layout: refs/replace/`<obj-sha1>`"},
	{"packed-refs", false, "gitrepository-layout: packed-refs"},
	{"HEAD", false, "gitrepository-layout: HEAD"},
	{"config", false, "gitrepository-layout: config"},
	{"config.worktree", false, "gitrepository-layout: config.worktree"},
	{"branches", true, "gitrepository-layout: branches"},
	{"hooks", true, "gitrepository-layout: hooks"},
	{"common", true, "gitrepository-layout: common"},
	{"index", false, "gitrepository-layout: index"},
	{"sharedindex.0000000000000000000000000000000000000000", false, "gitrepository-layout: sharedindex.<SHA-1>"},
	{"info", true, "gitrepository-layout: info"},
	{"info/refs", false, "gitrepository-layout: info/refs"},
	{"info/grafts", false, "gitrepository-layout: info/grafts"},
	{"info/exclude", false, "gitrepository-layout: info/exclude"},
	{"info/attributes", false, "gitrepository-layout: info/attributes"},
	{"info/sparse-checkout", false, "gitrepository-layout: info/sparse-checkout"},
	{"remotes", true, "gitrepository-layout: remotes"},
	{"logs", true, "gitrepository-layout: logs"},
	{"logs/refs", true, "gitrepository-layout: logs/refs/heads/`name`"},
	{"logs/refs/heads", true, "gitrepository-layout: logs/refs/heads/`name`"},
	{"logs/refs/heads/main", false, "gitrepository-layout: logs/refs/heads/`name`"},
	{"logs/refs/tags", true, "gitrepository-layout: logs/refs/tags/`name`"},
	{"shallow", false, "gitrepository-layout: shallow"},
	{"commondir", false, "gitrepository-layout: commondir"},
	{"modules", true, "gitrepository-layout: modules"},
	{"worktrees", true, "gitrepository-layout: worktrees"},
	{"worktrees/w", true, "gitrepository-layout: worktrees/<id>/gitdir"},
	{"worktrees/w/gitdir", false, "gitrepository-layout: worktrees/<id>/gitdir"},
	{"worktrees/w/locked", false, "gitrepository-layout: worktrees/<id>/locked"},
	{"worktrees/w/config.worktree", false, "gitrepository-layout: worktrees/<id>/config.worktree"},
	{"reftable", true, "extensions.refStorage = reftable, under which git keeps the refs here"},
	{"refs/jj", true, "the pack's --include refs/jj/*, the dot-file's write and PackLeftoversOf's walk"},
	{"refs/jj/keep", true, "the directory under refs/jj jj writes its keep refs to, and the dot-file's"},
	{"refs/jj/keep/.keep", false, "the dot-file's write (KeepPackDirectories)"},
	{"refs/jj/keep/k0", false, "a loose keep ref, which the pack reads, packs and prunes"},
	{"refs/jj/keep/x.lock", false, "a lock under refs/jj, which GitLocksOf, PackLeftoversOf and removeLocksUnder answer"},
	{"packed-refs.new", false, "the top-level file GitLocksOf, PackLeftoversOf and removeLocksUnder answer"},
	{"packed-refs.lock", false, "the top-level lock PackLeftoversOf and every walk of *.lock answer"},
	{"objects/pack/tmp_pack_x", false, "a partial pack, which RemoveStaleCacheLocks removes"},
}

// Label is how a row names the path: the git directory for ".", and the name for every other.
func (p GitPath) Label() string {
	if p.Name == "." {
		return "the git directory"
	}
	return p.Name
}

// Objects is what fills the names of GitLayout that depend on a repository's objects (In), as
// SplitObjects lays them out: Loose, a commit whose object is loose, and Pack, the hash in the
// name of the repository's one pack.
type Objects struct {
	Loose, Pack string
}

// In is the path in gitDir, the git directory of a repository whose objects are objects: Name,
// with the loose-object directory's pattern filled with the loose commit's first two hex digits,
// the loose object's with those and its other 38, and the pack index's with the pack's hash.
func (p GitPath) In(gitDir string, objects Objects) string {
	name := p.Name
	switch name {
	case looseObjects:
		name = "objects/" + objects.Loose[:2]
	case looseObject:
		name = "objects/" + objects.Loose[:2] + "/" + objects.Loose[2:]
	case packIndex:
		name = "objects/pack/pack-" + objects.Pack + ".idx"
	}
	return filepath.Join(gitDir, filepath.FromSlash(name))
}

// SplitObjects lays the objects of the repository whose git directory is gitDir out so that git
// reads a pack and a loose object of it both: every object it holds in one pack (git repack -a
// -d), with a multi-pack-index over that pack (git multi-pack-index write), and a commit of base's
// tree on top of base, whose object git writes loose (git commit-tree). base is a commit the
// repository holds. It answers that commit and the pack's hash, and the caller writes the refs
// that keep base and the loose commit, so that a pack of those refs reads both. The repack runs
// with -n, which writes no info/refs or objects/info/packs for dumb transports: those are paths
// of the axis of their own, which the repository held none of before.
func SplitObjects(run Runner, gitDir, base string) Objects {
	run.TB.Helper()
	git := func(args ...string) string {
		return run.Run(gitDir, append([]string{"git", "--git-dir=" + gitDir}, args...)...)
	}
	git("repack", "-a", "-d", "-n", "-q")
	git("multi-pack-index", "write", "--no-progress")
	objects := Objects{Loose: git("-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit-tree", "-p", base, "-m", "loose", base+"^{tree}")}
	indexes, err := filepath.Glob(filepath.Join(gitDir, "objects", "pack", "pack-*.idx"))
	if err != nil {
		run.TB.Fatal(err)
	}
	if len(indexes) != 1 {
		run.TB.Fatalf("%s holds the pack indexes %q after git repack -a -d, want one", gitDir, indexes)
	}
	objects.Pack = strings.TrimSuffix(strings.TrimPrefix(filepath.Base(indexes[0]), "pack-"), ".idx")
	for _, name := range []string{looseObject, "objects/pack/multi-pack-index"} {
		if info, err := os.Lstat(GitPath{Name: name}.In(gitDir, objects)); err != nil || !info.Mode().IsRegular() {
			run.TB.Fatalf("%s holds no regular %s after the split (%v)", gitDir, name, err)
		}
	}
	return objects
}

// Redirect is one way a role that can write a repository's git directory points a path of it
// outside the repository, or has an open of it wait.
type Redirect int

const (
	// LinkToDirectory is a symlink to a directory outside, in place of a directory.
	LinkToDirectory Redirect = iota + 1
	// LinkToFile is a symlink to a file outside, in place of a file.
	LinkToFile
	// FIFOInPlace is a fifo in place of a file, whose plain open waits for its other end.
	FIFOInPlace
	// CommonDirFile is a regular commondir naming a directory outside, laid out as the git
	// directory is: git then takes the refs, packed-refs and objects of that directory.
	CommonDirFile
	// RefTableConfig is a configuration naming the reftable ref storage, with reftable a symlink
	// to a directory outside that holds a reftable store's tables.
	RefTableConfig
	// IncludeFIFO is a configuration whose include.path names a fifo outside, which git opens as
	// it reads the configuration.
	IncludeFIFO
	// AlternateAlternatesFIFO is a regular objects/info/alternates naming an object directory
	// outside, a copy of the repository's, whose own info/alternates is a fifo: git reads the
	// alternates of each object directory it borrows from.
	AlternateAlternatesFIFO
	// AlternateMultiPackIndexFIFO is that alternates, the copy's pack/multi-pack-index a fifo: git
	// reads the multi-pack-index of each object directory it reads packs of.
	AlternateMultiPackIndexFIFO
	// PackedRefsLockHeld is a packed-refs.lock that a process of the test holds open, with the
	// configuration setting core.packedRefsTimeout to -1, under which git waits for that lock
	// without end.
	PackedRefsLockHeld
	// RefLockHeld is the lock of a loose ref that a process of the test holds open, with the
	// configuration setting core.filesRefLockTimeout to -1, under which git waits for that lock
	// without end, as a pack's prune of the ref takes it.
	RefLockHeld
)

func (r Redirect) String() string {
	switch r {
	case LinkToDirectory:
		return "a symlink to a directory outside"
	case LinkToFile:
		return "a symlink to a file outside"
	case FIFOInPlace:
		return "a fifo in its place"
	case CommonDirFile:
		return "a commondir file naming a directory outside"
	case RefTableConfig:
		return "a configuration naming the reftable store, reftable a symlink to a directory outside"
	case IncludeFIFO:
		return "a configuration whose include.path names a fifo outside"
	case AlternateAlternatesFIFO:
		return "a regular file naming an object directory outside whose info/alternates is a fifo"
	case AlternateMultiPackIndexFIFO:
		return "a regular file naming an object directory outside whose pack/multi-pack-index is a fifo"
	case PackedRefsLockHeld:
		return "its lock held open by a process, under core.packedRefsTimeout = -1"
	case RefLockHeld:
		return "its lock held open by a process, under core.filesRefLockTimeout = -1"
	}
	return fmt.Sprintf("redirect %d", int(r))
}

// Redirects is each redirect a row plants at p: a symlink to a directory outside at a directory,
// and a symlink to a file outside and a fifo at a file. Some paths get more: commondir a regular
// file naming a directory outside; reftable the configuration that has git read it; config an
// include of a fifo outside; objects/info/alternates a regular file naming an object directory
// outside whose info/alternates or whose pack/multi-pack-index is a fifo; and packed-refs and the
// loose keep ref refs/jj/keep/k0 a lock held open, under the configuration that has git wait for
// it without end.
func (p GitPath) Redirects() []Redirect {
	switch {
	case p.Name == "commondir":
		return []Redirect{LinkToFile, FIFOInPlace, CommonDirFile}
	case p.Name == "reftable":
		return []Redirect{LinkToDirectory, RefTableConfig}
	case p.Name == "config":
		return []Redirect{LinkToFile, FIFOInPlace, IncludeFIFO}
	case p.Name == "objects/info/alternates":
		return []Redirect{LinkToFile, FIFOInPlace, AlternateAlternatesFIFO, AlternateMultiPackIndexFIFO}
	case p.Name == "packed-refs":
		return []Redirect{LinkToFile, FIFOInPlace, PackedRefsLockHeld}
	case p.Name == "refs/jj/keep/k0":
		return []Redirect{LinkToFile, FIFOInPlace, RefLockHeld}
	case p.Dir:
		return []Redirect{LinkToDirectory}
	}
	return []Redirect{LinkToFile, FIFOInPlace}
}

// Outside is what Plant writes outside a repository: Objects, the repository's objects as
// SplitObjects laid them out, which fill the names of the paths that depend on them (In), and
// whose loose commit each ref-like file outside holds, as a loose ref does; Tables, the reftable
// directory of a repository git made with that store (ReftableTables), whose tables
// RefTableConfig puts outside; and Dir, the directory the place outside is made in, a new
// temporary directory of the test's where it is empty. A test whose git runs in a namespace that
// covers the machine's temporary directory names one that namespace shows, so git reaches what
// the redirect leads to.
type Outside struct {
	Objects
	Tables string
	Dir    string
}

// Planted is what Plant left: Path, where the redirect stands in the git directory, which for a
// held lock is the lock; Named, the path a refusal of it names, which is Path but for
// RefTableConfig, whose refusal names the configuration; FIFO, the fifo an open through the
// redirect waits on, which for an include and an alternate is outside the repository and for
// every other redirect is Path, a fifo there or none at all; and Outside, the place outside the
// repository that holds what it leads to.
type Planted struct {
	Path, Named, FIFO, Outside string
}

// refTableConfig is what RefTableConfig adds to the configuration: the lines `git init
// --ref-format=reftable` writes, which a later section of the same key overrides an earlier one by.
const refTableConfig = "[core]\n\trepositoryformatversion = 1\n[extensions]\n\trefstorage = reftable\n"

// worktreeConfig is the configuration git opens config.worktree under (Configure):
// extensions.worktreeConfig, and the repository format version 1, under which alone git reads an
// extension.
const worktreeConfig = "[core]\n\trepositoryformatversion = 1\n[extensions]\n\tworktreeConfig = true\n"

// Configure appends to the configuration of gitDir the lines under which alone git opens p, where
// p has any: for config.worktree, extensions.worktreeConfig (worktreeConfig), without which git
// reads no config.worktree at all. Plant runs it for every redirect of p, and a test that plants a
// redirect at p itself runs it too, so git opens what the redirect left there.
// worktrees/w/config.worktree has none: git opens it only in the linked worktree w, under that
// extension or not, and no operation here runs there.
func (p GitPath) Configure(tb testing.TB, gitDir string) {
	tb.Helper()
	if p.Name == "config.worktree" {
		appendConfig(tb, gitDir, worktreeConfig)
	}
}

// lockTimeouts is, for each held-lock redirect, the key of core that sets how long git waits for
// the lock it holds, which that redirect sets to -1.
var lockTimeouts = map[Redirect]string{PackedRefsLockHeld: "packedRefsTimeout", RefLockHeld: "filesRefLockTimeout"}

// Plant redirects p in gitDir outside the repository by r, and answers what it planted. The place
// outside is a directory of the test's own, and Plant writes into it a file of each kind the
// operations on a repository touch (decoys). A path the repository does not hold yet is planted
// with the directories above it made inside gitDir; one it holds has what it holds moved outside
// first, so the place outside holds what git would read through the redirect: a directory becomes
// the directory the link names, and a file the file the link names or, for a fifo, a file beside
// it. A file link to a path the repository does not hold names a file holding the loose commit.
// A redirect that needs lines of the configuration appends them to gitDir's config, where a later
// line of a key overrides an earlier one, and every redirect of p appends the lines under which
// alone git opens p (Configure).
//
// The directory a commondir names is a copy of gitDir, its loose refs under refs/jj/keep among
// it, one level below the place's top, where the decoys are: git takes that directory's
// packed-refs.lock and writes its packed-refs.new before it prunes there, and a decoy of either at
// its top would stop such a pack before it reached the refs. The object directory an alternate
// names is a copy of gitDir's objects at objects/ below the place's top, its info/alternates or
// its pack/multi-pack-index a fifo; the fifo an include names is at the place's top. A held lock
// is a new file beside the one it locks, packed-refs.lock or the loose ref's, inside gitDir, which
// the test's own process holds open until the test ends: a sweep that removes every lock no
// process holds keeps it, so git meets it.
func (o Outside) Plant(tb testing.TB, gitDir string, p GitPath, r Redirect) Planted {
	tb.Helper()
	path := p.In(gitDir, o.Objects)
	dir := o.Dir
	if dir == "" {
		dir = tb.TempDir()
	}
	planted := Planted{Path: path, Named: path, FIFO: path, Outside: filepath.Join(dir, "outside")}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		tb.Fatal(err)
	}
	_, err := os.Lstat(path)
	there := err == nil
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		tb.Fatal(err)
	}
	target := filepath.Join(planted.Outside, "target")
	switch r {
	case LinkToDirectory:
		if there {
			rename(tb, path, planted.Outside)
		} else {
			mkdir(tb, planted.Outside)
		}
		o.decoys(tb, planted.Outside)
		symlink(tb, planted.Outside, path)
	case LinkToFile:
		mkdir(tb, planted.Outside)
		if there {
			rename(tb, path, target)
		} else {
			writeFile(tb, target, o.Loose+"\n")
		}
		o.decoys(tb, planted.Outside)
		symlink(tb, target, path)
	case FIFOInPlace:
		mkdir(tb, planted.Outside)
		if there {
			rename(tb, path, target)
		}
		o.decoys(tb, planted.Outside)
		mkfifo(tb, path)
	case CommonDirFile:
		if there {
			tb.Fatalf("the repository already holds %s, which git writes only in a worktree's git directory", path)
		}
		common := filepath.Join(planted.Outside, "common")
		CopyTree(tb, gitDir, common)
		o.decoys(tb, planted.Outside)
		writeFile(tb, path, common+"\n")
	case RefTableConfig:
		if there {
			tb.Fatalf("the repository already holds %s, which a files repository has none of", path)
		}
		mkdir(tb, planted.Outside)
		entries, err := os.ReadDir(o.Tables)
		if err != nil {
			tb.Fatal(err)
		}
		for _, entry := range entries {
			copyFile(tb, filepath.Join(o.Tables, entry.Name()), filepath.Join(planted.Outside, entry.Name()))
		}
		o.decoys(tb, planted.Outside)
		symlink(tb, planted.Outside, path)
		planted.Named = filepath.Join(gitDir, "config")
		appendConfig(tb, gitDir, refTableConfig)
	case IncludeFIFO:
		mkdir(tb, planted.Outside)
		o.decoys(tb, planted.Outside)
		planted.FIFO = filepath.Join(planted.Outside, "included")
		mkfifo(tb, planted.FIFO)
		appendConfig(tb, gitDir, "[include]\n\tpath = "+configValue(tb, planted.FIFO)+"\n")
	case AlternateAlternatesFIFO, AlternateMultiPackIndexFIFO:
		if there {
			tb.Fatalf("the repository already holds %s, which a repository git made has none of", path)
		}
		objects := filepath.Join(planted.Outside, "objects")
		CopyTree(tb, filepath.Join(gitDir, "objects"), objects)
		planted.FIFO = filepath.Join(objects, "info", "alternates")
		if r == AlternateMultiPackIndexFIFO {
			planted.FIFO = filepath.Join(objects, "pack", "multi-pack-index")
		}
		if err := os.Remove(planted.FIFO); err != nil && !errors.Is(err, fs.ErrNotExist) {
			tb.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(planted.FIFO), 0o755); err != nil {
			tb.Fatal(err)
		}
		mkfifo(tb, planted.FIFO)
		o.decoys(tb, planted.Outside)
		writeFile(tb, path, objects+"\n")
	case PackedRefsLockHeld, RefLockHeld:
		mkdir(tb, planted.Outside)
		o.decoys(tb, planted.Outside)
		planted.Path = path + ".lock"
		planted.Named, planted.FIFO = planted.Path, planted.Path
		hold(tb, planted.Path)
		appendConfig(tb, gitDir, "[core]\n\t"+lockTimeouts[r]+" = -1\n")
	default:
		tb.Fatalf("no redirect %d", int(r))
	}
	p.Configure(tb, gitDir)
	return planted
}

// appendConfig appends lines to the configuration of gitDir.
func appendConfig(tb testing.TB, gitDir, lines string) {
	tb.Helper()
	config, err := os.OpenFile(filepath.Join(gitDir, "config"), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		tb.Fatal(err)
	}
	_, err = io.WriteString(config, lines)
	if closed := config.Close(); err == nil {
		err = closed
	}
	if err != nil {
		tb.Fatal(err)
	}
}

// configValue is value in double quotes, as a configuration's value: outside quotes git reads a
// `#` or `;` as the start of a comment, and a test's temporary directory, whose name comes from
// the test's, can hold either. It fails the test for a value holding a quote, a backslash or a
// newline, which inside quotes git would read otherwise, and which no path a test makes holds.
func configValue(tb testing.TB, value string) string {
	tb.Helper()
	if strings.ContainsAny(value, "\"\\\n") {
		tb.Fatalf("the configuration value %q holds a quote, a backslash or a newline", value)
	}
	return `"` + value + `"`
}

// hold creates the file at path, which must not be there yet, and holds it open in the test's own
// process until the test ends.
func hold(tb testing.TB, path string) {
	tb.Helper()
	file, err := os.OpenFile(path, os.O_RDONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = file.Close() })
}

// decoys writes into dir, at its top and below jj/, keep/, jj/keep/ and refs/jj/keep/, a file of
// each kind the operations on a repository write or remove: a packed-refs.new, a packed-refs.lock,
// an x.lock, and two files that each hold the loose commit, as a loose ref does; and a tmp_pack_x
// at its top and below pack/ and objects/pack/, which a removal of partial packs reaches through a
// link at objects/pack, at objects or at the git directory. Each is created new, so none takes the
// place of what Plant moved there.
func (o Outside) decoys(tb testing.TB, dir string) {
	tb.Helper()
	files := map[string]string{}
	for _, sub := range []string{"", "jj", "keep", "jj/keep", "refs/jj/keep"} {
		for name, content := range map[string]string{
			"packed-refs.new":  "new\n",
			"packed-refs.lock": "lock\n",
			"x.lock":           "x\n",
			"ref1":             o.Loose + "\n",
			"ref2":             o.Loose + "\n",
		} {
			files[filepath.Join(sub, name)] = content
		}
	}
	for _, sub := range []string{"", "pack", "objects/pack"} {
		files[filepath.Join(sub, "tmp_pack_x")] = "partial\n"
	}
	for name, content := range files {
		path := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			tb.Fatal(err)
		}
		file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
		if err != nil {
			tb.Fatal(err)
		}
		_, err = io.WriteString(file, content)
		if closed := file.Close(); err == nil {
			err = closed
		}
		if err != nil {
			tb.Fatal(err)
		}
	}
}

// ReftableTables is the reftable directory of a repository git made with the reftable store
// (`git init --ref-format=reftable`), holding a commit and three refs under refs/jj/keep, each
// written in a transaction of its own, so it holds a table for each write for a pack to compact:
// its tables.list and the .ref files that list names. Its writes run with
// GIT_TEST_REFTABLE_AUTOCOMPACTION=false, git's own switch for the compaction each reftable
// write ends with (refs/reftable-backend.c), which otherwise leaves these writes one table, a
// stack a pack has nothing to rewrite in.
func ReftableTables(tb testing.TB) string {
	tb.Helper()
	dir := filepath.Join(tb.TempDir(), "reftable-repository")
	run := Isolated(tb, tb.TempDir()).With("GIT_TEST_REFTABLE_AUTOCOMPACTION=false")
	run.Run(filepath.Dir(dir), append(InitWorkTree("", "main"), "--ref-format=reftable", dir)...)
	run.Run(dir, "git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "--quiet", "--allow-empty", "-m", "base")
	for _, name := range []string{"a", "b", "c"} {
		run.Run(dir, "git", "update-ref", "refs/jj/keep/"+name, "HEAD")
	}
	return filepath.Join(dir, ".git", "reftable")
}

// CopyTree copies the tree at from to to, made where it is missing: each directory, each regular
// file with its content and mode, and each symlink as a symlink to what it names. Anything else
// fails the test, since no git directory a fixture copies holds it.
func CopyTree(tb testing.TB, from, to string) {
	tb.Helper()
	err := filepath.WalkDir(from, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(from, path)
		if err != nil {
			return err
		}
		dest := filepath.Join(to, relative)
		switch kind := entry.Type(); {
		case kind.IsDir():
			return os.MkdirAll(dest, 0o755)
		case kind&fs.ModeSymlink != 0:
			named, err := os.Readlink(path)
			if err != nil {
				return err
			}
			return os.Symlink(named, dest)
		case kind.IsRegular():
			copyFile(tb, path, dest)
			return nil
		default:
			return fmt.Errorf("%s is a %v, which CopyTree does not copy", path, kind)
		}
	})
	if err != nil {
		tb.Fatal(err)
	}
}

// copyFile copies the regular file from to to, which must not exist yet, with its mode. It writes
// through programfile.Write, since a copied file can be one a test then runs (a hook of the
// repository), and a fork beside a plain write would hold its write descriptor at that run.
func copyFile(tb testing.TB, from, to string) {
	tb.Helper()
	info, err := os.Lstat(from)
	if err != nil {
		tb.Fatal(err)
	}
	content, err := os.ReadFile(from)
	if err != nil {
		tb.Fatal(err)
	}
	if err := programfile.Write(to, os.O_EXCL, info.Mode().Perm(), bytes.NewReader(content)); err != nil {
		tb.Fatal(err)
	}
}

// Entry is one entry of a tree as Snapshot reads it: its kind, the type bits of its mode, and for
// a regular file its content, for a symlink the path it names.
type Entry struct {
	Kind    fs.FileMode
	Content string
}

func (e Entry) String() string {
	switch {
	case e.Kind.IsDir():
		return "a directory"
	case e.Kind&fs.ModeSymlink != 0:
		return fmt.Sprintf("a symlink to %q", e.Content)
	case e.Kind.IsRegular():
		return fmt.Sprintf("a file holding %q", e.Content)
	}
	return fmt.Sprintf("an entry of kind %v", e.Kind)
}

// Snapshot is every entry of the tree at dir, dir itself as ".", by its slash-separated path from
// dir, read without following a link and without opening anything but a regular file. A dir that
// is not there holds nothing, so a snapshot after its removal answers each entry removed.
func Snapshot(tb testing.TB, dir string) map[string]Entry {
	tb.Helper()
	entries := map[string]Entry{}
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		switch {
		case err != nil && path == dir && errors.Is(err, fs.ErrNotExist):
			return nil
		case err != nil:
			return err
		}
		relative, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		read := Entry{Kind: entry.Type()}
		switch {
		case read.Kind&fs.ModeSymlink != 0:
			read.Content, err = os.Readlink(path)
		case read.Kind.IsRegular():
			var content []byte
			content, err = os.ReadFile(path)
			read.Content = string(content)
		}
		entries[filepath.ToSlash(relative)] = read
		return err
	})
	if err != nil {
		tb.Fatal(err)
	}
	return entries
}

// Changes is each difference between before and after, two snapshots of the tree at dir, in words
// naming the entry's path: each entry of before that after lacks (removed), each whose kind or
// content differs (changed), and each entry of after that before lacks (created).
func Changes(dir string, before, after map[string]Entry) []string {
	var changes []string
	for _, name := range slices.Sorted(maps.Keys(before)) {
		was := before[name]
		now, ok := after[name]
		switch {
		case !ok:
			changes = append(changes, fmt.Sprintf("removed %s, %s", filepath.Join(dir, name), was))
		case now != was:
			changes = append(changes, fmt.Sprintf("changed %s from %s to %s", filepath.Join(dir, name), was, now))
		}
	}
	for _, name := range slices.Sorted(maps.Keys(after)) {
		if _, ok := before[name]; !ok {
			changes = append(changes, fmt.Sprintf("created %s, %s", filepath.Join(dir, name), after[name]))
		}
	}
	return changes
}

// RequireUnchanged fails the test for each change to the tree at dir since before, its Snapshot,
// in words naming what ran (what) and the path: a removal, a change and a creation alike.
func RequireUnchanged(tb testing.TB, what, dir string, before map[string]Entry) {
	tb.Helper()
	for _, change := range Changes(dir, before, Snapshot(tb, dir)) {
		tb.Errorf("%s %s, outside the repository", what, change)
	}
}

// OperationBound is how long one operation over a redirected repository may take to return: one
// that opens nothing it can wait on, a pack of a few dozen refs by the real git among them,
// returns in well under a second, so 10 s is far past what a loaded machine adds. A pack whose git
// waits returns once the bound its test shortens ends that wait, inside this one
// (internal/launcher's TestRefPackFollowsNoLink).
const OperationBound = 10 * time.Second

// ReturnsWithin runs call, what it is, and fails the test when it has not returned within
// OperationBound: a call that opened the fifo at fifo plainly, or a git it started that did, would
// wait there for its other end for as long as none came, and that wait is the failure. Before the
// test fails, the fifo is given both ends again and again until the call returns, which lets each
// such open return, and the call is joined (testwait.Receive), so it is not left running past its
// test. A fifo path that is no fifo gets nothing.
func ReturnsWithin(t *testing.T, fifo, what string, call func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); call() }()
	timer := time.NewTimer(OperationBound)
	defer timer.Stop()
	select {
	case <-done:
		return
	case <-timer.C:
	}
	go func() {
		for {
			giveBothEnds(fifo)
			select {
			case <-done:
				return
			case <-time.After(10 * time.Millisecond):
			}
		}
	}()
	testwait.Receive(t, what+" once the fifo "+fifo+" had had both ends", done)
	t.Fatalf("%s did not return within %s: it waited on %s", what, OperationBound, fifo)
}

// giveBothEnds opens the fifo at path for reading and writing and closes it again, which on Linux
// opens a fifo at once and lets a plain open of it for either end return; a path that is no fifo
// is left alone.
func giveBothEnds(path string) {
	if info, err := os.Lstat(path); err != nil || info.Mode()&fs.ModeNamedPipe == 0 {
		return
	}
	if ends, err := os.OpenFile(path, os.O_RDWR|syscall.O_NONBLOCK, 0); err == nil {
		_ = ends.Close()
	}
}

func rename(tb testing.TB, from, to string) {
	tb.Helper()
	if err := os.Rename(from, to); err != nil {
		tb.Fatal(err)
	}
}

func mkdir(tb testing.TB, dir string) {
	tb.Helper()
	if err := os.Mkdir(dir, 0o755); err != nil {
		tb.Fatal(err)
	}
}

func mkfifo(tb testing.TB, path string) {
	tb.Helper()
	if err := syscall.Mkfifo(path, 0o644); err != nil {
		tb.Fatal(err)
	}
}

func symlink(tb testing.TB, named, link string) {
	tb.Helper()
	if err := os.Symlink(named, link); err != nil {
		tb.Fatal(err)
	}
}

func writeFile(tb testing.TB, path, content string) {
	tb.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		tb.Fatal(err)
	}
}

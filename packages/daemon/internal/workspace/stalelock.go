package workspace

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/sjawhar/legion/daemon/internal/rolefile"
)

// GitLocksOf is every git lock file in workspace's clone that git or jj could take: the
// `<file>.lock` git's lockfile API and jj's git backend create beside a file they are about to
// replace and rename over it once it is written, and the clone's own packed-refs.new, the file
// git writes a new packed-refs to while it holds packed-refs.lock and renames over packed-refs
// once it is written. A process killed or interrupted mid-write leaves its lock, and every later
// write of that file fails on it until someone deletes it; a git that a signal it runs no handler
// for ends while it writes packed-refs (any but SIGHUP, SIGINT, SIGQUIT, SIGPIPE and SIGTERM, the
// five its lock-file cleanup is set for) leaves packed-refs.new beside its packed-refs.lock, and
// every later write of packed-refs fails on packed-refs.new the same way
// (`unable to create file …/packed-refs.new: File exists`). Only <clone>/.git/packed-refs.new
// counts, when it is there and no directory: a ref named refs/heads/packed-refs.new is a ref, and
// is never answered.
// It walks the clone's git directory, apart from its worktrees subtree, and then each worktree
// entry under .git/worktrees whose gitdir names workspace.Dir, in the order gitWorktreeEntries
// lists them, and answers packed-refs.new last; another workspace's entry keeps its locks, and
// one whose gitdir cannot be read is passed over. A directory that does not exist holds no locks
// and is no error. A .git or .git/worktrees that is a symlink is refused before anything is
// answered, as gitWorktreeEntries refuses it.
//
// When no entry's gitdir names the workspace of a clone that has a git directory, unswept says
// why, by the case of gitWorktreeEntries' table: the workspace's .git cannot be read or names no
// entry (B), the entry it names cannot be read (C), or that entry's gitdir names another path
// (D). The locks answered are then the git directory's alone, since no entry is the workspace's
// own to walk, and the .git file chose only that line, never a lock. A clone with no git
// directory, the init container's fresh disk, has no locks and nothing to say. A caller reports
// unswept and goes on.
//
// The walk is answered only once the layout guard has held the workspace and its clone to the
// directories Location names (guardWorkspace, refuseSymlinkedLayout), and this is the only way to
// it: a walk is what removes files, and a caller outside this package must not be able to take
// one unguarded. The pod's two sweeps both ask here, so both hold that rule from one place: the
// init container's, which runs once before any container of the pod starts
// (RemoveStaleGitLocks), and the roles container's launcher, which runs a pass a minute for the
// life of the pod (internal/launcher's gitLockSweep).
//
// The guard runs on every call rather than once where the clone is derived (WorkspaceOf), because
// the derivation answers a path and the directories that path names are on the issue's volume,
// mounted read-write in the roles container, where every role writes as the pod's uid. A role
// that renames the clone away and leaves a symlink to a directory of its own in its place is
// refused by the pass that follows it, and no lock under what the link names is removed. What is
// left open runs from this guard through the whole walk to each lock's first read (the
// launcher's read): WalkDir goes down by path, so a directory inside .git swapped for a link
// during the walk is followed, and the launcher's recheck only ties the removal to what that first
// read found. No check of a path can close that gap, since closing it takes openat and unlinkat
// down every component of every path, which this deployment does not build without a person's
// approval. It is a known limit of the guard and not something the walk closes.
//
// It answers the paths alone, because its two callers decide a lock differently:
// RemoveStaleGitLocks, the issue pod's `workspace-init provision`, removes every lock it is
// answered, packed-refs.new among them, and fails its init container on one it cannot remove. Its
// second caller, the launcher of the pod's roles container, removes a lock only when no process
// of the container holds it open and it is older than a guard, and fails the container for
// nothing. A lock some process still holds must never be removed: two writers would then replace
// one file, so a caller that cannot rule a holder out must rule it out per lock.
func GitLocksOf(workspace Workspace) (locks []string, unswept error, err error) {
	if _, err := guardWorkspace(workspace.Dir, workspace.Clone, false); err != nil {
		return nil, nil, err
	}
	own, unswept, err := gitWorktreeEntries(workspace.Clone, workspace.Dir)
	if err != nil {
		return nil, nil, err
	}
	gitDir := filepath.Join(workspace.Clone, ".git")
	skip := filepath.Join(gitDir, "worktrees")
	for _, dir := range append([]string{gitDir}, own...) {
		err := walkLocks(dir, skip, func(path string, _ fs.DirEntry) error {
			locks = append(locks, path)
			return nil
		})
		if err != nil {
			return nil, nil, err
		}
	}
	// The packed-refs.new a git killed mid-write left: that one path, and no directory, so a ref
	// named refs/heads/packed-refs.new, which the walk above never answers either, stays a ref.
	left, err := leftAtTop(gitDir, "packed-refs.new")
	if err != nil {
		return nil, nil, err
	}
	if left != "" {
		locks = append(locks, left)
	}
	return locks, unswept, nil
}

// RemoveStaleGitLocks removes every git lock file in workspace's clone that git or jj could take
// (GitLocksOf, which runs the layout guard and refuses a symlinked .git or .git/worktrees before
// anything is removed): the ones under the clone's git directory, apart from its worktree
// entries, the ones under the clone's worktree entries for workspace, another workspace's entry
// keeping its locks, and the clone's top-level packed-refs.new, which a git killed while it wrote
// packed-refs leaves and which blocks every later write of packed-refs as a lock does. Each
// removal is logged with the file's path and age, and a file it cannot remove is an error naming
// it, which fails the provisioning. No entry whose gitdir names the workspace (GitLocksOf's
// unswept) is a line saying why after the removals, and fails nothing: the git directory's locks
// are gone, and every entry's are left where they are. A workspace whose directory does not exist
// yet is no line at all: that is the disk of a first attempt the kubelet retries, killed after it
// made the clone and before it added the workspace, where unswept would say the workspace's .git
// cannot be read for no reason but that the workspace is not made yet (the row above the last of
// gitWorktreeEntries' table).
//
// A lock some process still holds must never be removed: two writers would then replace one file.
// This caller removes each lock unasked because no process of the issue can hold one yet: it is a
// Kubernetes issue pod's `workspace-init provision`, which runs before the pod's launcher
// container starts, on the issue's own volume, which no other pod mounts. GitLocksOf's second
// caller, the launcher of the pod's roles container, runs where processes of the issue are
// running, so it decides each lock for itself. The tmux runtime's provisioning never calls this,
// since every pane of the repository shares the clone there. jj's own locks need nothing: they
// are flock(2) locks the kernel releases with their holder, so a lock file one leaves blocks no
// jj.
func RemoveStaleGitLocks(workspace Workspace, now time.Time, log func(string)) error {
	locks, unswept, err := GitLocksOf(workspace)
	if err != nil {
		return err
	}
	why := "no container of the issue's pod has started, and no other pod mounts its volume"
	for _, path := range locks {
		if err := removeStaleLock(path, now, log, why); err != nil {
			return err
		}
	}
	if unswept != nil {
		if _, err := os.Lstat(workspace.Dir); errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		log(fmt.Sprintf("swept only the git directory of the workspace %s's clone: %v", workspace.Dir, unswept))
	}
	return nil
}

// PackRefsCommand is the command the roles container's launcher packs the loose refs under
// refs/jj/ of workspace's clone with (internal/launcher's gitLockSweep, gitpack.go): args, the
// arguments that follow the program, which is git; env, what git's environment adds to the
// caller's; and dir, the directory git runs in, the clone. jj writes one loose keep ref per
// commit and moves none of them, and on a slow volume a clone with thousands of loose refs makes
// every full listing of its refs slow; one sorted packed-refs reads in one go.
//
// The arguments pin what the leak guard pins for its own git (internal/leakguard's gitPins):
// core.hooksPath=/dev/null, since pack-refs runs the reference-transaction hook, which a role
// can write, and core.fsmonitor=false. They hold --no-pager too, one of git's global options and
// so before pack-refs: git starts the pager the clone's configuration names (pager.pack-refs, or
// core.pager where pager.pack-refs is true) whenever its standard output is a terminal, and a role
// can write either, so with it no pager runs whatever that configuration says, even where a caller
// gives git a terminal. They pin core.sharedRepository=false: with any other value of it in the
// clone's configuration, git changes the mode of each file it creates (the new packed-refs, its
// packed-refs.new and lock files) by path after the create, and a link a role swapped in at that
// name in that moment would carry the change to a file outside the clone. They pin
// core.packedRefsTimeout=1000 and core.filesRefLockTimeout=100, git's own defaults: the cleanup
// after a stopped pack rests on git waiting 1 s for a packed-refs.lock a role holds, and at -1
// git would wait for such a lock until the pack's bound. --include refs/jj/* is git's own pattern,
// one argument for no shell to read, and it keeps every tag and every other ref loose as well: an
// --include precludes the tags pack-refs packs by default, and the refs outside refs/jj are few
// and the ones the roles move, each move a write of packed-refs.lock a pack would wait beside.
// env is isolatedGitConfig, so neither the launcher's global configuration nor the system's is
// read, and GIT_NO_LAZY_FETCH=1, so git fetches no object the clone lacks: the clone's own
// configuration is on the issue's volume, which every role writes, and a lazy fetch through a
// promisor remote it names would run a program that configuration names (an ssh command, a
// credential helper, an upload-pack, a transport helper) outside every role's namespaces. It is a
// fresh slice on each call, the caller's to append to.
//
// It answers only once the layout guard has held the workspace and its clone to the directories
// Location names (guardWorkspace, refuseSymlinkedLayout) and no path git resolves for a write or a
// removal of the pack leads outside the clone's git directory (guardPackClone): git follows
// --git-dir wherever it points, and a pack removes every loose ref it packed. So it refuses, each
// for its own reason:
//
//   - a .git that is a symlink, which git never creates, or no directory (as GitLocksOf's walk
//     refuses one, gitWorktreeEntries);
//   - a symlink at .git/refs, .git/refs/jj or any entry under .git/refs/jj (refusePackLinks): git
//     follows a symlinked directory under refs while it reads the loose refs, and as it prunes it
//     deletes each ref-like file it packed, so a link a role put there would point that deletion
//     at files outside the clone;
//   - a packed-refs that is there and no regular file (refusePackFiles): through a symlinked
//     packed-refs git writes the new file where the link points;
//   - a commondir of any kind (refusePackFiles): with one, git reads and prunes the refs of the
//     directory it names;
//   - a configuration that names a ref storage other than files (refusePackRefStorage): with the
//     reftable store, git rewrites the tables under reftable/, which can be a link;
//   - a HEAD or objects/info/alternates that is there and no regular file, since every git command
//     opens both, and a symlink or no directory at objects or objects/info, through which this
//     guard would read alternates; and a config that is there and no regular file, since this guard
//     reads config for the ref-storage rule through an open that follows no link and cannot wait,
//     so a config it cannot read that way is one it cannot clear (refusePackFiles).
//
// The rest of what git reads and waits on is not this guard's: the files git opens depend on its
// release, and the object store holds one for each object, so no list of refusals has an end.
// git's reads run where each role's private directories are covered (the launcher runs it in a
// namespace built over RoleCover), and a wait of git's on a fifo a role put where git opens a file
// ends at the pack's bound. This is the only way to the command, for the reason GitLocksOf is the
// only way to the walk. The launcher asks here before it counts the loose refs, and
// KeepPackDirectories runs the same guard (guardPackClone) again right before each start, so the
// guard holds the path at that start and not only at its pass's walk. What is left open runs from
// this guard to git's own opens, the limit GitLocksOf names: a link, a fifo or a configuration
// line made after this check and before git opens what it names.
func PackRefsCommand(workspace Workspace) (args, env []string, dir string, err error) {
	gitDir, err := guardPackClone(workspace)
	if err != nil {
		return nil, nil, "", err
	}
	args = []string{"--git-dir=" + gitDir, "--no-pager", "-c", "core.hooksPath=/dev/null", "-c", "core.fsmonitor=false", "-c", "core.sharedRepository=false", "-c", "core.packedRefsTimeout=1000", "-c", "core.filesRefLockTimeout=100", "pack-refs", "--include", "refs/jj/*"}
	return args, slices.Concat(isolatedGitConfig, []string{"GIT_NO_LAZY_FETCH=1"}), workspace.Clone, nil
}

// PackKeepFile is the file KeepPackDirectories keeps in .git/refs/jj/keep.
const PackKeepFile = ".keep"

// KeepPackDirectories writes .git/refs/jj/keep/.keep (PackKeepFile) in workspace's clone where it
// is missing, with refs, refs/jj and refs/jj/keep where they are missing, behind the guard
// PackRefsCommand runs. After it packs every keep ref, git's prune removes refs/jj/keep, which is
// then empty (it leaves refs/jj). jj makes that directory again before it writes a keep ref there,
// but the prune can remove it between jj's making of it and the creation of jj's lock file in it,
// which then fails. The file keeps the directory from emptying, and git and jj read no ref whose
// name begins with a dot.
//
// Every role can write the clone's .git, and the launcher that calls this is its container's PID
// 1, so nothing here follows a link or waits. Each directory is opened from the git directory
// down, one name at a time under the descriptor of the one above it (rolefile.OpenDirectory,
// which follows no link), and made there with mkdirat where it is missing, then opened again the
// same way. The file is created or opened under refs/jj/keep's descriptor as rolefile.OpenRegular
// opens one, and without O_TRUNC, so an existing file keeps its content. A link at any of them is
// refused, as the guard refuses every link under refs/jj, and so is what is no directory where a
// directory belongs, and what is no regular file at the file: a fifo there among them, whose
// write-only open answers at once while no reader holds it (O_NONBLOCK) rather than waiting for
// one. Nothing is written at or through what is refused, and every descriptor is closed before
// it answers.
func KeepPackDirectories(workspace Workspace) error {
	gitDir, err := guardPackClone(workspace)
	if err != nil {
		return err
	}
	// rolefile words a refusal of what stands at a name (a link, a kind) as an error of its own and
	// a call that failed as an *fs.PathError; each is said as what it is.
	failed := func(err error) error {
		if errors.As(err, new(*fs.PathError)) {
			return fmt.Errorf("keep the refs directories of %s: %w", workspace.Clone, err)
		}
		return fmt.Errorf("refusing to keep the refs directories of %s: %w", workspace.Clone, err)
	}
	dir, err := rolefile.OpenDirectory(unix.AT_FDCWD, gitDir, gitDir)
	if err != nil {
		return failed(err)
	}
	path := gitDir
	for _, name := range []string{"refs", "jj", "keep"} {
		path = filepath.Join(path, name)
		next, err := rolefile.OpenDirectory(dir, name, path)
		if errors.Is(err, fs.ErrNotExist) {
			if err := unix.Mkdirat(dir, name, 0o755); err != nil && !errors.Is(err, unix.EEXIST) {
				_ = unix.Close(dir)
				return failed(&fs.PathError{Op: "mkdir", Path: path, Err: err})
			}
			next, err = rolefile.OpenDirectory(dir, name, path)
		}
		_ = unix.Close(dir)
		if err != nil {
			return failed(err)
		}
		dir = next
	}
	defer unix.Close(dir)
	file, err := rolefile.OpenRegular(dir, PackKeepFile, filepath.Join(path, PackKeepFile), unix.O_WRONLY|unix.O_CREAT, 0o644)
	if err != nil {
		return failed(err)
	}
	return file.Close()
}

// guardPackClone is the clone's git directory once no path git resolves for a write or a removal
// of the pack leads outside it, or a refusal naming the first that does. Each check reads without
// following a link, at what it reads or at any directory under the git directory above it, and
// without an open that can wait. HEAD, config, packed-refs, commondir and refs are entries of the
// git directory itself; objects/info/alternates is read under a descriptor of objects/info, opened
// from the git directory down one name at a time (refusePackAlternates), so a link at objects or
// objects/info is refused before anything is read through it; and refs/jj and each entry under it
// are read only once every directory between it and the git directory has been read as no link
// (refusePackLinks). The checks run in this order: the layout guard holds the workspace and its
// clone to the directories Location names (guardWorkspace); the git directory is a directory that
// is no symlink, since git follows --git-dir wherever it points; packed-refs is missing or a
// regular file, since git writes packed-refs through a link there, and so are HEAD and
// objects/info/alternates, which every git command opens (alternates read through an objects and
// an objects/info that are no symlink), and config, which the next check must read; there is no
// commondir, through which git would take the refs of another directory (refusePackFiles); the
// configuration names no ref storage but files, since git would rewrite a reftable store's tables
// wherever reftable/ points (refusePackRefStorage); and no symlink stands at refs, refs/jj or under
// refs/jj, through which git's prune would delete files outside the clone (refusePackLinks).
func guardPackClone(workspace Workspace) (string, error) {
	if workspace.Dir == "" || workspace.Clone == "" {
		return "", errors.New("refusing to pack the refs of no workspace and clone: no layout guard can hold an empty path")
	}
	if _, err := guardWorkspace(workspace.Dir, workspace.Clone, false); err != nil {
		return "", err
	}
	gitDir := filepath.Join(workspace.Clone, ".git")
	info, err := os.Lstat(gitDir)
	switch {
	case err != nil:
		return "", fmt.Errorf("refusing to pack the refs of %s: %w", workspace.Clone, err)
	case info.Mode()&fs.ModeSymlink != 0:
		return "", fmt.Errorf("refusing to pack the refs of %s: %s is a symlink, which git never creates", workspace.Clone, gitDir)
	case !info.IsDir():
		return "", fmt.Errorf("refusing to pack the refs of %s: %s is no directory", workspace.Clone, gitDir)
	}
	if err := refusePackFiles(workspace.Clone, gitDir); err != nil {
		return "", err
	}
	if err := refusePackRefStorage(workspace.Clone, gitDir); err != nil {
		return "", err
	}
	if err := refusePackLinks(workspace.Clone, gitDir); err != nil {
		return "", err
	}
	return gitDir, nil
}

// refusePackFiles is a refusal naming the first of gitDir's HEAD, config, packed-refs and
// objects/info/alternates that is there and no regular file, or the symlink or other non-directory
// at objects or objects/info that alternates would be read through (refusePackAlternates), or
// gitDir's commondir, whatever it is, or nil where there is none of them. Through a symlinked
// packed-refs git writes the new packed-refs where the link points (measured with git 2.47.3);
// every git command opens HEAD and alternates; and refusePackRefStorage must read config through
// an open that follows no link and cannot wait, so a config that is no regular file is one it
// cannot clear. A clone git made holds each of them as a regular file, so the pack takes nothing
// else there: a symlink, a fifo, a directory, a socket or a device. git writes a commondir only in
// a worktree's git directory, and with one it takes refs and packed-refs from the directory the
// commondir names, prunes the loose refs there and writes its packed-refs there, so one in a
// clone's own git directory is refused whatever it is. HEAD, config, packed-refs and commondir are
// entries of gitDir itself, each read with os.Lstat, which follows no link at the name and opens
// nothing, so a fifo is named rather than waited on. A missing one is no refusal; any other read
// that fails is one, naming what it read.
func refusePackFiles(clone, gitDir string) error {
	for _, name := range []string{"HEAD", "config", "packed-refs"} {
		path := filepath.Join(gitDir, name)
		info, err := os.Lstat(path)
		switch {
		case errors.Is(err, fs.ErrNotExist):
		case err != nil:
			return fmt.Errorf("refusing to pack the refs of %s: %w", clone, err)
		case !info.Mode().IsRegular():
			return fmt.Errorf("refusing to pack the refs of %s: %s is a %s, not a regular file", clone, path, rolefile.Kind(info.Mode()))
		}
	}
	if err := refusePackAlternates(clone, gitDir); err != nil {
		return err
	}
	commondir := filepath.Join(gitDir, "commondir")
	switch info, err := os.Lstat(commondir); {
	case err == nil:
		return fmt.Errorf("refusing to pack the refs of %s: %s is a %s, and git writes a commondir only in a worktree's git directory", clone, commondir, rolefile.Kind(info.Mode()))
	case !errors.Is(err, fs.ErrNotExist):
		return fmt.Errorf("refusing to pack the refs of %s: %w", clone, err)
	}
	return nil
}

// refusePackAlternates is a refusal naming gitDir's objects/info/alternates where it is there and
// no regular file, or naming objects or objects/info where it is a symlink or no directory, or nil
// where alternates is a regular file or missing, as objects and objects/info may be too. A read of
// alternates by its path would follow a link a role put at objects or objects/info, in the
// launcher's own view, and what it answered (nothing there through a link to a missing path, no
// directory through a link to a file) would reach the pack's line and tell what the link names.
// So each directory is opened from gitDir down, one name at a time under the descriptor of the one
// above it, as KeepPackDirectories opens refs/jj/keep (rolefile.OpenDirectory, which follows no
// link, cannot wait, and refuses a link and what is no directory in words naming it), and
// alternates is read under objects/info's descriptor with fstatat, which follows no link at the
// name and opens nothing. Every descriptor is closed before it answers; any other read that fails
// is a refusal naming what it read.
func refusePackAlternates(clone, gitDir string) error {
	refused := func(err error) error {
		return fmt.Errorf("refusing to pack the refs of %s: %w", clone, err)
	}
	dir, err := rolefile.OpenDirectory(unix.AT_FDCWD, gitDir, gitDir)
	if err != nil {
		return refused(err)
	}
	path := gitDir
	for _, name := range []string{"objects", "info"} {
		path = filepath.Join(path, name)
		next, err := rolefile.OpenDirectory(dir, name, path)
		_ = unix.Close(dir)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return nil
		case err != nil:
			return refused(err)
		}
		dir = next
	}
	defer unix.Close(dir)
	path = filepath.Join(path, "alternates")
	mode, err := rolefile.ModeAt(dir, "alternates")
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		return refused(&fs.PathError{Op: "fstatat", Path: path, Err: err})
	}
	if !mode.IsRegular() {
		return fmt.Errorf("refusing to pack the refs of %s: %s is a %s, not a regular file", clone, path, rolefile.Kind(mode))
	}
	return nil
}

// packConfigLimit bounds how much of the clone's .git/config refusePackRefStorage reads: git
// writes a clone's configuration in a few hundred bytes, and one past a MiB is no configuration
// anyone keeps, so it is refused rather than read whole into the memory of the container's PID 1.
const packConfigLimit = 1 << 20

// filesRefStorageLine is the one line of a configuration naming refstorage that the pack runs
// beside (refusePackRefStorage).
const filesRefStorageLine = "\trefstorage = files"

// refusePackRefStorage is a refusal naming the first line of gitDir's config that can set a ref
// storage other than files, or nil where no line can. With extensions.refStorage = reftable git
// keeps the refs in tables under reftable/ rather than under refs and in packed-refs, and a pack
// rewrites those tables, wherever a link at reftable/ points. git reads extensions from this one
// file, with no include followed.
//
// git can set that key only on a line that holds the key's own letters, in any case: a key never
// spans lines and has no escape. So a line that, in lower case, does not hold "refstorage" sets no
// ref storage. A line exactly "\trefstorage = files" holds no quote, comment or continuation, so
// at most it sets the value files, whatever its section; every other line that names refstorage
// is refused, and git's own files repositories carry no such line (`git init
// --ref-format=reftable` writes "\trefstorage = reftable" under [extensions], and a files
// repository gets no line naming it). A missing config is no refusal: git then keeps the files
// store. The file is opened as rolefile.OpenRegular opens one, which follows no link, cannot wait
// and refuses anything but a regular file, and read to at most packConfigLimit bytes, a larger one
// refused in words.
func refusePackRefStorage(clone, gitDir string) error {
	path := filepath.Join(gitDir, "config")
	file, err := rolefile.OpenRegular(unix.AT_FDCWD, path, path, unix.O_RDONLY, 0)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		return fmt.Errorf("refusing to pack the refs of %s: %w", clone, err)
	}
	defer file.Close()
	config, err := rolefile.ReadBounded(file, path, packConfigLimit)
	if err != nil {
		return fmt.Errorf("refusing to pack the refs of %s: %w", clone, err)
	}
	n := 0
	for line := range strings.Lines(string(config)) {
		n++
		line = strings.TrimSuffix(line, "\n")
		if strings.Contains(strings.ToLower(line), "refstorage") && line != filesRefStorageLine {
			return fmt.Errorf("refusing to pack the refs of %s: line %d of %s names refstorage and is not %q, so git can take a ref storage other than files from it", clone, n, path, filesRefStorageLine)
		}
	}
	return nil
}

// refusePackLinks is a refusal naming the first symlink among gitDir/refs, gitDir/refs/jj and
// every entry under gitDir/refs/jj, none of which git creates, or nil where there is none. The
// walk of refs/jj follows no link (filepath.WalkDir reads each entry's type without following
// it), so it stops at a link rather than reading through it. A missing refs or refs/jj holds no
// loose ref and is no refusal; any other read that fails is one, naming what it read.
func refusePackLinks(clone, gitDir string) error {
	refs := filepath.Join(gitDir, "refs")
	jjRefs := filepath.Join(refs, "jj")
	linked := func(path string) error {
		return fmt.Errorf("refusing to pack the refs of %s: %s is a symlink, which git never creates", clone, path)
	}
	for _, dir := range []string{refs, jjRefs} {
		info, err := os.Lstat(dir)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return nil
		case err != nil:
			return fmt.Errorf("refusing to pack the refs of %s: %w", clone, err)
		case info.Mode()&fs.ModeSymlink != 0:
			return linked(dir)
		}
	}
	return filepath.WalkDir(jjRefs, func(path string, entry fs.DirEntry, err error) error {
		switch {
		case err != nil:
			return fmt.Errorf("refusing to pack the refs of %s: %w", clone, err)
		case entry.Type()&fs.ModeSymlink != 0:
			return linked(path)
		}
		return nil
	})
}

// PackLeftoversOf is each file of workspace's clone that a pack of the refs under refs/jj
// (PackRefsCommand) a signal ended can have left: the clone's top-level packed-refs.lock and
// packed-refs.new, each where it is there and no directory, and every `*.lock` under .git/refs/jj,
// the lock of a loose ref the pack was pruning or of a keep ref jj was writing. It answers the
// paths alone, in that order, as GitLocksOf does: which of them the pack left, by how it ended and
// by each file's age, is the caller's to decide (internal/launcher's cleanUpAfter), and the caller
// removes what it decides was the pack's. That is why this is the only way to them, for the reason
// GitLocksOf is the only way to its walk.
//
// It answers only once the layout guard has held the workspace and its clone to the directories
// Location names (guardWorkspace, refuseSymlinkedLayout), on every call: the launcher asks once
// the pack has ended, up to the pack's bound after the guard of its pass and of PackRefsCommand.
// A .git, .git/refs or .git/refs/jj that is a symlink, none of which git creates, is refused
// before anything is answered: each path answered runs through them, and the guard's own walk
// from .git follows no link, so a link a role put at .git/refs would otherwise point the removal
// at `*.lock` files outside the clone. A .git that is missing or no directory is refused as
// PackRefsCommand refuses it; a missing refs or refs/jj holds no lock and is no error. What is
// left open runs from these reads to the caller's first read of each file, the limit GitLocksOf
// names.
func PackLeftoversOf(workspace Workspace) ([]string, error) {
	if workspace.Dir == "" || workspace.Clone == "" {
		return nil, errors.New("refusing to look for what a pack of the refs left in no workspace and clone: no layout guard can hold an empty path")
	}
	if _, err := guardWorkspace(workspace.Dir, workspace.Clone, false); err != nil {
		return nil, err
	}
	gitDir := filepath.Join(workspace.Clone, ".git")
	jjRefs := filepath.Join(gitDir, "refs", "jj")
	for _, dir := range []string{gitDir, filepath.Dir(jjRefs), jjRefs} {
		info, err := os.Lstat(dir)
		switch {
		case err == nil && info.Mode()&fs.ModeSymlink != 0:
			return nil, fmt.Errorf("refusing the files a pack of the refs of %s left: %s is a symlink, which git never creates", workspace.Clone, dir)
		case err == nil && dir == gitDir && !info.IsDir():
			return nil, fmt.Errorf("refusing the files a pack of the refs of %s left: %s is no directory", workspace.Clone, dir)
		case errors.Is(err, fs.ErrNotExist) && dir != gitDir:
		case err != nil:
			return nil, fmt.Errorf("refusing the files a pack of the refs of %s left: %w", workspace.Clone, err)
		}
	}
	var left []string
	for _, name := range []string{"packed-refs.lock", "packed-refs.new"} {
		path, err := leftAtTop(gitDir, name)
		if err != nil {
			return nil, err
		}
		if path != "" {
			left = append(left, path)
		}
	}
	err := walkLocks(jjRefs, "", func(path string, _ fs.DirEntry) error {
		left = append(left, path)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return left, nil
}

// RemoveStaleCacheLocks removes every git lock file in the repository cache's bare repository
// gitDir: the `<file>.lock` a fetch killed mid-update leaves beside a ref, packed-refs, HEAD or the
// shallow file, which blocks every later update of that file, and the packed-refs.new at gitDir's
// top that a git killed while it wrote packed-refs leaves, which blocks every later write of
// packed-refs, the fetch's prune of a packed ref among them (removeLocksUnder). It also removes the
// `tmp_pack_*` and `tmp_idx_*` files a transfer killed mid-pack leaves under objects/pack: git
// writes a received pack under such a name and renames it once whole, so one left there is a pack
// that never arrived, which nothing reads. No other object is touched. Each removal is logged with
// the file's path and age, and one it cannot remove is an error naming it. The cache's only writer
// is Fetch, called by its process under the `maint` mutex, which also keeps its repack from running
// beside a fetch (repocache's refresh), so no lock, transfer or repack there is live when Fetch
// starts.
func RemoveStaleCacheLocks(gitDir string, now time.Time, log func(string)) error {
	why := "the repository cache's only writer is the fetch now starting"
	if err := removeLocksUnder(gitDir, now, log, why); err != nil {
		return err
	}
	// The partial packs are looked for only where git writes them, and only when none of gitDir,
	// objects and objects/pack is a link: a glob follows one, and would remove files outside the
	// cache. Fetch removes a cache with a linked directory before this runs (OwnCacheRepository's
	// foreignCache), and the check stands so that this sweep alone never follows one either.
	pack := filepath.Join(gitDir, "objects", "pack")
	for _, dir := range []string{gitDir, filepath.Dir(pack), pack} {
		if info, err := os.Lstat(dir); err != nil || !info.IsDir() {
			return nil
		}
	}
	partial, err := filepath.Glob(filepath.Join(pack, "tmp_*"))
	if err != nil {
		return err
	}
	for _, path := range partial {
		info, err := os.Lstat(path)
		if err != nil {
			return fmt.Errorf("read the partial pack %s: %w", path, err)
		}
		if !info.Mode().IsRegular() {
			continue
		}
		if err := os.Remove(path); err != nil {
			return fmt.Errorf("remove the partial pack %s: %w", path, err)
		}
		log(fmt.Sprintf("removed the partial pack %s, last written %s ago: %s", path, now.Sub(info.ModTime()).Round(time.Second), why))
	}
	return nil
}

// walkLocks visits every `*.lock` file under dir but those under skip, one subtree it walks over,
// or none when skip is empty. A directory that does not exist holds no locks and is no error, and
// every other error of the walk is answered naming dir.
//
// visit decides what becomes of each lock, and runs inside the walk: a caller that removes there
// keeps what it removed when a later entry's error ends the walk.
func walkLocks(dir, skip string, visit func(path string, entry fs.DirEntry) error) error {
	return filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		switch {
		case errors.Is(err, fs.ErrNotExist) && path == dir:
			return nil
		case err != nil:
			return fmt.Errorf("look for stale git locks in %s: %w", dir, err)
		case entry.IsDir() && skip != "" && path == skip:
			return fs.SkipDir
		case entry.IsDir() || !strings.HasSuffix(entry.Name(), ".lock"):
			return nil
		}
		return visit(path, entry)
	})
}

// removeLocksUnder removes every `*.lock` file under dir, and then dir's own packed-refs.new, which
// a git killed while it wrote packed-refs leaves and which blocks every later write of packed-refs,
// a fetch's prune of a packed ref among them, as a lock does. It logs each removal with its age and
// why no process can hold the file. Only dir's top-level packed-refs.new counts, when it is there
// and no directory: a ref named refs/heads/packed-refs.new is a ref, and stays. A dir that is a
// symlink, or no directory at all, has nothing removed under it: the walk descends into no link,
// and the read of packed-refs.new through dir follows the walk's rule, so neither removes a file
// of the directory a link names. It removes inside the walk, so a walk that ends on a later error
// leaves removed what it had already removed.
func removeLocksUnder(dir string, now time.Time, log func(string), why string) error {
	err := walkLocks(dir, "", func(path string, _ fs.DirEntry) error {
		return removeStaleLock(path, now, log, why)
	})
	if err != nil {
		return err
	}
	switch info, err := os.Lstat(dir); {
	case errors.Is(err, fs.ErrNotExist), err == nil && !info.IsDir():
		return nil
	case err != nil:
		return fmt.Errorf("look for a left packed-refs.new in %s: %w", dir, err)
	}
	left, err := leftAtTop(dir, "packed-refs.new")
	if err != nil || left == "" {
		return err
	}
	return removeStaleLock(left, now, log, why)
}

// leftAtTop is the file name at the top of gitDir where it is there and no directory, and ""
// where it is not: the packed-refs.lock or packed-refs.new a git that a signal ended can leave
// there. Only that one path counts, so a ref of the same name under refs is never answered. A read
// that fails for another reason than a missing file is an error naming name and gitDir.
func leftAtTop(gitDir, name string) (string, error) {
	path := filepath.Join(gitDir, name)
	switch info, err := os.Lstat(path); {
	case err == nil && !info.IsDir():
		return path, nil
	case err != nil && !errors.Is(err, fs.ErrNotExist):
		return "", fmt.Errorf("look for a left %s in %s: %w", name, gitDir, err)
	}
	return "", nil
}

// removeStaleLock removes one stale lock file and writes its line: the path, how long before now
// it was last written, rounded to the second as the rest of this tree prints a duration, and why
// no process can be holding it, which is the caller's to say. A read or a removal that fails is
// an error naming the file, and it fails the work that asked for the removal: the issue pod's
// provisioning, the cache's fetch or the review clone's provisioning.
//
// Both of its callers remove stale locks under repositories of their own: removeLocksUnder under
// the repository cache's (RemoveStaleCacheLocks) and a review clone's (refreshReviewClone), and
// RemoveStaleGitLocks under the issue clone's (the list GitLocksOf answers).
// It is written once: a second copy would take a change to one of the three texts here — the line
// an operator greps for and the two failures — and leave the other copy as it was.
func removeStaleLock(path string, now time.Time, log func(string), why string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("read the stale git lock %s: %w", path, err)
	}
	if err := os.Remove(path); err != nil {
		return fmt.Errorf("remove the stale git lock %s: %w", path, err)
	}
	log(fmt.Sprintf("removed the stale git lock %s, last written %s ago: %s", path, now.Sub(info.ModTime()).Round(time.Second), why))
	return nil
}

package workspace

import (
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/fixturegit"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/testwait"
)

// The init container's sweep (RemoveStaleGitLocks) reads the clone through the same walk as the
// launcher's (GitLocksOf), so an entry whose gitdir it cannot read is decided the same way: a
// sibling's is passed over without a line and fails nothing, even one it may not open at all,
// and the workspace's own — the entry its .git names — is a line naming the entry and the cause,
// its locks left, while every other lock of the clone is removed and the provisioning goes on.
func TestRemoveStaleGitLocksSweepsPastAnUnreadableWorktreeEntry(t *testing.T) {
	t.Parallel()
	located, err := Location(t.TempDir(), ghrepo.MustParse("acme/widgets"), "infra-1")
	if err != nil {
		t.Fatal(err)
	}
	gitDir := filepath.Join(located.Clone, ".git")
	own := filepath.Join(gitDir, "worktrees", "infra-1")
	sibling := filepath.Join(gitDir, "worktrees", "infra-2")
	for _, dir := range []string{own, sibling, located.Dir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	write := func(path, content string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(located.Dir, ".git"), "gitdir: "+own+"\n")
	gitdir := filepath.Join(own, "gitdir")
	if err := syscall.Mkfifo(gitdir, 0o600); err != nil {
		t.Fatal(err)
	}
	siblingGitdir := filepath.Join(sibling, "gitdir")
	write(siblingGitdir, filepath.Join(filepath.Dir(located.Dir), "infra-2", ".git")+"\n")
	if err := os.Chmod(siblingGitdir, 0); err != nil {
		t.Fatal(err)
	}
	if file, err := os.Open(siblingGitdir); err == nil {
		_ = file.Close()
		t.Fatalf("%s is readable at mode 000, so this row would prove nothing (is the test running as root?)", siblingGitdir)
	}
	stale := filepath.Join(gitDir, "index.lock")
	entryLock := filepath.Join(own, "index.lock")
	write(stale, "stale")
	write(entryLock, "stale")

	var lines []string
	if err := RemoveStaleGitLocks(located, time.Now(), func(line string) { lines = append(lines, line) }); err != nil {
		t.Fatalf("the sweep failed the provisioning: %v", err)
	}
	if _, err := os.Lstat(stale); !os.IsNotExist(err) {
		t.Fatalf("the sweep left %s (%v); its lines:\n%s", stale, err, strings.Join(lines, "\n"))
	}
	if _, err := os.Lstat(entryLock); err != nil {
		t.Fatalf("the sweep removed %s, under an entry it could not read (%v); its lines:\n%s", entryLock, err, strings.Join(lines, "\n"))
	}
	want := "swept only the git directory of the workspace " + located.Dir + "'s clone: the git worktree entry " +
		own + ", which " + filepath.Join(located.Dir, ".git") + " names, cannot be read: " + gitdir + " is a fifo"
	if len(lines) != 2 || lines[1] != want {
		t.Fatalf("the sweep wrote:\n%s\nwant a removal line, then:\n%s", strings.Join(lines, "\n"), want)
	}
	if strings.Contains(strings.Join(lines, "\n"), sibling) {
		t.Fatalf("the sweep wrote a line naming the sibling entry it skips:\n%s", strings.Join(lines, "\n"))
	}
}

// When no entry's gitdir names the workspace and its .git names no entry it can take (case B of
// gitWorktreeEntries' table), or names a sibling's entry whose gitdir names that sibling (case D),
// the init container's sweep removes the git directory's locks, keeps every entry's, writes one
// line saying why and fails nothing. The .git only chooses that line: the sibling it names keeps
// its lock.
func TestRemoveStaleGitLocksSaysWhyNoEntryIsTheWorkspaces(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name    string
		pointer func(sibling string) string
		why     func(dir, sibling string) string
	}{
		{
			name:    "a .git that names no entry (B)",
			pointer: func(string) string { return "ref: refs/heads/main\n" },
			why: func(dir, _ string) string {
				return "no git worktree entry's gitdir names the workspace " + dir + ", and its .git, which would name its entry, names none: " +
					dir + "/.git names no git worktree: \"ref: refs/heads/main\\n\""
			},
		},
		{
			name:    "a .git that names a sibling's entry (D)",
			pointer: func(sibling string) string { return "gitdir: " + sibling + "\n" },
			why: func(dir, sibling string) string {
				return "no git worktree entry's gitdir names the workspace " + dir + ", not even that of the entry " + sibling + ", which its .git names"
			},
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			located, err := Location(t.TempDir(), ghrepo.MustParse("acme/widgets"), "infra-1")
			if err != nil {
				t.Fatal(err)
			}
			gitDir := filepath.Join(located.Clone, ".git")
			own := filepath.Join(gitDir, "worktrees", "infra-1")
			sibling := filepath.Join(gitDir, "worktrees", "infra-2")
			for _, dir := range []string{own, sibling, located.Dir} {
				if err := os.MkdirAll(dir, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			write := func(path, content string) {
				t.Helper()
				if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			// The workspace's own entry has no gitdir, so no entry's names the workspace.
			write(filepath.Join(sibling, "gitdir"), filepath.Join(filepath.Dir(located.Dir), "infra-2", ".git")+"\n")
			write(filepath.Join(located.Dir, ".git"), row.pointer(sibling))
			stale := filepath.Join(gitDir, "index.lock")
			kept := []string{filepath.Join(own, "index.lock"), filepath.Join(sibling, "index.lock")}
			for _, path := range append([]string{stale}, kept...) {
				write(path, "stale")
			}

			var lines []string
			if err := RemoveStaleGitLocks(located, time.Now(), func(line string) { lines = append(lines, line) }); err != nil {
				t.Fatalf("the sweep failed the provisioning: %v", err)
			}
			if _, err := os.Lstat(stale); !os.IsNotExist(err) {
				t.Fatalf("the sweep left %s (%v); its lines:\n%s", stale, err, strings.Join(lines, "\n"))
			}
			for _, path := range kept {
				if _, err := os.Lstat(path); err != nil {
					t.Fatalf("the sweep removed %s, under an entry whose gitdir names no workspace of its own (%v); its lines:\n%s", path, err, strings.Join(lines, "\n"))
				}
			}
			want := "swept only the git directory of the workspace " + located.Dir + "'s clone: " + row.why(located.Dir, sibling)
			if len(lines) != 2 || lines[1] != want {
				t.Fatalf("the sweep wrote:\n%s\nwant a removal line, then:\n%s", strings.Join(lines, "\n"), want)
			}
		})
	}
}

// The init container sweeps before it provisions anything, so on a fresh disk there is no clone
// and no workspace: the last row of gitWorktreeEntries' table, which has no locks and writes no
// line, rather than a line every new pod would write about a workspace not yet made.
func TestRemoveStaleGitLocksSaysNothingOfADiskWithNoClone(t *testing.T) {
	t.Parallel()
	located, err := Location(t.TempDir(), ghrepo.MustParse("acme/widgets"), "infra-1")
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	if err := RemoveStaleGitLocks(located, time.Now(), func(line string) { lines = append(lines, line) }); err != nil {
		t.Fatalf("the sweep failed the provisioning: %v", err)
	}
	if len(lines) != 0 {
		t.Fatalf("the sweep of a disk with no clone wrote:\n%s", strings.Join(lines, "\n"))
	}
}

// A first attempt the kubelet retries can leave a clone and no workspace yet: killed after it made
// the clone and before it added the workspace. The retry's sweep removes the clone's locks, and
// writes no line saying it swept only the git directory: the workspace's .git cannot be read only
// because the workspace is not made yet (the row above the last of gitWorktreeEntries' table).
func TestRemoveStaleGitLocksSaysNothingOfAWorkspaceNotYetMade(t *testing.T) {
	t.Parallel()
	located, err := Location(t.TempDir(), ghrepo.MustParse("acme/widgets"), "infra-1")
	if err != nil {
		t.Fatal(err)
	}
	gitDir := filepath.Join(located.Clone, ".git")
	if err := os.MkdirAll(gitDir, 0o755); err != nil {
		t.Fatal(err)
	}
	stale := filepath.Join(gitDir, "index.lock")
	if err := os.WriteFile(stale, []byte("stale"), 0o644); err != nil {
		t.Fatal(err)
	}
	var lines []string
	if err := RemoveStaleGitLocks(located, time.Now(), func(line string) { lines = append(lines, line) }); err != nil {
		t.Fatalf("the sweep failed the provisioning: %v", err)
	}
	if _, err := os.Lstat(stale); !os.IsNotExist(err) {
		t.Fatalf("the sweep left %s (%v); its lines:\n%s", stale, err, strings.Join(lines, "\n"))
	}
	if len(lines) != 1 || !strings.HasPrefix(lines[0], "removed the stale git lock "+stale) {
		t.Fatalf("the sweep of a clone whose workspace is not made yet wrote:\n%s\nwant its removal line alone", strings.Join(lines, "\n"))
	}
}

// A git killed while it wrote packed-refs leaves packed-refs.new beside it, and every later write
// of packed-refs then fails on it (`unable to create file …/packed-refs.new: File exists`). The
// init container's sweep removes one as it removes a lock, with the same line; a ref named
// refs/heads/packed-refs.new is a ref, and it stays. One the sweep cannot remove fails the
// provisioning with an error naming it, as a lock does.
func TestRemoveStaleGitLocksRemovesALeftPackedRefsNew(t *testing.T) {
	t.Parallel()
	clone := func(t *testing.T) (located Workspace, left, ref string) {
		t.Helper()
		located, err := Location(t.TempDir(), ghrepo.MustParse("acme/widgets"), "infra-1")
		if err != nil {
			t.Fatal(err)
		}
		gitDir := filepath.Join(located.Clone, ".git")
		heads := filepath.Join(gitDir, "refs", "heads")
		if err := os.MkdirAll(heads, 0o755); err != nil {
			t.Fatal(err)
		}
		left, ref = filepath.Join(gitDir, "packed-refs.new"), filepath.Join(heads, "packed-refs.new")
		if err := os.WriteFile(left, nil, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(ref, []byte(strings.Repeat("1", 40)+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		return located, left, ref
	}

	located, left, ref := clone(t)
	var lines []string
	if err := RemoveStaleGitLocks(located, time.Now(), func(line string) { lines = append(lines, line) }); err != nil {
		t.Fatalf("the sweep failed the provisioning: %v", err)
	}
	if _, err := os.Lstat(left); !os.IsNotExist(err) {
		t.Fatalf("the sweep left %s (%v); its lines:\n%s", left, err, strings.Join(lines, "\n"))
	}
	if _, err := os.Lstat(ref); err != nil {
		t.Fatalf("the sweep removed the ref %s (%v); its lines:\n%s", ref, err, strings.Join(lines, "\n"))
	}
	if len(lines) != 1 || !strings.HasPrefix(lines[0], "removed the stale git lock "+left+",") {
		t.Fatalf("the sweep wrote:\n%s\nwant the removal line of %s alone", strings.Join(lines, "\n"), left)
	}

	t.Run("one it cannot remove fails the provisioning naming it", func(t *testing.T) {
		t.Parallel()
		if os.Geteuid() == 0 {
			t.Skip("root removes a file from a directory it may not write, so no removal fails here")
		}
		located, left, _ := clone(t)
		gitDir := filepath.Dir(left)
		if err := os.Chmod(gitDir, 0o555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(gitDir, 0o755) })
		err := RemoveStaleGitLocks(located, time.Now(), func(string) {})
		if err == nil || !strings.Contains(err.Error(), "remove the stale git lock "+left) {
			t.Fatalf("a packed-refs.new the sweep could not remove answered %v, want an error naming it", err)
		}
	})
}

// A git killed while it wrote packed-refs leaves packed-refs.new beside it, and every later write
// of packed-refs then fails on it, the prune of a fetch into the repository cache among them. The
// cache's sweep before that fetch removes one at the top of the bare repository as it removes a
// lock, at any age and with the same line, and git then writes packed-refs again; a ref named
// refs/heads/packed-refs.new is a ref, and it stays. One the sweep cannot remove fails the fetch
// with an error naming it, as a lock does.
func TestRemoveStaleCacheLocksRemovesALeftPackedRefsNew(t *testing.T) {
	t.Parallel()
	cache := func(t *testing.T) (setup fixturegit.Runner, gitDir, left, commit string) {
		t.Helper()
		root := t.TempDir()
		setup = fixturegit.Isolated(t, filepath.Join(root, "home"))
		gitDir = filepath.Join(root, "widgets.git")
		setup.Run(root, fixturegit.InitBare(gitDir, "main")...)
		// The runner gives git no standard input, so mktree writes the empty tree.
		tree := setup.Run(gitDir, "git", "mktree")
		commit = setup.Run(gitDir, "git", "commit-tree", "-m", "base", tree)
		for _, ref := range []string{"refs/heads/main", "refs/heads/packed-refs.new"} {
			setup.Run(gitDir, "git", "update-ref", ref, commit)
		}
		left = filepath.Join(gitDir, "packed-refs.new")
		if err := os.WriteFile(left, nil, 0o644); err != nil {
			t.Fatal(err)
		}
		return setup, gitDir, left, commit
	}

	setup, gitDir, left, commit := cache(t)
	if said, err := setup.Try(gitDir, "git", "pack-refs", "--all"); err == nil || !strings.Contains(said, "packed-refs.new: File exists") {
		t.Fatalf("git pack-refs beside the left %s answered %v:\n%s\nwant it refused on that file", left, err, said)
	}
	var lines []string
	if err := RemoveStaleCacheLocks(gitDir, time.Now(), func(line string) { lines = append(lines, line) }); err != nil {
		t.Fatalf("the cache's sweep failed: %v", err)
	}
	if _, err := os.Lstat(left); !os.IsNotExist(err) {
		t.Fatalf("the cache's sweep left %s (%v); its lines:\n%s", left, err, strings.Join(lines, "\n"))
	}
	if len(lines) != 1 || !strings.HasPrefix(lines[0], "removed the stale git lock "+left+",") {
		t.Fatalf("the cache's sweep wrote:\n%s\nwant the removal line of %s alone", strings.Join(lines, "\n"), left)
	}
	if at := setup.Run(gitDir, "git", "rev-parse", "--verify", "refs/heads/packed-refs.new"); at != commit {
		t.Fatalf("after the cache's sweep the ref refs/heads/packed-refs.new stands at %q, want %s", at, commit)
	}
	setup.Run(gitDir, "git", "pack-refs", "--all")

	t.Run("one it cannot remove fails the fetch naming it", func(t *testing.T) {
		t.Parallel()
		if os.Geteuid() == 0 {
			t.Skip("root removes a file from a directory it may not write, so no removal fails here")
		}
		_, gitDir, left, _ := cache(t)
		if err := os.Chmod(gitDir, 0o555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(gitDir, 0o755) })
		err := RemoveStaleCacheLocks(gitDir, time.Now(), func(string) {})
		if err == nil || !strings.Contains(err.Error(), "remove the stale git lock "+left) {
			t.Fatalf("a packed-refs.new the cache's sweep could not remove answered %v, want an error naming it", err)
		}
	})

	// The walk descends into no link, and the read of packed-refs.new follows the walk's rule: a
	// gitDir that is itself a symlink has nothing removed through it, neither a lock nor the
	// packed-refs.new of the directory the link names, and that is no error.
	t.Run("a gitDir that is a symlink has nothing removed through it", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		named := filepath.Join(root, "elsewhere")
		if err := os.Mkdir(named, 0o755); err != nil {
			t.Fatal(err)
		}
		kept := []string{filepath.Join(named, "HEAD.lock"), filepath.Join(named, "packed-refs.new")}
		for _, path := range kept {
			if err := os.WriteFile(path, nil, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		link := filepath.Join(root, "widgets.git")
		if err := os.Symlink(named, link); err != nil {
			t.Fatal(err)
		}
		var lines []string
		if err := RemoveStaleCacheLocks(link, time.Now(), func(line string) { lines = append(lines, line) }); err != nil {
			t.Fatalf("the cache's sweep of %s, a symlink, failed: %v", link, err)
		}
		for _, path := range kept {
			if info, err := os.Lstat(path); err != nil || !info.Mode().IsRegular() {
				t.Errorf("the cache's sweep of %s, a symlink, did not leave %s in place (%v); its lines:\n%s", link, path, err, strings.Join(lines, "\n"))
			}
		}
		if len(lines) != 0 {
			t.Errorf("the cache's sweep of %s, a symlink, wrote:\n%s\nwant no line", link, strings.Join(lines, "\n"))
		}
	})
}

// packLayout is a workspace and its clone where Location puts them, each a directory, with the
// clone's .git one: the layout the guard holds the launcher's pack to.
func packLayout(t *testing.T) Workspace {
	t.Helper()
	located, err := Location(t.TempDir(), ghrepo.MustParse("acme/widgets"), "infra-1")
	if err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{filepath.Join(located.Clone, ".git"), located.Dir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return located
}

// linkedAside moves path aside and leaves a symlink to it in its place, as a role that can write
// the volume could, and answers the link.
func linkedAside(t *testing.T, path string) string {
	t.Helper()
	moved := filepath.Join(t.TempDir(), "moved")
	if err := os.Rename(path, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(moved, path); err != nil {
		t.Fatal(err)
	}
	return path
}

// fifoBound is how long a call over a planted fifo may take to answer: one that opens nothing it
// can wait on answers in well under a millisecond, so 5 s is far past what a loaded machine adds
// and far short of the test binary's deadline.
const fifoBound = 5 * time.Second

// answersWithin runs call, what it is, and fails the test when it has not returned within
// fifoBound: a call that opened the fifo at fifo plainly would wait there for its other end for
// as long as none came, and that wait is the failure. Before the row fails, the fifo gets both
// ends for a moment, which lets such an open return, and the call is joined, so it is not left
// waiting past its test. A path that is no fifo gets nothing.
func answersWithin(t *testing.T, fifo, what string, call func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); call() }()
	timer := time.NewTimer(fifoBound)
	defer timer.Stop()
	select {
	case <-done:
		return
	case <-timer.C:
	}
	if info, err := os.Lstat(fifo); err == nil && info.Mode()&os.ModeNamedPipe != 0 {
		// For reading and writing, which on Linux opens a fifo at once and lets an open of it
		// for either return.
		if ends, err := os.OpenFile(fifo, os.O_RDWR|syscall.O_NONBLOCK, 0); err == nil {
			_ = ends.Close()
		}
	}
	testwait.Receive(t, what+" once the fifo "+fifo+" had had both ends", done)
	t.Fatalf("%s did not return within %s while %s had no other end: it waited on the fifo", what, fifoBound, fifo)
}

// PackRefsCommand, the launcher's pack of the loose refs under refs/jj, answers its command only
// once the layout guard holds the workspace and its clone to the layout, and a clone's .git to a
// directory git made: a symlink at any of them is refused before anything is answered, so no pack
// runs in a directory a role pointed it at. So is a symlink at .git/refs, at .git/refs/jj and at
// any entry under refs/jj, which git would follow while it reads loose refs and through which its
// prune would delete files, and a symlink or anything else that is no directory (a fifo or a
// regular file) at .git/objects and at .git/objects/info, through which the guard would read
// objects/info/alternates. So is each other path git resolves for the pack that would lead it
// outside the git directory or have it wait: a packed-refs, HEAD, config or
// objects/info/alternates that is there and no regular file (each symlink names a missing path
// outside, which a check that followed it would take for no file at all), a commondir of any
// kind, and a configuration with a line that names refstorage other than as "\trefstorage =
// files", git's own reftable configuration among them; each refusal names the path, and the line
// for a configuration, and comes within fifoBound, so no check waits on a fifo there. A sound
// layout answers the arguments after the program, the environment git runs in (no configuration
// of the system's or the user's, and no lazy fetch), and the clone; so does one with no config,
// one whose config sets refstorage to files, and a clone git made, with a regular packed-refs and
// alternates beside its HEAD and config.
func TestPackRefsCommandRefusesASymlinkedLayout(t *testing.T) {
	t.Parallel()

	t.Run("a sound layout answers the command", func(t *testing.T) {
		t.Parallel()
		ws := packLayout(t)
		args, env, dir, err := PackRefsCommand(ws)
		if err != nil {
			t.Fatal(err)
		}
		wantArgs := []string{"--git-dir=" + filepath.Join(ws.Clone, ".git"), "--no-pager", "-c", "core.hooksPath=/dev/null", "-c", "core.fsmonitor=false", "-c", "core.sharedRepository=false", "-c", "core.packedRefsTimeout=1000", "-c", "core.filesRefLockTimeout=100", "pack-refs", "--include", "refs/jj/*"}
		wantEnv := []string{"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1", "GIT_NO_LAZY_FETCH=1"}
		if !slices.Equal(args, wantArgs) || !slices.Equal(env, wantEnv) || dir != ws.Clone {
			t.Fatalf("PackRefsCommand = %q, %q, %q; want %q, %q, %q", args, env, dir, wantArgs, wantEnv, ws.Clone)
		}
		// The environment is the caller's to append to: a change to it reaches no later command.
		env[0] = "GIT_CONFIG_GLOBAL=" + filepath.Join(t.TempDir(), "gitconfig")
		if _, again, _, err := PackRefsCommand(ws); err != nil || !slices.Equal(again, wantEnv) {
			t.Fatalf("PackRefsCommand after a caller changed its environment answered %q (%v), want %q", again, err, wantEnv)
		}
	})

	// underGit makes the directory name under the clone's .git and moves it aside behind a link.
	underGit := func(name string) func(*testing.T, Workspace) string {
		return func(t *testing.T, ws Workspace) string {
			path := filepath.Join(ws.Clone, ".git", filepath.FromSlash(name))
			if err := os.MkdirAll(path, 0o755); err != nil {
				t.Fatal(err)
			}
			return linkedAside(t, path)
		}
	}
	for name, plant := range map[string]func(*testing.T, Workspace) string{
		"a clone that is a symlink":                    func(t *testing.T, ws Workspace) string { return linkedAside(t, ws.Clone) },
		"a workspace that is a symlink":                func(t *testing.T, ws Workspace) string { return linkedAside(t, ws.Dir) },
		"a .git that is a symlink":                     func(t *testing.T, ws Workspace) string { return linkedAside(t, filepath.Join(ws.Clone, ".git")) },
		"a .git/refs that is a symlink":                underGit("refs"),
		"a .git/refs/jj that is a symlink":             underGit("refs/jj"),
		"a directory under .git/refs/jj that is one":   underGit("refs/jj/keep"),
		"a deeper directory under refs/jj that is one": underGit("refs/jj/keep/sub"),
		"a .git/objects that is a symlink":             underGit("objects"),
		"a .git/objects/info that is a symlink":        underGit("objects/info"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ws := packLayout(t)
			link := plant(t, ws)
			args, env, dir, err := PackRefsCommand(ws)
			if err == nil || !strings.Contains(err.Error(), link+" is a symlink") {
				t.Fatalf("PackRefsCommand over %s answered %v, want a refusal naming the link", link, err)
			}
			if args != nil || env != nil || dir != "" {
				t.Fatalf("a refused PackRefsCommand answered %q, %q, %q beside its refusal", args, env, dir)
			}
		})
	}

	gitPath := func(ws Workspace, name string) string {
		return filepath.Join(ws.Clone, ".git", filepath.FromSlash(name))
	}
	// at makes the directory name is in under the clone's .git, and answers its path.
	at := func(t *testing.T, ws Workspace, name string) string {
		path := gitPath(ws, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		return path
	}
	symlinkAt := func(name string) func(*testing.T, Workspace) (string, string) {
		return func(t *testing.T, ws Workspace) (string, string) {
			path := at(t, ws, name)
			if err := os.Symlink(filepath.Join(t.TempDir(), "missing"), path); err != nil {
				t.Fatal(err)
			}
			return path, path + " is a symlink"
		}
	}
	fifoAt := func(name string) func(*testing.T, Workspace) (string, string) {
		return func(t *testing.T, ws Workspace) (string, string) {
			path := at(t, ws, name)
			if err := syscall.Mkfifo(path, 0o644); err != nil {
				t.Fatal(err)
			}
			return path, path + " is a fifo"
		}
	}
	fifoNotDirAt := func(name string) func(*testing.T, Workspace) (string, string) {
		return func(t *testing.T, ws Workspace) (string, string) {
			path := at(t, ws, name)
			if err := os.RemoveAll(path); err != nil {
				t.Fatal(err)
			}
			if err := syscall.Mkfifo(path, 0o644); err != nil {
				t.Fatal(err)
			}
			return path, path + " is no directory"
		}
	}
	fileNotDirAt := func(name string) func(*testing.T, Workspace) (string, string) {
		return func(t *testing.T, ws Workspace) (string, string) {
			path := at(t, ws, name)
			if err := os.RemoveAll(path); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte("not a directory\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			return path, path + " is no directory"
		}
	}
	directoryAt := func(name string) func(*testing.T, Workspace) (string, string) {
		return func(t *testing.T, ws Workspace) (string, string) {
			path := at(t, ws, name)
			if err := os.Mkdir(path, 0o755); err != nil {
				t.Fatal(err)
			}
			return path, path + " is a directory"
		}
	}
	configLine := func(config string, line int) func(*testing.T, Workspace) (string, string) {
		return func(t *testing.T, ws Workspace) (string, string) {
			path := at(t, ws, "config")
			if err := os.WriteFile(path, []byte(config), 0o644); err != nil {
				t.Fatal(err)
			}
			return path, "line " + strconv.Itoa(line) + " of " + path + " names refstorage"
		}
	}
	for _, row := range []struct {
		name string
		// plant leaves what the guard refuses in a sound layout, and answers the path the call
		// may wait on and what the refusal must say.
		plant func(t *testing.T, ws Workspace) (path, want string)
	}{
		{"a packed-refs that is a symlink", symlinkAt("packed-refs")},
		{"a packed-refs that is a fifo", fifoAt("packed-refs")},
		{"a packed-refs that is a directory", directoryAt("packed-refs")},
		{"a HEAD that is a symlink", symlinkAt("HEAD")},
		{"a HEAD that is a fifo", fifoAt("HEAD")},
		{"a config that is a symlink", symlinkAt("config")},
		{"a config that is a fifo", fifoAt("config")},
		{"an objects that is a fifo", fifoNotDirAt("objects")},
		{"an objects that is a regular file", fileNotDirAt("objects")},
		{"an objects/info that is a fifo", fifoNotDirAt("objects/info")},
		{"an objects/info that is a regular file", fileNotDirAt("objects/info")},
		{"an objects/info/alternates that is a symlink", symlinkAt("objects/info/alternates")},
		{"an objects/info/alternates that is a fifo", fifoAt("objects/info/alternates")},
		{"a commondir that is a file", func(t *testing.T, ws Workspace) (string, string) {
			path := at(t, ws, "commondir")
			if err := os.WriteFile(path, []byte(t.TempDir()+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			return path, path + " is a file"
		}},
		{"a commondir that is a directory", directoryAt("commondir")},
		{"a commondir that is a symlink", symlinkAt("commondir")},
		{"a config naming reftable under [extensions]", configLine("[extensions]\n\trefstorage = reftable\n", 2)},
		{"a config naming reftable on its section's line", configLine("[extensions]refstorage=reftable\n", 1)},
		{"a config naming reftable in another case and quoted", configLine("[core]\n\tbare = false\n[extensions]\n\trefStorage = \"reftable\"\n", 4)},
		{"a config naming files with a comment after it", configLine("[extensions]\n\trefstorage = files ; x\n", 2)},
		{"a clone git made with the reftable store", func(t *testing.T, ws Workspace) (string, string) {
			fixturegit.Isolated(t, t.TempDir()).Run(ws.Clone, slices.Concat(fixturegit.InitWorkTree("", ""), []string{"--ref-format=reftable", ws.Clone})...)
			path := gitPath(ws, "config")
			config, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			line := slices.Index(strings.Split(string(config), "\n"), "\trefstorage = reftable")
			if line < 0 {
				t.Fatalf("git init --ref-format=reftable wrote no line naming the reftable store:\n%s", config)
			}
			return path, "line " + strconv.Itoa(line+1) + " of " + path + " names refstorage"
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			ws := packLayout(t)
			path, want := row.plant(t, ws)
			var args, env []string
			var dir string
			var err error
			answersWithin(t, path, "PackRefsCommand over "+path, func() { args, env, dir, err = PackRefsCommand(ws) })
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("PackRefsCommand over %s answered %v, want a refusal saying %q", path, err, want)
			}
			if args != nil || env != nil || dir != "" {
				t.Fatalf("a refused PackRefsCommand answered %q, %q, %q beside its refusal", args, env, dir)
			}
		})
	}

	for _, row := range []struct {
		name  string
		plant func(t *testing.T, ws Workspace)
	}{
		{"a config that sets refstorage to files", func(t *testing.T, ws Workspace) {
			if err := os.WriteFile(gitPath(ws, "config"), []byte("[core]\n\trepositoryformatversion = 1\n[extensions]\n\trefstorage = files\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}},
		{"a clone git made, with a regular packed-refs and alternates", func(t *testing.T, ws Workspace) {
			fixturegit.Isolated(t, t.TempDir()).Run(ws.Clone, fixturegit.InitWorkTree(ws.Clone, "")...)
			for name, content := range map[string]string{
				"packed-refs":             "# pack-refs with: peeled fully-peeled sorted \n",
				"objects/info/alternates": t.TempDir() + "\n",
			} {
				if err := os.WriteFile(at(t, ws, name), []byte(content), 0o644); err != nil {
					t.Fatal(err)
				}
			}
		}},
	} {
		t.Run(row.name+" answers the command", func(t *testing.T) {
			t.Parallel()
			ws := packLayout(t)
			row.plant(t, ws)
			for _, name := range []string{"HEAD", "config", "packed-refs", "objects/info/alternates"} {
				if info, err := os.Lstat(gitPath(ws, name)); err == nil && !info.Mode().IsRegular() {
					t.Fatalf("the row's %s is a %v, want a regular file or none", name, info.Mode())
				}
			}
			var dir string
			var err error
			answersWithin(t, gitPath(ws, "config"), "PackRefsCommand", func() { _, _, dir, err = PackRefsCommand(ws) })
			if err != nil || dir != ws.Clone {
				t.Fatalf("PackRefsCommand answered %q, %v; want the clone %q", dir, err, ws.Clone)
			}
		})
	}

	t.Run("no workspace at all", func(t *testing.T) {
		t.Parallel()
		if _, _, _, err := PackRefsCommand(Workspace{}); err == nil {
			t.Fatal("PackRefsCommand answered a command for no workspace, which no guard held")
		}
	})
}

// KeepPackDirectories makes refs, refs/jj and refs/jj/keep where they are missing and writes the
// dot-file in refs/jj/keep, leaves a dot-file already there with its content, and writes nothing
// through a link: a .git, a refs, a refs/jj, a refs/jj/keep, or a dot-file, that is a symlink is
// refused and what it names stays as it was, a directory moved aside behind the link getting no
// dot-file. A dot-file that is a fifo or a directory is refused too, and stays what it was; the
// fifo's refusal comes within fifoBound, since a plain open of it for writing would wait for a
// reader for as long as none came.
func TestKeepPackDirectoriesFollowsNoLink(t *testing.T) {
	t.Parallel()
	keepOf := func(ws Workspace) string { return filepath.Join(ws.Clone, ".git", "refs", "jj", "keep") }

	t.Run("a clone with no refs gets the directories and the dot-file", func(t *testing.T) {
		t.Parallel()
		ws := packLayout(t)
		if err := KeepPackDirectories(ws); err != nil {
			t.Fatal(err)
		}
		if info, err := os.Lstat(filepath.Join(keepOf(ws), PackKeepFile)); err != nil || !info.Mode().IsRegular() {
			t.Fatalf("KeepPackDirectories left no regular %s (%v)", PackKeepFile, err)
		}
	})

	t.Run("a refs/jj with no keep gets keep and the dot-file", func(t *testing.T) {
		t.Parallel()
		ws := packLayout(t)
		if err := os.MkdirAll(filepath.Dir(keepOf(ws)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := KeepPackDirectories(ws); err != nil {
			t.Fatal(err)
		}
		if info, err := os.Lstat(filepath.Join(keepOf(ws), PackKeepFile)); err != nil || !info.Mode().IsRegular() {
			t.Fatalf("KeepPackDirectories left no regular %s (%v)", PackKeepFile, err)
		}
	})

	t.Run("a dot-file that is a fifo is refused at once and stays a fifo", func(t *testing.T) {
		t.Parallel()
		ws := packLayout(t)
		dot := filepath.Join(keepOf(ws), PackKeepFile)
		if err := os.MkdirAll(filepath.Dir(dot), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := syscall.Mkfifo(dot, 0o644); err != nil {
			t.Fatal(err)
		}
		var err error
		answersWithin(t, dot, "KeepPackDirectories over the fifo "+dot, func() { err = KeepPackDirectories(ws) })
		if err == nil || !strings.Contains(err.Error(), dot+" is a fifo") {
			t.Fatalf("KeepPackDirectories over the fifo %s answered %v, want a refusal naming it", dot, err)
		}
		if info, err := os.Lstat(dot); err != nil || info.Mode()&os.ModeNamedPipe == 0 {
			t.Fatalf("after KeepPackDirectories the fifo %s is not one (%v, %v)", dot, info, err)
		}
	})

	t.Run("a dot-file that is a directory is refused and stays an empty one", func(t *testing.T) {
		t.Parallel()
		ws := packLayout(t)
		dot := filepath.Join(keepOf(ws), PackKeepFile)
		if err := os.MkdirAll(dot, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := KeepPackDirectories(ws); err == nil || !strings.Contains(err.Error(), dot+" is a directory") {
			t.Fatalf("KeepPackDirectories over the directory %s answered %v, want a refusal naming it", dot, err)
		}
		if entries, err := os.ReadDir(dot); err != nil || len(entries) != 0 {
			t.Fatalf("after KeepPackDirectories the directory %s holds %v (%v), want it empty", dot, entries, err)
		}
	})

	t.Run("a dot-file already there keeps its content", func(t *testing.T) {
		t.Parallel()
		ws := packLayout(t)
		dot := filepath.Join(keepOf(ws), PackKeepFile)
		if err := os.MkdirAll(filepath.Dir(dot), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dot, []byte("kept\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := KeepPackDirectories(ws); err != nil {
			t.Fatal(err)
		}
		if content, err := os.ReadFile(dot); err != nil || string(content) != "kept\n" {
			t.Fatalf("KeepPackDirectories changed the dot-file already there to %q (%v)", content, err)
		}
	})

	// aside moves the directory at path, made where it is missing, aside behind a link, and
	// answers the link and the directory it names.
	aside := func(t *testing.T, path string) (string, string) {
		if err := os.MkdirAll(path, 0o755); err != nil {
			t.Fatal(err)
		}
		link := linkedAside(t, path)
		named, err := os.Readlink(link)
		if err != nil {
			t.Fatal(err)
		}
		return link, named
	}

	for name, plant := range map[string]func(t *testing.T, ws Workspace) (link, named string){
		"a .git that is a symlink": func(t *testing.T, ws Workspace) (string, string) {
			return aside(t, filepath.Join(ws.Clone, ".git"))
		},
		"a refs that is a symlink": func(t *testing.T, ws Workspace) (string, string) {
			return aside(t, filepath.Join(ws.Clone, ".git", "refs"))
		},
		"a refs/jj that is a symlink": func(t *testing.T, ws Workspace) (string, string) {
			return aside(t, filepath.Join(ws.Clone, ".git", "refs", "jj"))
		},
		"a refs/jj/keep that is a symlink": func(t *testing.T, ws Workspace) (string, string) {
			named := filepath.Join(t.TempDir(), "named")
			if err := os.Mkdir(named, 0o755); err != nil {
				t.Fatal(err)
			}
			link := keepOf(ws)
			if err := os.MkdirAll(filepath.Dir(link), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(named, link); err != nil {
				t.Fatal(err)
			}
			return link, named
		},
		"a dot-file that is a symlink": func(t *testing.T, ws Workspace) (string, string) {
			named := filepath.Join(t.TempDir(), "named")
			if err := os.WriteFile(named, []byte("named\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			link := filepath.Join(keepOf(ws), PackKeepFile)
			if err := os.MkdirAll(filepath.Dir(link), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(named, link); err != nil {
				t.Fatal(err)
			}
			return link, named
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ws := packLayout(t)
			link, named := plant(t, ws)
			before, err := os.ReadDir(filepath.Dir(named))
			if err != nil {
				t.Fatal(err)
			}
			if err := KeepPackDirectories(ws); err == nil || !strings.Contains(err.Error(), link+" is a symlink") {
				t.Fatalf("KeepPackDirectories over %s answered %v, want a refusal naming the link", link, err)
			}
			after, err := os.ReadDir(filepath.Dir(named))
			if err != nil {
				t.Fatal(err)
			}
			if len(after) != len(before) {
				t.Fatalf("KeepPackDirectories over %s wrote into the directory the link names: %v, was %v", link, after, before)
			}
			if info, err := os.Stat(named); err == nil && info.Mode().IsRegular() {
				if content, _ := os.ReadFile(named); string(content) != "named\n" {
					t.Fatalf("KeepPackDirectories wrote through the link %s into %s: %q", link, named, content)
				}
			} else if entries, _ := os.ReadDir(named); len(entries) != 0 {
				t.Fatalf("KeepPackDirectories wrote %v through the link %s", entries, link)
			}
		})
	}
}

// PackLeftoversOf, where the launcher reads the files a stopped pack can have left, answers the
// clone's top-level packed-refs.lock and packed-refs.new and every lock under refs/jj, and nothing
// else: no other lock of the clone, no ref, no packed-refs.new that is a directory. It answers
// them only once the layout guard holds the workspace and its clone to the layout, and refuses a
// .git, .git/refs or .git/refs/jj that is a symlink before anything is answered, so no removal
// follows a link a role put there to the locks of a directory outside the clone.
func TestPackLeftoversOfRefusesASymlinkedLayout(t *testing.T) {
	t.Parallel()
	// plant writes an empty file at each of names under the clone's .git, with the directories
	// above it, and answers their paths.
	plant := func(t *testing.T, ws Workspace, names ...string) []string {
		t.Helper()
		paths := make([]string, len(names))
		for i, name := range names {
			paths[i] = filepath.Join(ws.Clone, ".git", filepath.FromSlash(name))
			if err := os.MkdirAll(filepath.Dir(paths[i]), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(paths[i], nil, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		return paths
	}

	t.Run("a sound layout answers the files a pack can leave", func(t *testing.T) {
		t.Parallel()
		ws := packLayout(t)
		// In the order it answers them: the two top-level files, then refs/jj as WalkDir reads it.
		want := plant(t, ws, "packed-refs.lock", "packed-refs.new", "refs/jj/b.lock", "refs/jj/keep/a.lock")
		plant(t, ws, "index.lock", "refs/heads/main.lock", "refs/heads/packed-refs.new", "refs/jj/keep/c")
		got, err := PackLeftoversOf(ws)
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("PackLeftoversOf = %q, %v; want %q", got, err, want)
		}
	})

	t.Run("a missing refs or refs/jj and a packed-refs.new that is a directory answer nothing", func(t *testing.T) {
		t.Parallel()
		ws := packLayout(t)
		gitDir := filepath.Join(ws.Clone, ".git")
		if err := os.Mkdir(filepath.Join(gitDir, "packed-refs.new"), 0o755); err != nil {
			t.Fatal(err)
		}
		if got, err := PackLeftoversOf(ws); err != nil || got != nil {
			t.Fatalf("PackLeftoversOf with no .git/refs = %q, %v; want nothing and no error", got, err)
		}
		plant(t, ws, "refs/heads/main.lock")
		if got, err := PackLeftoversOf(ws); err != nil || got != nil {
			t.Fatalf("PackLeftoversOf with no .git/refs/jj = %q, %v; want nothing and no error", got, err)
		}
	})

	for name, linked := range map[string]func(Workspace) string{
		"a clone that is a symlink":        func(ws Workspace) string { return ws.Clone },
		"a workspace that is a symlink":    func(ws Workspace) string { return ws.Dir },
		"a .git that is a symlink":         func(ws Workspace) string { return filepath.Join(ws.Clone, ".git") },
		"a .git/refs that is a symlink":    func(ws Workspace) string { return filepath.Join(ws.Clone, ".git", "refs") },
		"a .git/refs/jj that is a symlink": func(ws Workspace) string { return filepath.Join(ws.Clone, ".git", "refs", "jj") },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ws := packLayout(t)
			// Files the link then names, each of which a walk through it would answer.
			plant(t, ws, "packed-refs.lock", "refs/jj/keep/a.lock")
			link := linkedAside(t, linked(ws))
			got, err := PackLeftoversOf(ws)
			if err == nil || !strings.Contains(err.Error(), link+" is a symlink") {
				t.Fatalf("PackLeftoversOf over %s answered %v, want a refusal naming the link", link, err)
			}
			if got != nil {
				t.Fatalf("a refused PackLeftoversOf answered %q beside its refusal", got)
			}
		})
	}

	t.Run("no workspace at all", func(t *testing.T) {
		t.Parallel()
		if _, err := PackLeftoversOf(Workspace{}); err == nil {
			t.Fatal("PackLeftoversOf answered files for no workspace, which no guard held")
		}
	})
}

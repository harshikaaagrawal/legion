package workspace

import (
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/fixturegit"
)

// An inventory with two axes: each operation of this package that reads, writes or removes a file
// of a repository's git directory for the pack of refs/jj and the stale-lock sweeps, over each path
// git resolves for a repository and each path the operations open, each redirected outside the
// repository in every way a role that can write the issue's volume could. Every row acts only
// inside the repository and returns within its bound.
//
// The first axis was read from the calls of this package that the pack and the sweeps reach, each
// call that opens, writes or deletes a file (os.Remove, removeStaleLock, an open through rolefile,
// the launcher's removal through decide of what a read answered) and what each reaches:
//
//   - KeepPackDirectories, the write of refs/jj/keep/.keep before each pack (the launcher's sweep);
//   - PackLeftoversOf, the launcher's read of what a stopped pack left, each answer removed as the
//     launcher's cleanup removes it;
//   - GitLocksOf, the launcher's sweep's read, each answer removed as the sweep removes it;
//   - RemoveStaleGitLocks, workspace-init's removal of the same list;
//   - removeLocksUnder on a git directory, as the review clone's refresh calls it on its .git;
//   - RemoveStaleCacheLocks, removeLocksUnder and the removal of objects/pack/tmp_*, as the
//     repository cache's start calls it.
//
// The pack itself, git pack-refs run by the launcher's sweep, is internal/launcher's
// TestRefPackFollowsNoLink, over the same second axis. That axis is fixturegit.GitLayout, read
// from git's gitrepository-layout page at the tag v2.47.3, every `<name>::` entry with its
// placeholder filled and the files the page names in objects/[0-9a-f][0-9a-f] and objects/pack (a
// loose object, a pack index and the multi-pack-index), and the paths the operations open
// themselves (its doc comment says how); each path gets each of its redirects
// (fixturegit.GitPath.Redirects): a symlink to a directory outside at a directory, a symlink to a
// file outside and a fifo at a file, each at config.worktree under the configuration that has git
// read it (fixturegit.GitPath.Configure), a commondir naming a directory outside, a configuration
// naming the reftable store with reftable linked outside, an include.path naming a fifo outside,
// an objects/info/alternates naming an object directory outside whose info/alternates or
// multi-pack-index is a fifo, and a packed-refs.lock or a keep ref's lock held open by the test's
// process under a configuration that has git wait for it without end.
//
// Each row is one operation over one path and one redirect, its subtest named after all three.
// It copies one real repository with one packed commit, one loose commit on top of it
// (fixturegit.SplitObjects) and loose keep refs under refs/jj/keep at both, made once
// (removalRepository), into the clone of a workspace laid out as Location lays one out, plants the
// redirect (fixturegit.Outside.Plant), whose place outside holds what git would read through it
// and a file of each kind an operation touches — a packed-refs.new, a packed-refs.lock, an x.lock,
// a tmp_pack_x and files that each hold the loose commit, as a loose ref does — and runs the
// operation under fixturegit.OperationBound, with the fifo the redirect planted, inside the
// repository or outside it, given both ends once that bound has passed. It then asserts that the
// operation returned within that bound, that every entry of the place outside is there as it was,
// by kind and content, and that no entry was added there, and, for a read whose answers the row
// removes, that no answered path's directory resolves outside the git directory (removeAnswered).
// An operation may refuse the redirect, pass over it or act on the path itself; any of those
// touches nothing outside.
func TestEachRemovalFollowsNoLink(t *testing.T) {
	t.Parallel()
	template, objects := removalRepository(t)
	outside := fixturegit.Outside{Objects: objects, Tables: fixturegit.ReftableTables(t)}
	operations := []struct {
		name string
		run  func(t *testing.T, ws Workspace, gitDir string)
	}{
		{"KeepPackDirectories, the dot-file's write", func(t *testing.T, ws Workspace, _ string) {
			_ = KeepPackDirectories(ws)
		}},
		{"PackLeftoversOf, removed as the launcher's cleanup after a stopped pack removes it", func(t *testing.T, ws Workspace, gitDir string) {
			if paths, err := PackLeftoversOf(ws); err == nil {
				removeAnswered(t, gitDir, paths)
			}
		}},
		{"GitLocksOf, removed as the launcher's sweep removes it", func(t *testing.T, ws Workspace, gitDir string) {
			if paths, _, err := GitLocksOf(ws); err == nil {
				removeAnswered(t, gitDir, paths)
			}
		}},
		{"RemoveStaleGitLocks, workspace-init's", func(t *testing.T, ws Workspace, _ string) {
			_ = RemoveStaleGitLocks(ws, time.Now(), func(string) {})
		}},
		{"removeLocksUnder on the git directory, the review clone's refresh", func(t *testing.T, _ Workspace, gitDir string) {
			_ = removeLocksUnder(gitDir, time.Now(), func(string) {}, "a test's sweep")
		}},
		{"RemoveStaleCacheLocks, the repository cache's start", func(t *testing.T, _ Workspace, gitDir string) {
			_ = RemoveStaleCacheLocks(gitDir, time.Now(), func(string) {})
		}},
	}
	for _, operation := range operations {
		t.Run(operation.name, func(t *testing.T) {
			t.Parallel()
			for _, path := range fixturegit.GitLayout {
				for _, redirect := range path.Redirects() {
					t.Run(path.Label()+", "+redirect.String(), func(t *testing.T) {
						t.Parallel()
						ws := packLayout(t)
						gitDir := filepath.Join(ws.Clone, ".git")
						fixturegit.CopyTree(t, template, gitDir)
						planted := outside.Plant(t, gitDir, path, redirect)
						before := fixturegit.Snapshot(t, planted.Outside)
						what := operation.name + " over " + path.Label() + " (" + path.Source + "), " + redirect.String() + ","
						fixturegit.ReturnsWithin(t, planted.FIFO, what, func() { operation.run(t, ws, gitDir) })
						fixturegit.RequireUnchanged(t, what, planted.Outside, before)
					})
				}
			}
		})
	}
}

// removalRepository is a real git repository with one commit and three loose refs under
// refs/jj/keep at it, k0 to k2, as jj writes them, its objects then split (fixturegit.SplitObjects)
// into one pack holding that commit, with a multi-pack-index, and one loose commit on top of it,
// which a fourth loose keep ref, l0, names: its git directory, which each row copies, and the
// split objects. The split leaves an objects/pack, where a partial pack is left.
func removalRepository(t *testing.T) (string, fixturegit.Objects) {
	t.Helper()
	repository := filepath.Join(t.TempDir(), "repository")
	setup := fixturegit.Isolated(t, t.TempDir())
	setup.Run(filepath.Dir(repository), fixturegit.InitWorkTree(repository, "main")...)
	setup.Run(repository, "git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "--quiet", "--allow-empty", "-m", "base")
	base := setup.Run(repository, "git", "rev-parse", "HEAD")
	for i := range 3 {
		setup.Run(repository, "git", "update-ref", "refs/jj/keep/k"+strconv.Itoa(i), base)
	}
	gitDir := filepath.Join(repository, ".git")
	objects := fixturegit.SplitObjects(setup, gitDir, base)
	setup.Run(repository, "git", "update-ref", "refs/jj/keep/l0", objects.Loose)
	return gitDir, objects
}

// removeAnswered removes each of paths, as the launcher's decide removes what its read answered,
// and first fails the row for any of them whose directory is not inside gitDir once each link is
// resolved: an answer through a link is a removal outside the repository.
func removeAnswered(t *testing.T, gitDir string, paths []string) {
	t.Helper()
	real, err := filepath.EvalSymlinks(gitDir)
	if err != nil {
		real = gitDir
	}
	for _, path := range slices.Sorted(maps.Keys(setOf(paths))) {
		if dir, err := filepath.EvalSymlinks(filepath.Dir(path)); err == nil && dir != real && !strings.HasPrefix(dir, real+string(filepath.Separator)) {
			t.Errorf("the read answered %s, whose directory is %s, outside the git directory %s", path, dir, real)
		}
		_ = os.Remove(path)
	}
}

// setOf is paths as a set.
func setOf(paths []string) map[string]bool {
	set := make(map[string]bool, len(paths))
	for _, path := range paths {
		set[path] = true
	}
	return set
}

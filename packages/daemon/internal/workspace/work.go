package workspace

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/sjawhar/legion/daemon/internal/claim"
)

// The workspace read: whether the workspace every role of an issue shares holds work that no
// branch or tag on origin holds. A role's shim makes it in the workspace it works in, and the
// issue pod's launcher makes it where no role process runs (R6 of #5285). A pod
// update round that replaces the pod without waiting for every role reads it to name what goes
// with the pod, and the idle release, the release of a pod no claim owns and the close of a left
// pod read it to take the pod only when it holds no work. Each reader records the working copy
// of each task of the issue first (SnapshotTaskWorkingCopies) and then runs ReadWork, except that
// a disk a project's pause holds unused takes ReadAllWork, which reads more of jj's and Git's
// commits.

// WorkRevset is the work the read counts where its caller names no merged head: every commit
// under a workspace's working copy or a local bookmark, less three kinds of commit that are not
// work. Where the caller names the final heads of the issue's merged pull requests, the read
// subtracts a fourth kind, those heads and their ancestors (lessMerged).
//
// A commit origin holds is not work: one under a remote bookmark or a tag is already pushed, and
// the replacement pod's fetch gets it back. Tags are subtracted beside remote bookmarks because a
// clone of this repository holds thousands of them, jj makes each tagged commit a visible head,
// and the release commits they point at are reachable from no remote bookmark: with remote
// bookmarks alone subtracted, every such commit under a working copy or a bookmark would count as
// work that origin already holds.
//
// A commit with no change and no description is not work: it carries nothing a replacement can
// lose, whether it is a working copy or the parent a bare `jj new` leaves. Every issue pod's clone
// keeps such a working copy, and jj 0.45.1 keeps the old empty working copy as the new one's
// parent after a bare `jj new` (measured). A described empty commit is work: a role wrote its
// description.
//
// A commit a fetch left visible, and a side head that no working copy and no bookmark reaches,
// are not counted, because Legion's clones keep unreachable commits
// (git.abandon-unreachable-commits = false, ensureFetchConfiguration): after any role's
// `jj git fetch`, the commits of every branch origin deleted or rewrote stay visible with no
// bookmark, hundreds of them other issues' work. Counting every visible head would name those as
// this issue's. The cost is a side head of this issue's own (a role ran `jj new` over a rewritten
// parent, bookmark.go), which goes uncounted: a round does not name it, and a release does not
// keep the pod for it.
//
// This is the ordinary round and release read. A disk retained by a project
// pause uses ReadAllWork until a role runs again.
const WorkRevset = `(::(working_copies() | bookmarks()) ~ ::(remote_bookmarks() | tags())) ~ (empty() & description(exact:""))`

// lessMerged is revset, the work a read counts, given mergedHeads, the final head of each of the
// issue's merged pull requests as the daemon recorded it: revset less each head and every ancestor
// of one (mergedAncestry), which for WorkRevset is each head subtracted beside origin's branches and
// tags.
//
// A merged pull request's commits are not work: their change is on the base, and it belongs to the
// pull request, not to this workspace. Origin's branches do not say so after a squash merge, which
// writes a new commit on the base rather than taking the pull request's own: once GitHub deletes the
// pull request's branch, its final head is on no branch of origin, while Legion's clones keep it
// visible (git.abandon-unreachable-commits = false, ensureFetchConfiguration), and a working copy a
// role left on it, or on an empty commit over it, reaches it. Without the heads, the idle release
// and the update round would read that commit as work origin does not hold and keep the pod for
// ever. A commit over a merged head is still work, as is a change in a working copy over one.
func lessMerged(revset string, mergedHeads []string) string {
	if len(mergedHeads) == 0 {
		return revset
	}
	return "(" + revset + ") ~ " + mergedAncestry(mergedHeads)
}

// mergedAncestry is the revset of every merged head and every ancestor of one,
// `::(present(commit_id(<head>)) | …)`, for one or more heads CheckMergedHeads has passed. jj takes
// a bare symbol as a tag, then a bookmark, then a Git ref, and as a commit id only after those, and
// a role can give a bookmark or a tag any name: under a bookmark named with a head's id, a bare
// ::<head> would be the ancestry of that bookmark's commit and subtract the work under it.
// commit_id() names the commit alone. present() answers none for a commit the clone does not hold,
// as a fresh pod's clone lacks a head its fetch found on no branch after a squash merge deleted the
// branch, where jj would answer `Revision "<id>" doesn't exist` and the read fail. A head jj holds
// hidden still names its commit, and jj takes that commit and its ancestors as visible in the one
// revset that names it, all() included, where the subtraction takes them out again
// (TestTheAllHeadReadLeavesOutAMergedHeadOnlyGitHolds).
func mergedAncestry(mergedHeads []string) string {
	named := make([]string, len(mergedHeads))
	for i, head := range mergedHeads {
		named[i] = "present(commit_id(" + head + "))"
	}
	return "::(" + strings.Join(named, " | ") + ")"
}

// CheckMergedHeads refuses a merged head that is not a commit id, 40 lowercase hexadecimal digits
// (commitID), naming it. ReadWork and ReadAllWork run it before any command (readWork), since each
// head goes into a jj revset and a git command line, so a value of any other shape is never put
// into either: a revset such as `all()` in a head's place would subtract every commit and read a
// workspace full of work as none. The daemon's frame is held to the same shape
// (shimwire.WorkspaceWork.Validate); this is the read's own guard, which the launcher's read in a
// namespace of its own also runs on the heads its command line carries (internal/launcher's
// WorkspaceRead).
func CheckMergedHeads(mergedHeads []string) error {
	for _, head := range mergedHeads {
		if !commitID.MatchString(head) {
			return fmt.Errorf("the merged head %q is not a commit id: the read takes the final head of each merged pull request as a whole commit id, 40 lowercase hexadecimal digits", head)
		}
	}
	return nil
}

// leftBehindRevset is the work a start of the working copy at the issue's branch would leave
// behind (StartAtBranch): every commit the working copy reaches that no local bookmark, remote
// bookmark, tag, other workspace's working copy, or the merged head reaches, less a commit with no
// change and no description, the exclusions WorkRevset makes. It differs from WorkRevset in two
// ways. It reaches from this workspace's working copy alone, the one a start moves. It also
// subtracts every commit a local bookmark or another workspace's working copy reaches: such work
// stays counted by the release and the round after the move, through that bookmark or that working
// copy (WorkRevset), so the start need not refuse it. What this workspace's working copy alone
// reaches they count only while it is the working copy, so a move would let them take the pod with
// it. And, as the read does with the merged heads its caller names (lessMerged), it subtracts the
// ancestry of mergedHead, the pull request's final head, not the merge or squash commit GitHub
// writes on the base: a squash merge's head is a commit the branch no longer reaches, which no
// bookmark holds once a fetch has moved the branch off it, but its work is on the base and belongs
// to the merged pull request, not to this workspace, so the start must not name it. mergedHead is a
// commit id the caller has already validated, named as mergedAncestry names a merged head. A start
// needs the merged head — without it the start cannot tell the merged pull request's commits from
// work only this workspace holds — so an empty mergedHead is refused before the revset is built
// (StartAt.MergedHead, shimwire.StartAtBranch.Validate, StartAtBranch), where the read takes no head
// as no merged pull request to leave out.
func leftBehindRevset(mergedHead string) string {
	return fmt.Sprintf(`(::@ ~ (::(bookmarks() | remote_bookmarks() | tags() | (working_copies() ~ @)) | %s)) ~ (empty() & description(exact:""))`, mergedAncestry([]string{mergedHead}))
}

// ReadWork runs the read's jj commands in the workspace dir with jj, through run, which runs
// one command and answers its trimmed standard output (RunCommand under the caller's budget and
// environment, which for the pod's launcher holds no configuration of anyone's). mergedHeads are
// the final heads of the issue's merged pull requests, which the read leaves out with their
// ancestors (lessMerged); a head that is not a commit id is refused before any command runs
// (CheckMergedHeads). global are jj options the caller puts before each command's own. The first
// command reads the working copy's commit and whether it is empty, and it is the one jj snapshot
// the read makes; every later one is --ignore-working-copy, so all describe one state of the
// workspace. Where heads are given and the working copy is not empty, a second command reads
// whether the working copy's commit is a merged head or an ancestor of one, such as a working copy
// a role made of the head itself with `jj edit`: that commit holds the merged pull request's
// change, not one of this workspace's, so the read answers it unchanged. With no head that command
// does not run. The last command lists the work. It answers the working copy's commit, whether
// that commit holds a change, and every work commit (WorkRevset, lessMerged), newest first. The
// snapshot is what the read writes, as every jj command that reads the working copy does: jj
// records an operation and, where files of the working copy changed, a new working-copy commit and
// the git ref jj keeps for it (refs/jj/keep). The read changes no file of the working copy, moves
// no bookmark and pushes nothing, and it needs no git.
func ReadWork(run func(args ...string) (string, error), jj, dir string, mergedHeads []string, global ...string) (head string, changed bool, work []string, err error) {
	return readWork(run, jj, dir, WorkRevset, mergedHeads, global...)
}

// allWorkRevset is the jj half of ReadAllWork: every visible commit, less what origin's branches
// and tags reach and less each commit with neither a change nor a description. ReadAllWork reads it
// through lessMerged, less each merged head it is given and that head's ancestors.
const allWorkRevset = `(all() ~ ::(remote_bookmarks(remote=exact:"origin") | remote_tags(remote=exact:"origin"))) & (~empty() | ~description(exact:""))`

// ReadAllWork is the read of a disk a project's pause holds unused: ReadWork's head and change, and
// as work every commit that origin's branches and tags do not reach and that has a change or a
// description, wherever jj or Git keeps it. It reads, in the workspace dir and the shared clone the
// layout puts beside it:
//   - every commit jj lists as visible (all()): a working copy's, a bookmark's, a side head that
//     no working copy or bookmark reaches, and a commit a fetch left visible;
//   - every commit Git reaches from a ref other than refs/jj/* (a branch, a local tag, refs/stash,
//     refs/notes/*, a ref of any other name) or from the HEAD of any of the clone's Git
//     worktrees;
//   - every commit Git reaches from an entry of refs/stash's reflog, where `git stash` keeps
//     stash@{1} and older.
//
// It leaves out jj's hidden commits and refs/jj/*, where jj keeps the commits a rewrite hid: those
// are earlier states of visible commits, not unpublished work. jj decides the commits it lists, and
// Git each commit only Git holds (gitCommitIsWork).
//
// A commit a fetch left visible counts, though WorkRevset leaves it out: after origin rewrote or
// deleted a branch and a role fetched, jj keeps the branch's old commits visible with no bookmark
// (git.abandon-unreachable-commits = false), and the read does not tell them from a side head a
// role made. So a pod whose disk holds such commits is kept, never deleted: the post-pause release
// holds it as unowned_unpushed_work, and a round keeps it, until a role of the issue runs again and
// the ordinary read applies.
//
// mergedHeads, refused before any command as ReadWork refuses them (CheckMergedHeads), are left out
// with their ancestors from both halves, for the reason lessMerged gives: from jj's (allWorkRevset
// through lessMerged), and from Git's walk, which subtracts each head beside origin's branches and
// tags. A head the clone's Git does not hold leaves nothing out and fails nothing: the walk would
// fail on it (`fatal: bad object`), so where heads are given the read first lists those Git holds
// (heldHeads) and hands the walk them alone, and the walk still fails on any other object the clone
// lacks. The working copy's change is ReadWork's: a working copy whose commit is a merged head or an
// ancestor of one holds none.
//
// Every git the read runs is plumbing over the guarded clone's Git directory, never a .git a role
// wrote in the workspace, with the options gitReadOptions gives. One more file of the clone's .git
// has no option: info/grafts, whose entries change a commit's parents, so run's environment must
// name a graft file that does not exist (internal/launcher's launcherReadEnv). With both, no program
// that the clone's configuration names runs, and no replace ref, graft, shallow entry or
// commit-graph file changes which parents Git walks. The read trusts the rest of the clone, which a
// role can also write, and each of these could hide a work commit from it:
//   - its refs under refs/remotes/origin, which the walk subtracts as what origin holds;
//   - its objects, and any object store objects/info/alternates names: plumbing does not check
//     that an object's content matches its id, so a forged object can give a commit other parents;
//   - jj's own view of the commits, which jj keeps from the clone and which a role can rebuild.
//
// Each of them takes a deliberate write by a role that could delete the work as easily. A git that
// fails fails the read, and so does a git that does not know an option of gitReadOptions.
func ReadAllWork(run func(args ...string) (string, error), jj, dir string, mergedHeads []string, global ...string) (head string, changed bool, work []string, err error) {
	head, changed, work, err = readWork(run, jj, dir, allWorkRevset, mergedHeads, global...)
	if err != nil {
		return "", false, nil, err
	}
	located, err := layoutWorkspace(dir)
	if err != nil {
		return "", false, nil, err
	}
	git := func(args ...string) (string, error) {
		return run(append(append([]string{"git"}, gitReadOptions(located.Clone)...), args...)...)
	}
	// jj knows which tags came from origin; an unpushed local tag is work.
	tags, err := run(append(append([]string{jj}, global...), "log", "-R", dir, "--ignore-working-copy", "-r", `remote_tags(remote=exact:"origin")`, "--no-graph", "-T", `commit_id ++ "\n"`)...)
	if err != nil {
		return "", false, nil, fmt.Errorf("read origin's tags: %w", err)
	}
	stashes, err := stashReflog(git)
	if err != nil {
		return "", false, nil, err
	}
	held, err := heldHeads(git, mergedHeads)
	if err != nil {
		return "", false, nil, err
	}
	args := append([]string{"rev-list", "--exclude=refs/jj/*", "--all"}, stashes...)
	args = append(append(append(args, "--not", "--remotes=origin"), OutputLines(tags)...), held...)
	refs, err := git(args...)
	if err != nil {
		return "", false, nil, fmt.Errorf("read Git refs: %w", err)
	}
	for _, id := range OutputLines(refs) {
		if slices.Contains(work, id) {
			continue
		}
		holds, err := gitCommitIsWork(git, id)
		if err != nil {
			return "", false, nil, err
		}
		if holds {
			work = append(work, id)
		}
	}
	return head, changed, work, nil
}

// gitReadOptions are the options before the subcommand of every git ReadAllWork runs. The clone's
// .git and every file its configuration includes are a role's to write, and each option keeps one
// of them from running a program as the reader or from changing which parents Git walks
// (ReadAllWork says what the read still trusts):
//
//   - --no-pager: no pager (core.pager, pager.<command>) runs.
//   - --no-lazy-fetch: an object the clone lacks fails the read, rather than being fetched from a
//     promisor remote by the transport program (core.sshCommand, remote.<name>.uploadpack) or the
//     credential helper that configuration names. git 2.44 and later take the option, and a git
//     that does not know it fails the read. The worker image's git is Debian trixie's 2.47.3.
//   - --no-replace-objects: a ref under refs/replace does not put another commit in the place of
//     one, which would change its description, its change and its parents.
//   - --shallow-file "": no entry of .git/shallow cuts a commit's parents, which would hide every
//     commit behind it. The daemon's clones are whole: ensureRepoClone and its fetches ask for no
//     depth, so such an entry is a role's.
//   - --git-dir: the Git directory of clone, the shared clone the guards hold to the layout.
//   - three settings that outrank the clone's own configuration: no signature verification
//     (log.showSignature), no file monitor (core.fsmonitor), and no commit-graph file
//     (core.commitGraph), from which Git would read each commit's parents in place of the commit's
//     own object.
//
// TestTheAllHeadReadRunsNoSignatureProgramTheClonesConfigurationNames,
// TestTheAllHeadReadMakesNoLazyFetchThroughAPromisorTheClonesConfigurationNames and
// TestTheAllHeadReadCountsACommitTheClonesGitFilesHide, in internal/launcher, hold each of them.
func gitReadOptions(clone string) []string {
	return []string{"--no-pager", "--no-lazy-fetch", "--no-replace-objects", "--shallow-file", "",
		"--git-dir=" + filepath.Join(clone, ".git"),
		"-c", "log.showSignature=false", "-c", "core.fsmonitor=false", "-c", "core.commitGraph=false"}
}

// stashReflog is the commit of every entry of refs/stash's reflog, newest first, through git, which
// runs one git of ReadAllWork's: `git stash` keeps stash@{1} and older there alone. A clone with no
// refs/stash has none, which is no error.
func stashReflog(git func(args ...string) (string, error)) ([]string, error) {
	refs, err := git("for-each-ref", "--format=%(refname)", "refs/stash")
	if err != nil {
		return nil, fmt.Errorf("read whether refs/stash exists: %w", err)
	}
	if !slices.Contains(OutputLines(refs), "refs/stash") {
		return nil, nil
	}
	entries, err := git("rev-list", "--walk-reflogs", "refs/stash")
	if err != nil {
		return nil, fmt.Errorf("read refs/stash's reflog: %w", err)
	}
	return OutputLines(entries), nil
}

// heldHeads is each of mergedHeads that the clone's Git holds as a commit, through git, which runs
// one git of ReadAllWork's, and none without running git where no head is given. `git rev-list
// --no-walk --ignore-missing` prints each named commit and skips a name Git does not hold, where
// the walk ReadAllWork makes would fail on it (`fatal: bad object`): a clone lacks a merged head
// its fetch found on no branch, as mergedAncestry says. An object that is no commit prints nothing
// either, so the walk is handed commits alone. Git takes 40 hexadecimal digits as an object id
// before any ref, so here and in the walk a head named bare is its commit, whatever ref a role
// named with its id.
func heldHeads(git func(args ...string) (string, error), mergedHeads []string) ([]string, error) {
	if len(mergedHeads) == 0 {
		return nil, nil
	}
	held, err := git(append([]string{"rev-list", "--no-walk", "--ignore-missing"}, mergedHeads...)...)
	if err != nil {
		return nil, fmt.Errorf("read which merged heads Git holds: %w", err)
	}
	return OutputLines(held), nil
}

// gitCommitIsWork decides commit id, which only Git holds, as WorkRevset decides a jj commit,
// through git: it is work where it has a description or a change. The description is the text
// after the first blank line of the commit object (git cat-file): a header's continuation line,
// such as a signature's, starts with a space, so no header holds a blank line. A change is a
// difference from any parent's tree, and a root commit's is its whole tree (git diff-tree --root -m).
func gitCommitIsWork(git func(args ...string) (string, error), id string) (bool, error) {
	object, err := git("cat-file", "commit", id)
	if err != nil {
		return false, fmt.Errorf("read Git commit %s: %w", id, err)
	}
	if _, description, _ := strings.Cut(object, "\n\n"); strings.TrimSpace(description) != "" {
		return true, nil
	}
	changes, err := git("diff-tree", "--no-commit-id", "--root", "-m", "-r", "--raw", "--no-renames", id)
	if err != nil {
		return false, fmt.Errorf("read Git commit %s's change: %w", id, err)
	}
	return changes != "", nil
}

// readWork is the jj read ReadWork and ReadAllWork share, with revset the work it lists; ReadWork
// says which commands it runs. A check of the working copy against the merged heads that answers
// anything but the working copy's commit leaves the change counted, so a reading jj does not answer
// as expected keeps the pod rather than taking it.
func readWork(run func(args ...string) (string, error), jj, dir, revset string, mergedHeads []string, global ...string) (head string, changed bool, work []string, err error) {
	if err := CheckMergedHeads(mergedHeads); err != nil {
		return "", false, nil, err
	}
	command := func(args ...string) []string {
		return append(append([]string{jj}, global...), args...)
	}
	at, err := run(command("log", "-R", dir, "-r", "@", "--no-graph", "-T", `commit_id ++ " " ++ empty`)...)
	if err != nil {
		return "", false, nil, err
	}
	head, empty, _ := strings.Cut(at, " ")
	if head == "" || (empty != "true" && empty != "false") {
		return "", false, nil, fmt.Errorf("jj answered %q for the working copy, not its commit and whether it is empty", at)
	}
	changed = empty == "false"
	if changed && len(mergedHeads) > 0 {
		merged, err := run(command("log", "-R", dir, "--ignore-working-copy", "-r", "@ & "+mergedAncestry(mergedHeads), "--no-graph", "-T", "commit_id")...)
		if err != nil {
			return "", false, nil, fmt.Errorf("read whether the working copy is a merged head or an ancestor of one: %w", err)
		}
		changed = merged != head
	}
	listed, err := run(command("log", "-R", dir, "--ignore-working-copy", "-r", lessMerged(revset, mergedHeads), "--no-graph", "-T", `commit_id ++ "\n"`)...)
	if err != nil {
		return "", false, nil, err
	}
	return head, changed, OutputLines(listed), nil
}

// SnapshotTaskWorkingCopies records the working copy of each task of issue that the clone of the
// issue's own working copy dir holds, before a read of the clone's work (ReadWork): WorkRevset
// counts the working copy of every workspace of the clone (working_copies()), and jj counts a
// working copy only as its last snapshot left it, while no jj command may have run in a task's
// working copy since its agent last wrote there. A task's working copy is the workspace of the
// clone named for its branch without legion/ and lower-cased, beside the issue's own (TaskDir),
// the part after the key read whole, a later give's `<slug>.<n>` included. A workspace of any
// other name — the clone's own, whose working copy is never snapshotted (onClone), or one of no
// task's branch — is not read, and neither is one whose directory is gone. guard, when not nil,
// runs on each task's directory before any jj command does, as the caller guards the issue's own
// directory (the launcher's GuardJJ), and its refusal is the read's.
//
// run runs one command in the directory it is given, the one its -R names (RunCommand under the
// caller's budget, starter and environment), and answers its trimmed standard output. global are
// jj options the caller puts before each command's own, as for ReadWork. The listing reads no
// working copy (--ignore-working-copy); each recording takes the task's working-copy lock without
// waiting (tryLockTaskCopy) and then reads the working-copy commit, which snapshots it, as
// ReadWork's first command does the issue's. Where another holder has the lock (such as a
// ProvisionTask checkout), the read fails rather than waiting on jj's working-copy lock while
// holding jj's git lock of the clone, so the pod is kept. An error other than a missing directory
// fails the recording, so the caller answers no read rather than one that says the disk holds no
// work.
func SnapshotTaskWorkingCopies(run func(dir string, args ...string) (string, error), jj, dir, issue string, guard func(dir string) error, global ...string) error {
	command := func(args ...string) []string {
		return append(append([]string{jj}, global...), args...)
	}
	listed, err := run(dir, command("workspace", "list", "-R", dir, "--ignore-working-copy", "-T", `name ++ "\n"`)...)
	if err != nil {
		return err
	}
	prefix := strings.ToLower(issue) + "."
	for _, name := range OutputLines(listed) {
		part, ok := strings.CutPrefix(name, prefix)
		if !ok {
			continue
		}
		branch := claim.TaskBranch(issue, part)
		taskDir, err := TaskDir(dir, branch)
		if err != nil || filepath.Base(taskDir) != name {
			continue
		}
		if _, err := os.Lstat(taskDir); errors.Is(err, fs.ErrNotExist) {
			continue
		} else if err != nil {
			return fmt.Errorf("the working copy of %s: %w", branch, err)
		}
		if guard != nil {
			if err := guard(taskDir); err != nil {
				return err
			}
		}
		unlock, err := tryLockTaskCopy(taskDir)
		if err != nil {
			return err
		}
		_, err = run(taskDir, command("log", "-R", taskDir, "-r", "@", "--no-graph", "-T", "commit_id")...)
		unlock()
		if err != nil {
			return err
		}
	}
	return nil
}

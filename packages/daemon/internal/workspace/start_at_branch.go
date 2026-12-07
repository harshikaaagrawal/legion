package workspace

import (
	"fmt"
	"strings"

	"github.com/sjawhar/legion/daemon/internal/runtime"
)

// startedAtTemplate prints the working copy's commit and its parents' commits, "<commit>|<parent>,…".
const startedAtTemplate = `commit_id ++ "|" ++ parents.map(|c| c.commit_id()).join(",")`

// refusedCommitsShown is how many commits a refusal of the work a move would leave behind names;
// it counts the rest (fewCommits).
const refusedCommitsShown = 3

// StartAtBranch starts the working copy of workspace, the jj workspace a role of an issue works in,
// at the commit of bookmark, the issue's branch, for the issue's next change, once the branch moved
// on origin. base is the branch the issue's last pull request merged into, and mergedHead is the
// pull request's final head, not the merge or squash commit GitHub writes on the base. A start
// needs the merged head: without it the start cannot tell that pull request's commits from work only
// this workspace holds, so an empty mergedHead is refused before the fetch (leftBehindRevset).
// Its jj commands run through run, which runs one command and answers its trimmed standard output
// (RunCommand under the caller's budget and environment). The shim runs it for the daemon's
// start-at-branch request (shimwire.StartAtBranch), which runtime.Runtime.StartAtBranch sends. Its
// steps:
//
//  1. It reads the working copy's commit and its parents, which snapshots the working copy, and then
//     without a snapshot the work a move would leave behind (leftBehindRevset). leftBehindRevset
//     subtracts mergedHead's ancestry, so the merged head — a squash merge's head, a commit the
//     branch no longer reaches and no bookmark holds once a fetch has moved the branch off it — is
//     not named as work left behind whatever a fetch did to the branch before this read. The
//     left-behind read runs with --ignore-working-copy, so it takes no snapshot of its own and
//     reads the working copy as step 1's first read snapshotted it, before the fetch. An edit a
//     role writes after that snapshot and before the move of step 6 is not in it.
//  2. It fetches bookmark and base from origin, with the environment jj runs in, which is the role's
//     own, so the fetch uses the role's git credential as the role's own fetch does. A tracked local
//     bookmark that did not move since its last push moves to origin's commit.
//  3. It reads the bookmark's rows as readBookmark does. A local bookmark in conflict moved locally
//     and was never pushed, while origin's moved too: it is refused with its sides and its ways out.
//     A present origin row the clone does not track, beside a local row, is refused whatever that
//     row, since the next push to it fails ("Non-tracking remote bookmark … exists"), with the way
//     out to track it. A present untracked origin row with no local row is the recreated branch of
//     the next change (GitHub deleted the branch on merge, a fetch dropped the local bookmark, the
//     daemon recreated the branch at the base): the start tracks it as provisioning does and reads
//     the rows again, rather than refusing it. A bookmark the role deleted locally while origin's
//     row stays tracked at its commit is refused with the way out to restore the local bookmark
//     there, and a bookmark nowhere after its fetch is refused with the way out to create the branch
//     on origin first; and so is a commit origin does not hold: a bookmark origin has no row of,
//     which the fetch finds nothing of and still exits 0, and a local bookmark on another commit
//     than origin's, a move never pushed.
//  4. Where the working copy's one parent is already the bookmark's commit, it changes nothing. That
//     is a fresh workspace, which provisioning starts at the bookmark, and a second call.
//  5. Where step 1 read any work, it is refused with those commits and its ways out. After a move
//     the old working copy is no working copy, and the idle release and the pod update round count
//     only work a working copy or a bookmark reaches (WorkRevset): they would no longer count that
//     work, and would take the pod with it.
//  6. Else it runs `jj new` on that commit. An old working copy that holds work a local bookmark
//     holds stays as it was. jj itself abandons one that holds no change and no description, which
//     holds nothing to lose.
//
// A refusal leaves the working copy where it was, though the fetch may have moved the bookmark, and
// a refusal after the track step leaves a new local bookmark tracked at origin's commit.
// BehindBase is read from origin's base after the fetch, before anything moves. A base GitHub no
// longer has answers false: there is nothing of it to merge.
func StartAtBranch(run func(args ...string) (string, error), jj, workspace, bookmark, base, mergedHead string) (runtime.StartedAt, error) {
	if mergedHead == "" {
		return runtime.StartedAt{}, fmt.Errorf("The start of %s in %s was given no merged head: without the merged pull request's final head the start cannot tell that pull request's commits from work only %s holds. The working copy did not move. Start again with the final head of the issue's last pull request.", bookmark, workspace, workspace)
	}
	if !commitID.MatchString(mergedHead) {
		return runtime.StartedAt{}, fmt.Errorf("The start of %s in %s was given %q as the merged head, not a commit id: a merged head subtracts its ancestry from the work a move would leave behind. The working copy did not move. Start again with the final head of the issue's last pull request.", bookmark, workspace, mergedHead)
	}
	before, err := run(jj, "log", "-r", "@", "--no-graph", "-T", startedAtTemplate, "--color=never", "-R", workspace)
	if err != nil {
		return runtime.StartedAt{}, err
	}
	from, parents, ok := strings.Cut(before, "|")
	if !ok || !commitID.MatchString(from) {
		return runtime.StartedAt{}, fmt.Errorf("jj answered %q for the working copy of %s, not its commit and its parents. The working copy did not move.", before, workspace)
	}
	left, err := run(jj, "log", "-r", leftBehindRevset(mergedHead), "--no-graph", "-T", `commit_id ++ "\n"`, "--ignore-working-copy", "--color=never", "-R", workspace)
	if err != nil {
		return runtime.StartedAt{}, err
	}
	if _, err := run(jj, "git", "fetch", "--remote", "origin", "--branch", exactName(bookmark), "--branch", exactName(base), "-R", workspace); err != nil {
		return runtime.StartedAt{}, err
	}
	printed, err := run(jj, "bookmark", "list", "--all-remotes", exactName(bookmark), "-T", bookmarkRowTemplate, "--ignore-working-copy", "--color=never", "-R", workspace)
	if err != nil {
		return runtime.StartedAt{}, err
	}
	rows, bad, ok := parseBookmarkRows(printed)
	if !ok {
		return runtime.StartedAt{}, fmt.Errorf("Bookmark %s's row %q is not the shape jj bookmark list prints. The working copy of %s did not move.", bookmark, bad, workspace)
	}
	// A present untracked origin row with no local row is the recreated branch of the next change
	// (GitHub deleted the branch on merge, a role's fetch dropped the tracked local bookmark, the
	// daemon recreated the branch at the base, and this start's fetch brought it back untracked).
	// There is nothing to refuse: track it as provisioning does (createWorkspace), which creates the
	// local bookmark at origin's commit, and read the rows again.
	if rows.origin.present && !rows.origin.tracked && !rows.origin.conflict && !rows.local.present {
		if _, err := run(jj, "bookmark", "track", originRow(bookmark), "--color=never", "-R", workspace); err != nil {
			return runtime.StartedAt{}, err
		}
		printed, err = run(jj, "bookmark", "list", "--all-remotes", exactName(bookmark), "-T", bookmarkRowTemplate, "--ignore-working-copy", "--color=never", "-R", workspace)
		if err != nil {
			return runtime.StartedAt{}, err
		}
		if rows, bad, ok = parseBookmarkRows(printed); !ok {
			return runtime.StartedAt{}, fmt.Errorf("Bookmark %s's row %q is not the shape jj bookmark list prints. The working copy of %s did not move.", bookmark, bad, workspace)
		}
	}
	switch local, origin := rows.local, rows.origin; {
	case origin.conflict:
		return runtime.StartedAt{}, originConflictAtBranch(workspace, bookmark, origin)
	case local.conflict:
		return runtime.StartedAt{}, conflictAtBranch(workspace, bookmark, local)
	case origin.present && !origin.tracked:
		// An untracked origin row beside a local row, whose next push fails: a row with no local
		// bookmark was tracked above and is not reached here.
		return runtime.StartedAt{}, fmt.Errorf("Bookmark %s is not tracked in %s. The working copy did not move. Track origin's branch with %s.",
			bookmark, workspace, wayOut(workspace, "bookmark", "track", originRow(bookmark)))
	case origin.present && !local.present:
		// The role deleted the local bookmark with jj bookmark delete, and origin's row stays
		// tracked at its commit. Restore the local bookmark there.
		return runtime.StartedAt{}, fmt.Errorf("Bookmark %s is not in %s, though %s is tracked at %s: the local bookmark was deleted. The working copy did not move. Restore it with %s, then start again.",
			bookmark, workspace, originRow(bookmark), origin.added[0], wayOut(workspace, "bookmark", "set", jjString(bookmark), "-r", originRow(bookmark)))
	case !local.present:
		// The daemon creates an issue's branch on origin (record.IssueBranch).
		return runtime.StartedAt{}, fmt.Errorf("Bookmark %s is not in %s, and origin has no branch of that name: the fetch found no branch to start at. The working copy did not move. Create the branch on origin first, as the daemon's issue branch row does, then start again.", bookmark, workspace)
	case !origin.present:
		return runtime.StartedAt{}, fmt.Errorf("Bookmark %s is not on origin: the fetch found no branch of that name, so origin does not hold %s, where the bookmark stands. "+
			"The working copy of %s did not move. Push the bookmark, then start again.", bookmark, local.added[0], workspace)
	case len(origin.added) != 1 || origin.added[0] != local.added[0]:
		return runtime.StartedAt{}, fmt.Errorf("Bookmark %s is at %s, and origin's at %s. Its move there was never pushed, so origin does not hold the commit. "+
			"The working copy of %s did not move. Push the bookmark, or set it back to origin's with %s, then start again.",
			bookmark, local.added[0], listed(origin.added), workspace,
			wayOut(workspace, "bookmark", "set", jjString(bookmark), "-r", originRow(bookmark), "--allow-backwards"))
	}
	at := rows.local.added[0]

	ahead, err := run(jj, "log", "-r", "remote_bookmarks("+exactName(base)+", "+exactName("origin")+") ~ ::"+byCommitID(at),
		"--limit", "1", "--no-graph", "-T", `commit_id ++ "\n"`, "--ignore-working-copy", "--color=never", "-R", workspace)
	if err != nil {
		return runtime.StartedAt{}, err
	}
	started := runtime.StartedAt{From: from, At: at, BehindBase: strings.TrimSpace(ahead) != ""}
	if parents == at {
		return started, nil
	}
	if work := OutputLines(left); len(work) > 0 {
		return runtime.StartedAt{}, fmt.Errorf("The working copy of %s reaches work that no bookmark and no tag holds: %s. The working copy did not move. "+
			"Push that work, or put a bookmark on it with %s, then start again.",
			workspace, fewCommits(work), wayOut(workspace, "bookmark", "create", "<name>", "-r", "@"))
	}
	if _, err := run(jj, "new", byCommitID(at), "--color=never", "-R", workspace); err != nil {
		return runtime.StartedAt{}, err
	}
	started.Moved = true
	return started, nil
}

// conflictAtBranch refuses a bookmark in conflict after the fetch: it moved locally and was never
// pushed, and origin's moved too. It names the sides and two ways out, to start at origin's branch
// or to keep a local commit, as conflictRefusal does for a workspace provisioning would create.
func conflictAtBranch(workspace, bookmark string, local bookmarkRow) error {
	return fmt.Errorf("Bookmark %s is conflicted. It adds %s and removes %s. The working copy of %s did not move. "+
		"To start at origin's branch, run %s. To keep a local commit instead, run %s with that commit.",
		bookmark, listed(local.added), listed(local.removed), workspace,
		wayOut(workspace, "bookmark", "set", jjString(bookmark), "-r", originRow(bookmark), "--allow-backwards"),
		wayOut(workspace, "bookmark", "set", jjString(bookmark), "-r", "<commit>"))
}

// originConflictAtBranch refuses a conflicted origin row after the fetch: only concurrent fetches
// leave one, and parseBookmarkRow would accept it with one added commit and one removed, so without
// this the switch could start at origin's added commit though origin's branch no longer holds it. It
// names the sides and the way out, as conflictAtBranch does for the local row.
func originConflictAtBranch(workspace, bookmark string, origin bookmarkRow) error {
	return fmt.Errorf("Remote bookmark %s@origin is conflicted. It adds %s and removes %s. The working copy of %s did not move. "+
		"Only concurrent fetches leave the row conflicted; start again, and a later fetch settles it to origin's branch as it is then.",
		bookmark, listed(origin.added), listed(origin.removed), workspace)
}

// fewCommits is the commits a refusal names, newest first: their count and the first
// refusedCommitsShown of them, with how many more there are.
func fewCommits(commits []string) string {
	shown := commits[:min(len(commits), refusedCommitsShown)]
	named := strings.Join(shown, ", ")
	if more := len(commits) - len(shown); more > 0 {
		named += fmt.Sprintf(" and %d more", more)
	}
	if len(commits) == 1 {
		return "1 commit, " + named
	}
	return fmt.Sprintf("%d commits, %s", len(commits), named)
}

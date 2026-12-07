package workspace

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/procgroup"
)

// mergedReads are the two reads the merged heads reach, by the name a failure gives: the ordinary
// read a shim and the launcher make, and the launcher's read of a disk a pause holds unused.
var mergedReads = []struct {
	name string
	read func(run func(args ...string) (string, error), jj, dir string, mergedHeads []string, global ...string) (string, bool, []string, error)
}{
	{"ReadWork", ReadWork},
	{"ReadAllWork", ReadAllWork},
}

// unheldHead is a commit id no fixture holds: the final head of a pull request a fresh clone
// fetched from no branch.
const unheldHead = "0123456789abcdef0123456789abcdef01234567"

// mergedFixture is an issue's workspace as the daemon provisions it (Provision), in the layout the
// all-head read derives the shared clone from, whose clone carries Legion's clone settings: it
// keeps unreachable commits (git.abandon-unreachable-commits = false, which provisioning sets) and
// fetches no tag (remotes.origin.fetch-tags = "~*", which an issue pod's provisioning sets and the
// fixture sets as well). run's remote stands in for GitHub, where the test squash-merges a pull
// request's branch and deletes it (squashMerge).
type mergedFixture struct {
	t     *testing.T
	run   *recordingRunner
	issue Workspace
}

// newMergedFixture provisions the issue's workspace on run's remote, from the issue's branch where
// branchHead is not empty (the head pushRemoteBranch pushed there), so its working copy is an
// empty commit on that head, as a role leaves it after its push, and from the default branch
// otherwise.
func newMergedFixture(t *testing.T, run *recordingRunner, branchHead string) *mergedFixture {
	t.Helper()
	issue, err := Provision(context.Background(), run, provisionRequest(t))
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	runSetup(t, issue.Clone, "jj", "config", "set", "--repo", "remotes.origin.fetch-tags", "~*", "-R", issue.Clone)
	if branchHead != "" {
		if parent := commitOf(t, issue.Dir, "@-"); parent != branchHead {
			t.Fatalf("the provisioned working copy's parent is %s, want the branch's head %s", parent, branchHead)
		}
	}
	return &mergedFixture{t: t, run: run, issue: issue}
}

// squashMerge is GitHub's squash merge of branch, whose change is file, into main: a new commit
// on main with the same change, the branch deleted with the merge. The clone does not fetch it.
func (f *mergedFixture) squashMerge(branch, file string) {
	f.t.Helper()
	pushRemoteBranch(f.t, f.run.remote, "main", file)
	runSetup(f.t, filepath.Dir(f.run.remote), "git", "--git-dir="+f.run.remote, "update-ref", "-d", "refs/heads/"+branch)
}

// fetch is a role's `jj git fetch` in the issue's working copy: origin's deleted branches go, with
// the tracked local bookmarks that stood where they did, and the commits they held stay visible.
func (f *mergedFixture) fetch() {
	f.t.Helper()
	fromOrigin(f.t, f.run, f.issue.Dir, "jj", "git", "fetch")
}

// readIn is read in the issue's own working copy, given mergedHeads, through the runner a shim's
// read uses (RunCommand under the fixture's environment): the working copy's change and the work.
func (f *mergedFixture) readIn(read func(run func(args ...string) (string, error), jj, dir string, mergedHeads []string, global ...string) (string, bool, []string, error), mergedHeads ...string) (bool, []string) {
	f.t.Helper()
	_, changed, work, err := read(func(args ...string) (string, error) {
		return RunCommand(context.Background(), procgroup.NoReaper, testTimeout, time.Now(), setupEnvironment(), f.issue.Dir, nil, args)
	}, "jj", f.issue.Dir, mergedHeads)
	if err != nil {
		f.t.Fatalf("the read given the merged heads %q: %v", mergedHeads, err)
	}
	return changed, work
}

func sameCommits(got, want []string) bool {
	return slices.Equal(slices.Sorted(slices.Values(got)), slices.Sorted(slices.Values(want)))
}

// A pod whose working copy is an empty commit on its last pull request's final head H, after
// GitHub squash-merged that pull request and deleted its branch and a role fetched, holds no
// work: H is on no branch of origin, but its change is on main. Given H, both reads answer no work
// and no change, as they answer for a head the clone holds and one it does not; given no head they
// answer H, and a head the clone does not hold, which jj and Git both refuse when named bare, leaves
// H counted and fails nothing.
func TestAReadGivenThePullRequestsMergedHeadCountsNoWorkOnIt(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	merged := pushRemoteBranch(t, run.remote, Bookmark("WIDGETS-42"), "feature.txt")
	f := newMergedFixture(t, run, merged)
	f.squashMerge(Bookmark("WIDGETS-42"), "feature.txt")
	f.fetch()
	for _, read := range mergedReads {
		for _, tc := range []struct {
			name        string
			mergedHeads []string
			want        []string
		}{
			{"no merged head", nil, []string{merged}},
			{"the merged head", []string{merged}, nil},
			{"a head the clone does not hold", []string{unheldHead}, []string{merged}},
			{"a head the clone does not hold and the merged head", []string{unheldHead, merged}, nil},
		} {
			changed, work := f.readIn(read.read, tc.mergedHeads...)
			if changed || !sameCommits(work, tc.want) {
				t.Errorf("%s given %s says changed %v and lists %v, want no change and %v", read.name, tc.name, changed, work, tc.want)
			}
		}
	}
}

// A working copy a role made of the merged head itself (jj edit) is a commit with a change, the
// pull request's, which both reads count as a changed working copy and as work when given no
// head. Given the head, the working copy holds no change of this workspace's: no change and no
// work.
func TestAWorkingCopyThatIsTheMergedHeadHoldsNoChange(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	merged := pushRemoteBranch(t, run.remote, Bookmark("WIDGETS-42"), "feature.txt")
	f := newMergedFixture(t, run, merged)
	f.squashMerge(Bookmark("WIDGETS-42"), "feature.txt")
	f.fetch()
	runSetup(t, f.issue.Dir, "jj", "edit", merged, "-R", f.issue.Dir)
	if at := commitOf(t, f.issue.Dir, "@"); at != merged {
		t.Fatalf("the working copy is %s after jj edit, want the merged head %s", at, merged)
	}
	for _, read := range mergedReads {
		if changed, work := f.readIn(read.read); !changed || !sameCommits(work, []string{merged}) {
			t.Errorf("%s given no head says changed %v and lists %v, want the changed working copy %s counted", read.name, changed, work, merged)
		}
		if changed, work := f.readIn(read.read, merged); changed || len(work) != 0 {
			t.Errorf("%s given the merged head says changed %v and lists %v, want no change and no work", read.name, changed, work)
		}
	}
}

// The merged head leaves out the pull request's commits, never this workspace's: given the head,
// a change in a working copy on it is a change and work, and once committed, the commit over the
// head is work while the head is not.
func TestAReadGivenTheMergedHeadStillCountsTheWorkOverIt(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	merged := pushRemoteBranch(t, run.remote, Bookmark("WIDGETS-42"), "feature.txt")
	f := newMergedFixture(t, run, merged)
	f.squashMerge(Bookmark("WIDGETS-42"), "feature.txt")
	f.fetch()
	writeFiles(t, f.issue.Dir, map[string]string{"next.txt": "the next change\n"})
	for _, read := range mergedReads {
		changed, work := f.readIn(read.read, merged)
		edited := commitOf(t, f.issue.Dir, "@")
		if !changed || !sameCommits(work, []string{edited}) {
			t.Errorf("%s given the merged head says changed %v and lists %v, want the changed working copy %s counted", read.name, changed, work, edited)
		}
	}
	runSetup(t, f.issue.Dir, "jj", "commit", "-m", "the next change", "-R", f.issue.Dir)
	over := commitOf(t, f.issue.Dir, "@-")
	for _, read := range mergedReads {
		if changed, work := f.readIn(read.read, merged); changed || !sameCommits(work, []string{over}) {
			t.Errorf("%s given the merged head says changed %v and lists %v, want no change and the commit %s over the head", read.name, changed, work, over)
		}
	}
}

// The all-head read counts a commit only Git holds, through a ref jj never imports, as a
// role's archive of the pull request's final head is. Given that head, Git's walk leaves it out as
// jj's half does, and given no head it counts it.
func TestTheAllHeadReadLeavesOutAMergedHeadOnlyGitHolds(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	merged := pushRemoteBranch(t, run.remote, Bookmark("WIDGETS-42"), "feature.txt")
	f := newMergedFixture(t, run, merged)
	f.squashMerge(Bookmark("WIDGETS-42"), "feature.txt")
	f.fetch()
	runSetup(t, f.issue.Dir, "jj", "new", "main", "-R", f.issue.Dir)
	runSetup(t, f.issue.Clone, "git", "update-ref", "refs/archive/merged", merged)
	runSetup(t, f.issue.Dir, "jj", "abandon", merged, "-R", f.issue.Dir)
	// jj counts a hidden commit a revset names by its id as visible there, so the check lists every
	// visible commit rather than naming the head.
	if visible := OutputLines(runSetup(t, f.issue.Dir, "jj", "log", "-r", "all()", "--no-graph", "-T", `commit_id ++ "\n"`, "--ignore-working-copy", "-R", f.issue.Dir)); slices.Contains(visible, merged) {
		t.Fatalf("jj still shows the merged head %s among %v, want it held by Git's ref alone", merged, visible)
	}
	if changed, work := f.readIn(ReadAllWork); changed || !sameCommits(work, []string{merged}) {
		t.Errorf("ReadAllWork given no head says changed %v and lists %v, want the Git-only head %s counted", changed, work, merged)
	}
	if changed, work := f.readIn(ReadAllWork, merged); changed || len(work) != 0 {
		t.Errorf("ReadAllWork given the merged head says changed %v and lists %v, want no change and no work", changed, work)
	}
}

// jj takes a bare symbol as a tag, then a bookmark, then a Git ref, and as a commit id only after
// those; Git takes 40 hexadecimal digits as an object id before any ref. A role can name a bookmark
// or a Git ref with a merged head's id. On H's squash merge, W, a commit over H that origin does
// not hold, stands under a bookmark of its own and under a bookmark named with H's id, and G, a
// commit over H that only Git holds, under a Git ref of its own and a Git ref named with H's id:
// given H, both reads count W, and the all-head read counts G too. Once the bookmark named with H's
// id stands on a changed working copy over W, both reads answer that change and count that commit
// beside W.
func TestARefNamedWithAMergedHeadsIDLeavesOutNoWork(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	merged := pushRemoteBranch(t, run.remote, Bookmark("WIDGETS-42"), "feature.txt")
	f := newMergedFixture(t, run, merged)
	f.squashMerge(Bookmark("WIDGETS-42"), "feature.txt")
	f.fetch()
	writeFiles(t, f.issue.Dir, map[string]string{"next.txt": "the next change\n"})
	runSetup(t, f.issue.Dir, "jj", "commit", "-m", "the next change", "-R", f.issue.Dir)
	over := commitOf(t, f.issue.Dir, "@-")
	gitOnly := strings.TrimSpace(runSetup(t, f.issue.Clone, "git", "commit-tree", merged+"^{tree}", "-p", merged, "-m", "work only Git holds"))
	runSetup(t, f.issue.Dir, "jj", "bookmark", "create", "next", "-r", over, "-R", f.issue.Dir)
	runSetup(t, f.issue.Dir, "jj", "bookmark", "create", merged, "-r", over, "-R", f.issue.Dir)
	runSetup(t, f.issue.Clone, "git", "update-ref", "refs/archive/next", gitOnly)
	runSetup(t, f.issue.Clone, "git", "update-ref", "refs/"+merged, gitOnly)
	if named := commitOf(t, f.issue.Dir, merged); named != over {
		t.Fatalf("jj takes %s, bare, as %s, want the bookmark named with it, at %s", merged, named, over)
	}
	for _, read := range mergedReads {
		want := []string{over}
		if read.name == "ReadAllWork" {
			want = append(want, gitOnly)
		}
		if changed, work := f.readIn(read.read, merged); changed || !sameCommits(work, want) {
			t.Errorf("%s given the merged head says changed %v and lists %v, want no change and %v", read.name, changed, work, want)
		}
	}

	writeFiles(t, f.issue.Dir, map[string]string{"after.txt": "a change over the next one\n"})
	runSetup(t, f.issue.Dir, "jj", "bookmark", "set", merged, "-r", "@", "-R", f.issue.Dir)
	edited := commitOf(t, f.issue.Dir, "@")
	if named := commitOf(t, f.issue.Dir, merged); named != edited {
		t.Fatalf("jj takes %s, bare, as %s, want the bookmark named with it, at the working copy %s", merged, named, edited)
	}
	for _, read := range mergedReads {
		want := []string{edited, over}
		if read.name == "ReadAllWork" {
			want = append(want, gitOnly)
		}
		if changed, work := f.readIn(read.read, merged); !changed || !sameCommits(work, want) {
			t.Errorf("%s given the merged head says changed %v and lists %v, want the changed working copy and %v", read.name, changed, work, want)
		}
	}
}

// Each task of the issue works in a working copy of its own (ProvisionTask), and the read made in
// the issue's own working copy counts every one (working_copies()). Two tasks whose pull requests
// GitHub squash-merged, at heads H1 and H2, beside a third whose agent committed work it never
// pushed: given H1 and H2 the third's commit alone is work, and given H1 alone H2 is work too.
func TestAReadGivenEachTasksMergedHeadCountsOnlyTheUnmergedTask(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	run := newLocalRunner(t)
	f := newMergedFixture(t, run, "")
	heads := map[string]string{}
	for _, task := range []string{"a", "b", "c"} {
		branch := Bookmark("WIDGETS-42") + "." + task
		heads[task] = pushRemoteBranch(t, run.remote, branch, task+".txt")
		provisioned, err := ProvisionTask(ctx, ctx, run, f.issue.Dir, branch, func(line string) { t.Logf("provisioning logged: %s", line) })
		if err != nil {
			t.Fatalf("ProvisionTask(%s): %v", branch, err)
		}
		if task == "c" {
			writeFiles(t, provisioned.Dir, map[string]string{"unmerged.txt": "task c's unmerged work\n"})
			runSetup(t, provisioned.Dir, "jj", "commit", "-m", "task c's unmerged work", "-R", provisioned.Dir)
			heads["unmerged"] = commitOf(t, provisioned.Dir, "@-")
		}
	}
	for _, task := range []string{"a", "b"} {
		f.squashMerge(Bookmark("WIDGETS-42")+"."+task, task+".txt")
	}
	f.fetch()
	for _, read := range mergedReads {
		for _, tc := range []struct {
			name        string
			mergedHeads []string
			want        []string
		}{
			{"no merged head", nil, []string{heads["a"], heads["b"], heads["unmerged"]}},
			{"H1 and H2", []string{heads["a"], heads["b"]}, []string{heads["unmerged"]}},
			{"H1 alone", []string{heads["a"]}, []string{heads["b"], heads["unmerged"]}},
		} {
			if changed, work := f.readIn(read.read, tc.mergedHeads...); changed || !sameCommits(work, tc.want) {
				t.Errorf("%s given %s says changed %v and lists %v, want no change and %v", read.name, tc.name, changed, work, tc.want)
			}
		}
	}
}

// A merged head goes into a jj revset and a git command line, so a head that is not a whole
// commit id, 40 lowercase hexadecimal digits, is refused by name before the read runs any
// command: a revset in its place, such as all(), would subtract every commit and read a workspace
// full of work as none.
func TestAReadRefusesAMergedHeadThatIsNoCommitIDBeforeAnyCommand(t *testing.T) {
	t.Parallel()
	head := strings.Repeat("a", 40)
	for _, read := range mergedReads {
		for _, bad := range []string{"", "main", "all()", head[:39], head + "a", strings.ToUpper(head), head[:38] + ")|", head[:20] + " " + head[:19]} {
			ran := 0
			_, _, _, err := read.read(func(...string) (string, error) {
				ran++
				return "", nil
			}, "jj", "/legion/workspaces/acme/widgets/widgets-42", []string{head, bad})
			if err == nil || !strings.Contains(err.Error(), `"`+bad+`" is not a commit id`) || ran != 0 {
				t.Errorf("%s given the merged head %q: %v after %d commands, want it refused by name before any", read.name, bad, err, ran)
			}
		}
	}
}

package launcher

import (
	"crypto/sha1"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/testexec"

	"github.com/sjawhar/legion/daemon/internal/fixturegit"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/shimwire"
	"github.com/sjawhar/legion/daemon/internal/workspace"
)

// emptyTree is the id of Git's empty tree, which every Git knows without the object.
const emptyTree = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"

// allHeadsDisk is an issue pod's disk as layIssueDisk lays it out, and a launcher whose workspace
// is its issue's jj workspace.
type allHeadsDisk struct {
	t               *testing.T
	run             fixturegit.Runner
	root, clone, ws string
	launcher        *rig
}

// requireAllHeadsGit checks the git option that prevents an all-head read from fetching more objects.
func requireAllHeadsGit(t *testing.T) {
	t.Helper()
	if out, err := exec.Command("git", "--no-lazy-fetch", "version").CombinedOutput(); err != nil {
		skipOutsideCI(t, "this git refuses --no-lazy-fetch, which every git of the all-head read runs with (git 2.44 and later take it): %v: %s",
			err, strings.TrimSpace(string(out)))
	}
}

func newAllHeadsDisk(t *testing.T) *allHeadsDisk {
	t.Helper()
	requireAllHeadsGit(t)
	root := t.TempDir()
	run := fixturegit.Isolated(t, filepath.Join(root, "home"))
	clone, ws := layIssueDisk(t, run, root)
	return &allHeadsDisk{t: t, run: run, root: root, clone: clone, ws: ws, launcher: newSessionRig(t, Config{Workspace: ws})}
}

// answer is the launcher's answer to one all-head read, a refusal included, given mergedHeads, the
// final heads of the issue's merged pull requests the read leaves out.
func (d *allHeadsDisk) answer(mergedHeads ...string) shimwire.WorkspaceWorkResult {
	d.t.Helper()
	var request shimwire.WorkspaceWork
	if err := json.Unmarshal([]byte(`{"id":"all-heads","issue":"LEGION-208","timeoutMs":120000,"allHeads":true}`), &request); err != nil {
		d.t.Fatal(err)
	}
	request.MergedHeads = mergedHeads
	got, ok := d.launcher.roleConn.answer(request).(shimwire.WorkspaceWorkResult)
	if !ok || got.ID != request.ID {
		d.t.Fatalf("the launcher answered %#v, want the result of the all-head read", got)
	}
	return got
}

// read is the launcher's answer to an all-head read that must succeed and affirm its scope, given
// mergedHeads.
func (d *allHeadsDisk) read(mergedHeads ...string) shimwire.WorkspaceWorkResult {
	d.t.Helper()
	got := d.answer(mergedHeads...)
	if !got.OK {
		d.t.Fatalf("all-head read = %+v, want a successful launcher read", got)
	}
	if !got.AllHeads {
		d.t.Fatalf("launcher did not affirm the requested all-head proof: %+v", got)
	}
	return got
}

// rev is the object rev names in the clone.
func (d *allHeadsDisk) rev(rev string) string {
	d.t.Helper()
	return d.run.Run(d.clone, "git", "rev-parse", "--verify", rev)
}

// treeWith is origin main's tree with one file more, name holding content, written to the
// clone's object store through an index of its own, so neither the clone's index nor its working
// tree changes.
func (d *allHeadsDisk) treeWith(name, content string) string {
	d.t.Helper()
	file := filepath.Join(d.root, name)
	if err := os.WriteFile(file, []byte(content), 0o644); err != nil {
		d.t.Fatal(err)
	}
	blob := d.run.Run(d.clone, "git", "hash-object", "-w", "--no-filters", file)
	index := d.run.With("GIT_INDEX_FILE=" + filepath.Join(d.root, name+".index"))
	index.Run(d.clone, "git", "read-tree", "refs/remotes/origin/main")
	index.Run(d.clone, "git", "update-index", "--add", "--cacheinfo", "100644,"+blob+","+name)
	return index.Run(d.clone, "git", "write-tree")
}

// writeCommit writes object, the text of a commit object, to the clone's object store as it is
// (git hash-object, which keeps every header, a signature's too), with no ref at it, and answers
// the commit's id.
func (d *allHeadsDisk) writeCommit(object string) string {
	d.t.Helper()
	file := filepath.Join(d.root, "commit-object")
	if err := os.WriteFile(file, []byte(object), 0o644); err != nil {
		d.t.Fatal(err)
	}
	return d.run.Run(d.clone, "git", "hash-object", "-t", "commit", "-w", file)
}

// gitOnlyCommit writes object as writeCommit does and points ref, a ref jj never imports, at it.
// It answers the commit's id.
func (d *allHeadsDisk) gitOnlyCommit(ref, object string) string {
	d.t.Helper()
	id := d.writeCommit(object)
	d.run.Run(d.clone, "git", "update-ref", ref, id)
	return id
}

// forgeCommitGraph writes the clone's commit-graph file of every commit a ref reaches, then
// rewrites in it the first parent of child as parent, and the file's checksum after that, as a
// role that writes the clone's .git can. Git reads a commit's parents from that file, where one
// stands, in place of the commit's own object. The file is the format's: a header of eight bytes
// whose seventh is the count of chunks, a table of chunk ids and offsets, the fan-out (OIDF), the
// sorted ids (OIDL), and per commit, in that order, its tree and its first parent's place in the
// ids (CDAT).
func (d *allHeadsDisk) forgeCommitGraph(child, parent string) {
	d.t.Helper()
	d.run.Run(d.clone, "git", "commit-graph", "write", "--reachable", "--no-progress")
	file := filepath.Join(d.clone, ".git", "objects", "info", "commit-graph")
	graph, err := os.ReadFile(file)
	if err != nil {
		d.t.Fatal(err)
	}
	chunks := map[string]int{}
	for i := range int(graph[6]) {
		entry := graph[8+12*i:]
		chunks[string(entry[:4])] = int(binary.BigEndian.Uint64(entry[4:12]))
	}
	count := int(binary.BigEndian.Uint32(graph[chunks["OIDF"]+4*255:]))
	place := func(id string) int {
		for i := range count {
			if hex.EncodeToString(graph[chunks["OIDL"]+20*i:chunks["OIDL"]+20*(i+1)]) == id {
				return i
			}
		}
		d.t.Fatalf("the commit-graph holds no commit %s", id)
		return 0
	}
	binary.BigEndian.PutUint32(graph[chunks["CDAT"]+36*place(child)+20:], uint32(place(parent)))
	sum := sha1.Sum(graph[:len(graph)-sha1.Size])
	copy(graph[len(graph)-sha1.Size:], sum[:])
	if err := os.Remove(file); err != nil {
		d.t.Fatal(err)
	}
	if err := os.WriteFile(file, graph, 0o444); err != nil {
		d.t.Fatal(err)
	}
}

// commitObject is the text of a commit object over tree with parents and message. Where armor is
// not empty it carries a gpgsig header: a signature block of that armor, whose second line is the
// blank continuation line (a single space) that an armored PGP signature holds after its headers.
func commitObject(tree string, parents []string, armor, message string) string {
	var object strings.Builder
	object.WriteString("tree " + tree + "\n")
	for _, parent := range parents {
		object.WriteString("parent " + parent + "\n")
	}
	object.WriteString("author Legion test <legion-test@example.invalid> 1700000000 +0000\n")
	object.WriteString("committer Legion test <legion-test@example.invalid> 1700000000 +0000\n")
	if armor != "" {
		object.WriteString("gpgsig -----BEGIN " + armor + "-----\n \n AAAA\n -----END " + armor + "-----\n")
	}
	object.WriteString("\n" + message)
	return object.String()
}

// markerProgram writes a program under root that leaves the file left and fails, as a program a
// role names in the clone's configuration, which the read must never run. It reads no standard
// input: git keeps a transport program's input open until the remote answers.
func markerProgram(t *testing.T, root, name string) (program, left string) {
	t.Helper()
	left = filepath.Join(root, name+"-ran")
	program = filepath.Join(root, name+".sh")
	if err := testexec.WriteFile(program, []byte("#!/bin/sh\ntouch '"+left+"'\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	return program, left
}

// markerRan is whether the marker program that leaves left has run since the last call, which
// removes the file.
func markerRan(t *testing.T, left string) bool {
	t.Helper()
	if _, err := os.Stat(left); err != nil {
		return false
	}
	if err := os.Remove(left); err != nil {
		t.Fatal(err)
	}
	return true
}

// A pause's clean-disk proof must include a side head that no working copy or
// bookmark reaches, and a commit reachable only through a nonstandard Git ref.
func TestTheLauncherReadsEveryHeadBeforeAPauseHeldDiskCanGo(t *testing.T) {
	d := newAllHeadsDisk(t)
	run, root, clone, ws, read := d.run, d.root, d.clone, d.ws, d.read
	if got := read(); got.Count != 0 || got.Changed || got.Head == "" {
		t.Fatalf("clean disk = %+v, want no work", got)
	}
	if err := os.WriteFile(filepath.Join(ws, "published-work"), []byte("published\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run.Run(ws, "jj", "describe", "-m", "published work")
	run.Run(ws, "jj", "bookmark", "create", "published", "--revision", "@")
	run.Run(ws, "jj", "git", "push", "--bookmark", "published")
	run.Run(ws, "jj", "new")
	if got := read(); got.Count != 0 || got.Changed {
		t.Fatalf("disk after an ordinary bookmark push = %+v, want no work; hidden jj snapshots are not unpublished work", got)
	}
	if err := os.WriteFile(filepath.Join(ws, "side-work"), []byte("unpublished\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run.Run(ws, "jj", "describe", "-m", "side-head work")
	side := run.Run(ws, "jj", "log", "-r", "@", "--no-graph", "-T", "commit_id")
	run.Run(ws, "jj", "new", "main")
	if got := read(); got.Count == 0 || !slices.Contains(got.Commits, side) {
		t.Fatalf("unbookmarked side head = %+v, want unpublished commit %s kept", got, side)
	}
	// Git can retain a commit that jj's visible heads do not name at all.
	run.Run(ws, "git", "update-ref", "refs/archive/pause-work", side)
	run.Run(ws, "jj", "abandon", side)
	if got := read(); got.Count == 0 || !slices.Contains(got.Commits, side) {
		t.Fatalf("nonstandard Git ref = %+v, want unpublished commit %s kept", got, side)
	}
	run.Run(ws, "git", "push", "--quiet", "origin", side+":refs/heads/saved-side")
	run.Run(ws, "jj", "git", "fetch", "--remote", "origin")
	if got := read(); got.Count != 0 || got.Changed {
		t.Fatalf("disk after every head was pushed = %+v, want no work", got)
	}
	// These commits never enter jj's index. A revset that silently resolves no
	// commit_id for them is not evidence that the Git refs contain no work.
	tree := run.Run(clone, "git", "rev-parse", "refs/remotes/origin/main^{tree}")
	for _, ref := range []string{"refs/archive/raw", "refs/stash", "refs/notes/paused"} {
		raw := run.Run(clone, "git", "commit-tree", tree, "-p", side, "-m", "raw work at "+ref)
		run.Run(clone, "git", "update-ref", ref, raw)
		if got := read(); !slices.Contains(got.Commits, raw) {
			t.Fatalf("Git-only ref %s = %+v, want unpublished commit %s kept", ref, got, raw)
		}
		run.Run(clone, "git", "push", "--quiet", "origin", raw+":refs/heads/saved-"+raw)
		run.Run(clone, "git", "fetch", "--quiet", "origin")
	}
	if got := read(); got.Count != 0 || got.Changed {
		t.Fatalf("disk after every Git-only ref was pushed = %+v, want no work", got)
	}
	detached := run.Run(clone, "git", "commit-tree", tree, "-p", side, "-m", "work on a detached Git worktree HEAD")
	run.Run(clone, "git", "worktree", "add", "--quiet", "--detach", filepath.Join(root, "detached"), detached)
	if got := read(); !slices.Contains(got.Commits, detached) {
		t.Fatalf("detached Git worktree HEAD = %+v, want unpublished commit %s kept", got, detached)
	}
	run.Run(clone, "git", "push", "--quiet", "origin", detached+":refs/heads/saved-detached")
	run.Run(clone, "git", "fetch", "--quiet", "origin")
	if got := read(); got.Count != 0 || got.Changed {
		t.Fatalf("disk after the detached HEAD was pushed = %+v, want no work", got)
	}
	run.Run(ws, "jj", "describe", "-m", "a paused role's unpublished description")
	described := run.Run(ws, "jj", "log", "-r", "@", "--no-graph", "-T", "commit_id")
	if got := read(); !slices.Contains(got.Commits, described) {
		t.Fatalf("unpublished described empty commit = %+v, want %s kept", got, described)
	}
}

// After GitHub squash-merged the issue's last pull request and deleted its branch, its final head H
// is the one commit of the disk origin does not hold, under the empty working copy a role left on
// it (squashMergedHead). The single-role launcher's all-head read, made in its own process
// (readWith), leaves H out given H, as the daemon sends the merged heads it recorded: no work.
// Given no head it counts H.
func TestTheAllHeadReadLeavesOutTheMergedHeadTheDaemonNames(t *testing.T) {
	d := newAllHeadsDisk(t)
	merged := squashMergedHead(t, d.run, d.root, d.ws)
	if got := d.read(); got.Changed || !slices.Equal(got.Commits, []string{merged}) {
		t.Fatalf("all-head read given no merged head = %+v, want the merged head %s counted", got, merged)
	}
	if got := d.read(merged); got.Changed || got.Count != 0 {
		t.Fatalf("all-head read given the merged head %s = %+v, want no work", merged, got)
	}
}

// The all-head read decides a commit only Git holds as the launcher, which holds every role's
// launcher token, over the shared clone, whose .git/config every role can write. A role that sets
// log.showSignature there and names a signature program for each format Git verifies
// (gpg.program for an OpenPGP block, gpg.ssh.program with an allowed-signers file for an SSH one,
// gpg.x509.program for an X.509 one), and points refs jj never imports at signed commits, gets no
// program run: the read reads such a commit with plumbing alone, which verifies no signature. It
// still decides each one: a described commit is work, an undescribed one with a change is work, and
// an undescribed one with no change is not, though its signature holds a blank continuation line.
func TestTheAllHeadReadRunsNoSignatureProgramTheClonesConfigurationNames(t *testing.T) {
	d := newAllHeadsDisk(t)
	base, baseTree := d.rev("refs/remotes/origin/main"), d.rev("refs/remotes/origin/main^{tree}")
	changed := d.treeWith("signed-change", "a change only Git holds\n")
	var markers, work, undescribed []string
	for _, format := range []struct{ name, key, armor string }{
		{"gpg", "gpg.program", "PGP SIGNATURE"},
		{"ssh", "gpg.ssh.program", "SSH SIGNATURE"},
		{"x509", "gpg.x509.program", "SIGNED MESSAGE"},
	} {
		program, left := markerProgram(t, d.root, format.name)
		d.run.Run(d.clone, "git", "config", format.key, program)
		markers = append(markers, left)
		ref := "refs/archive/signed-" + format.name
		work = append(work,
			d.gitOnlyCommit(ref+"-described", commitObject(baseTree, []string{base}, format.armor, "work signed with "+format.name+"\n")),
			d.gitOnlyCommit(ref+"-changed", commitObject(changed, []string{base}, format.armor, "")))
		undescribed = append(undescribed, d.gitOnlyCommit(ref+"-unchanged", commitObject(baseTree, []string{base}, format.armor, "")))
	}
	allowed := filepath.Join(d.root, "allowed-signers")
	if err := os.WriteFile(allowed, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	d.run.Run(d.clone, "git", "config", "gpg.ssh.allowedSignersFile", allowed)
	d.run.Run(d.clone, "git", "config", "log.showSignature", "true")

	got := d.read()
	for _, left := range markers {
		if markerRan(t, left) {
			t.Errorf("the all-head read ran %s, which the clone's configuration names", strings.TrimSuffix(filepath.Base(left), "-ran"))
		}
	}
	slices.Sort(work)
	if listed := slices.Sorted(slices.Values(got.Commits)); got.Count != len(work) || !slices.Equal(listed, work) {
		t.Fatalf("all-head read of signed Git-only commits = %+v, want exactly the described and the changed ones %v, not the undescribed unchanged ones %v", got, work, undescribed)
	}
}

// The all-head read decides whether a commit only Git holds is work as WorkRevset decides a jj
// commit: a described commit is work, and an undescribed one is work only where it holds a change.
// A root commit's change is its whole tree, so a root commit over origin main's tree is work and
// one over the empty tree is not. A merge holds a change where its tree differs from any parent's,
// so a merge that keeps main's tree over a parent that adds a file is work, and a merge whose tree
// and parents' trees are one tree is not.
func TestTheAllHeadReadCountsAnUndescribedGitOnlyCommitOnlyForItsChange(t *testing.T) {
	d := newAllHeadsDisk(t)
	base, baseTree := d.rev("refs/remotes/origin/main"), d.rev("refs/remotes/origin/main^{tree}")
	side := d.gitOnlyCommit("refs/archive/side", commitObject(d.treeWith("side-change", "a change one parent holds\n"), []string{base}, "", ""))
	same := d.gitOnlyCommit("refs/archive/same", commitObject(baseTree, []string{base}, "", ""))
	work := []string{
		side,
		d.gitOnlyCommit("refs/archive/root", commitObject(baseTree, nil, "", "")),
		d.gitOnlyCommit("refs/archive/merge", commitObject(baseTree, []string{base, side}, "", "")),
	}
	notWork := []string{
		same,
		d.gitOnlyCommit("refs/archive/empty-root", commitObject(emptyTree, nil, "", "")),
		d.gitOnlyCommit("refs/archive/even-merge", commitObject(baseTree, []string{base, same}, "", "")),
	}
	got := d.read()
	slices.Sort(work)
	if listed := slices.Sorted(slices.Values(got.Commits)); got.Count != len(work) || !slices.Equal(listed, work) {
		t.Fatalf("all-head read of undescribed Git-only commits = %+v, want exactly the ones with a change %v, not %v", got, work, notWork)
	}
}

// `git stash` keeps each stash as an entry of refs/stash's reflog: refs/stash names only the
// newest, and stash@{1} and older are in the reflog alone. The all-head read counts the commits of
// every entry, so after two stashes the first one's work commit and index commit count beside the
// second one's. Each stash's change is staged, so each index commit is a commit of its own: two
// index commits of one tree, parent and message made in one second are one commit.
func TestTheAllHeadReadCountsEveryStashNotOnlyTheNewest(t *testing.T) {
	d := newAllHeadsDisk(t)
	for _, change := range []string{"first stash\n", "second stash\n"} {
		if err := os.WriteFile(filepath.Join(d.clone, "base.txt"), []byte(change), 0o644); err != nil {
			t.Fatal(err)
		}
		d.run.Run(d.clone, "git", "add", "base.txt")
		d.run.Run(d.clone, "git", "stash", "push", "--quiet")
	}
	stashes := []string{d.rev("stash@{0}"), d.rev("stash@{0}^2"), d.rev("stash@{1}"), d.rev("stash@{1}^2")}
	if distinct := slices.Compact(slices.Sorted(slices.Values(stashes))); len(distinct) != len(stashes) {
		t.Fatalf("the two stashes' work and index commits are %v, want four commits", stashes)
	}
	got := d.read()
	for _, id := range stashes {
		if !slices.Contains(got.Commits, id) {
			t.Errorf("all-head read after two stashes = %+v, want stash commit %s counted", got, id)
		}
	}
	if got.Count != len(stashes) {
		t.Fatalf("all-head read after two stashes counted %d commits, want the %d of the two stashes: %+v", got.Count, len(stashes), got)
	}
}

// A partial clone fetches an object it lacks from its promisor remote when a command needs it, and
// the fetch runs the program the clone's configuration names for that remote's transport:
// core.sshCommand for an ssh:// remote. A role can write that configuration and point a ref jj
// never imports at an undescribed commit whose tree the clone lacks, which the read must diff to
// decide. Every git of the read runs with --no-lazy-fetch (workspace's gitReadOptions), so Git
// fetches nothing: the program never runs, and the read fails closed, naming the commit it could
// not decide; the daemon keeps the pod of a read that could not be made.
//
// The row first shows that a diff of that commit under the read's own environment runs the
// program, so a read that fetches would be seen.
func TestTheAllHeadReadMakesNoLazyFetchThroughAPromisorTheClonesConfigurationNames(t *testing.T) {
	d := newAllHeadsDisk(t)
	const missingTree = "2222222222222222222222222222222222222222"
	lazy := d.gitOnlyCommit("refs/archive/lazy", commitObject(missingTree, []string{d.rev("refs/remotes/origin/main")}, "", ""))
	program, left := markerProgram(t, d.root, "ssh")
	for _, setting := range [][2]string{
		{"remote.lazy.url", "ssh://example.invalid/lazy"},
		{"remote.lazy.promisor", "true"},
		{"extensions.partialClone", "lazy"},
		{"core.sshCommand", program},
	} {
		d.run.Run(d.clone, "git", "config", setting[0], setting[1])
	}
	diff := exec.Command("git", "--git-dir="+filepath.Join(d.clone, ".git"), "diff-tree", "-r", lazy)
	diff.Dir, diff.Env = d.clone, launcherReadEnv(t.TempDir())
	_ = diff.Run() // it fails either way: the tree is missing whether Git tried to fetch it or not
	if !markerRan(t, left) {
		t.Fatalf("a diff of %s under the read's environment ran no %s, so this row cannot tell a read that fetches from one that does not", lazy, program)
	}

	got := d.answer()
	if markerRan(t, left) {
		t.Fatalf("the all-head read ran %s, the core.sshCommand of the clone's promisor remote: %+v", program, got)
	}
	if got.OK || !strings.Contains(got.Error, lazy) {
		t.Fatalf("the all-head read of a commit whose tree the clone lacks = %+v, want a refusal naming %s", got, lazy)
	}
}

// Four things in a clone's .git, each a role's to write, change which parents Git reads a commit
// as having: a ref under refs/replace, which puts another commit in the commit's place; an entry
// of info/grafts; an entry of shallow, which cuts the commit's parents; and the commit-graph file,
// from which Git reads the parents in place of the commit's own object. Each can hide a work
// commit behind a child that is no work. Here a described commit, work, is reached only through
// its undescribed child at a ref jj never imports, and each row makes the child's parent origin's
// main, or none, so that a walk of the clone's refs that guards against none of the four lists no
// work commit; where a row cuts the child's parents, the child's tree is the empty tree, so that a
// root child holds no change. The all-head read guards against all four: its git runs with
// --no-replace-objects, --shallow-file "" and core.commitGraph=false (workspace's
// gitReadOptions), under a graft file that does not exist (launcherReadEnv). So it reads the
// parents the child's own object names, and counts the work.
func TestTheAllHeadReadCountsACommitTheClonesGitFilesHide(t *testing.T) {
	for _, row := range []struct {
		name string
		cut  bool
		hide func(d *allHeadsDisk, child, base, baseTree string)
	}{
		{name: "a_replace_ref", hide: func(d *allHeadsDisk, child, base, baseTree string) {
			d.run.Run(d.clone, "git", "update-ref", "refs/replace/"+child, d.writeCommit(commitObject(baseTree, []string{base}, "", "")))
		}},
		{name: "a_graft", hide: func(d *allHeadsDisk, child, base, _ string) {
			d.writeGitFile(filepath.Join("info", "grafts"), child+" "+base+"\n")
		}},
		{name: "a_shallow_entry", cut: true, hide: func(d *allHeadsDisk, child, _, _ string) {
			d.writeGitFile("shallow", child+"\n")
		}},
		{name: "a_commit_graph", hide: func(d *allHeadsDisk, child, base, _ string) {
			d.forgeCommitGraph(child, base)
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			d := newAllHeadsDisk(t)
			base, baseTree := d.rev("refs/remotes/origin/main"), d.rev("refs/remotes/origin/main^{tree}")
			work := d.writeCommit(commitObject(baseTree, []string{base}, "", "a role's unpushed description\n"))
			childTree := baseTree
			if row.cut {
				childTree = emptyTree
			}
			child := d.gitOnlyCommit("refs/archive/hidden", commitObject(childTree, []string{work}, "", ""))
			row.hide(d, child, base, baseTree)
			if walk := d.run.Run(d.clone, "git", "rev-list", "--all", "--not", "--remotes=origin"); slices.Contains(strings.Fields(walk), work) {
				t.Fatalf("a walk of the clone's refs that guards against nothing lists %s through %s, so this row cannot show the read sees past %s", work, child, row.name)
			}
			if got := d.read(); !slices.Contains(got.Commits, work) {
				t.Fatalf("the all-head read with the work behind %s = %+v, want work commit %s counted", row.name, got, work)
			}
		})
	}
}

// writeGitFile writes content to the file name of the clone's .git, as a role can.
func (d *allHeadsDisk) writeGitFile(name, content string) {
	d.t.Helper()
	file := filepath.Join(d.clone, ".git", name)
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		d.t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte(content), 0o644); err != nil {
		d.t.Fatal(err)
	}
}

// layIssueDisk lays an issue pod's disk out under root where provisioning lays it out
// (workspace.Location), since the read's guards derive the shared clone from the workspace's place
// in that layout: a bare origin whose main holds one commit, which adds base.txt; the shared clone
// of it, colocated with jj; and the issue's jj workspace beside it, on main. run runs each command.
// It lives in this file, which no build constraint holds back, since the launcher's other read
// rows are linux's alone (workspaceread_test.go's readFixture reads it from here).
func layIssueDisk(t *testing.T, run fixturegit.Runner, root string) (clone, ws string) {
	t.Helper()
	located, err := workspace.Location(filepath.Join(root, "state"), ghrepo.MustParse("acme/widgets"), "legion-208")
	if err != nil {
		t.Fatal(err)
	}
	origin, seed := filepath.Join(root, "origin"), filepath.Join(root, "seed")
	clone, ws = located.Clone, located.Dir
	for _, dir := range []string{filepath.Dir(clone), filepath.Dir(ws)} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	run.Run(root, fixturegit.InitBare(origin, "main")...)
	run.Run(root, fixturegit.InitWorkTree(seed, "main")...)
	if err := os.WriteFile(filepath.Join(seed, "base.txt"), []byte("base\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run.Run(seed, "git", "add", "base.txt")
	run.Run(seed, "git", "commit", "--quiet", "-m", "base")
	run.Run(seed, "git", "push", "--quiet", origin, "main")
	run.Run(root, "git", "clone", "--quiet", "--no-local", origin, clone)
	run.Run(clone, fixturegit.JJInit(clone, true)...)
	run.Run(clone, "jj", "workspace", "add", ws, "--name", "legion-208", "--revision", "main", "-R", clone)
	return clone, ws
}

// squashMergedHead leaves the disk layIssueDisk laid out under root holding one commit origin does
// not: H, the final head of the issue's last pull request, after GitHub squash-merged it and
// deleted its branch. The workspace ws commits H and pushes it as the issue's branch; origin's main
// takes a new commit of H's tree, and the branch goes; and a fetch in ws, which keeps unreachable
// commits as Legion's clones do, deletes the tracked local bookmark with it. The working copy stays
// an empty commit on H, which is no ancestor of origin's main. It answers H.
func squashMergedHead(t *testing.T, run fixturegit.Runner, root, ws string) string {
	t.Helper()
	if err := os.WriteFile(filepath.Join(ws, "feature.txt"), []byte("the pull request's change\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run.Run(ws, "jj", "commit", "-m", "the pull request's change")
	merged := run.Run(ws, "jj", "log", "-r", "@-", "--no-graph", "-T", "commit_id")
	run.Run(ws, "jj", "bookmark", "create", "legion/LEGION-208", "--revision", merged)
	run.Run(ws, "jj", "git", "push", "--bookmark", "legion/LEGION-208")
	origin := "--git-dir=" + filepath.Join(root, "origin")
	squash := run.Run(root, "git", origin, "commit-tree", merged+"^{tree}", "-p", "main", "-m", "the pull request's change (#1)")
	run.Run(root, "git", origin, "update-ref", "refs/heads/main", squash)
	run.Run(root, "git", origin, "update-ref", "-d", "refs/heads/legion/LEGION-208")
	run.Run(ws, "jj", "--config=git.abandon-unreachable-commits=false", "git", "fetch")
	return merged
}

package workspace

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/fixturegit"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/procgroup"
	"github.com/sjawhar/legion/daemon/internal/testwait"
)

// reviewFixture is a shared clone standing on an issue's branch at origin, made as the issue's
// workspace provision makes one, and the review clone ProvisionReviewClone is asked to make
// beside it: origin, the commits a commit makes there (base on the default branch, then first on
// the issue's branch), the runner the provision runs under, and the request, which gives the
// reviewer first, the branch's head. Every git and jj of it, the provision's and the fixture's,
// reads a home of the test's own, so the tests run beside each other.
type reviewFixture struct {
	setup       fixturegit.Runner
	git, jj     string
	origin      string
	run         Runner
	request     ReviewRequest
	base, first string
}

func newReviewFixture(t *testing.T) reviewFixture {
	t.Helper()
	f := reviewFixture{git: fixturegit.CompiledGit(t), jj: fixturegit.CompiledJJ(t)}
	root := t.TempDir()
	f.setup = fixturegit.Isolated(t, filepath.Join(root, "home")).With("PATH=" + filepath.Dir(f.git) + ":/usr/bin:/bin")
	f.run = NewRunnerIn(procgroup.NoReaper, f.setup.Env, testTimeout, map[string]string{"git": f.git, "jj": f.jj})
	repo := ghrepo.MustParse("acme/widgets")
	const issue = "ACME-4"
	f.origin = filepath.Join(root, "origin")
	initOrigin := fixturegit.InitWorkTree(f.origin, "main")
	initOrigin[0] = f.git
	f.setup.Run(root, initOrigin...)
	f.base = f.commit(t, "base\n")
	f.setup.Run(f.origin, f.git, "checkout", "--quiet", "-b", Bookmark(issue))
	f.first = f.commit(t, "base\nfirst\n")
	state := filepath.Join(root, "state")
	located, err := Location(state, repo, issue)
	if err != nil {
		t.Fatal(err)
	}
	f.setup.Run(root, f.git, "clone", "--quiet", "--branch", Bookmark(issue), f.origin, located.Clone)
	review, err := ReviewLocation(state, repo, issue)
	if err != nil {
		t.Fatal(err)
	}
	f.request = ReviewRequest{Clone: located.Clone, Dir: review, Repo: repo, Issue: issue, DefaultBranch: "main", Head: f.first}
	return f
}

// commit commits body as notes.txt on origin's current branch and answers the commit.
func (f reviewFixture) commit(t *testing.T, body string) string {
	t.Helper()
	return f.commitFiles(t, map[string]string{"notes.txt": body}, body)
}

// commitFiles commits files on origin's current branch with message and answers the commit.
func (f reviewFixture) commitFiles(t *testing.T, files map[string]string, message string) string {
	t.Helper()
	writeFiles(t, f.origin, files)
	f.setup.Run(f.origin, f.git, "add", "--all")
	f.setup.Run(f.origin, f.git, "commit", "--quiet", "--message", message)
	return f.setup.Run(f.origin, f.git, "rev-parse", "HEAD")
}

// provision makes or refreshes the review clone of request, failing the test where it is refused.
func (f reviewFixture) provision(t *testing.T, request ReviewRequest) {
	t.Helper()
	if _, err := ProvisionReviewClone(context.Background(), f.run, request); err != nil {
		t.Fatalf("ProvisionReviewClone at %s: %v", request.Head, err)
	}
}

// lacking is every object the review clone at dir lacks, which its git would fetch from its
// promisor remote when first read: `rev-list --missing=print` lists each without fetching it.
func (f reviewFixture) lacking(t *testing.T, dir string) []string {
	t.Helper()
	var missing []string
	for _, line := range strings.Split(f.setup.With("GIT_NO_LAZY_FETCH=1").Run(dir, f.git, "rev-list", "--objects", "--all", "--missing=print"), "\n") {
		if id, ok := strings.CutPrefix(line, "?"); ok {
			missing = append(missing, id)
		}
	}
	return missing
}

// onlyOriginIsAPromisor fails the test where the review clone at dir names a promisor remote
// (remote.<name>.promisor) other than origin, the shared clone: git records the URL a provision
// fetched a head from as one (fetchFromOrigin), and a read the shared clone cannot answer would
// then go there.
func (f reviewFixture) onlyOriginIsAPromisor(t *testing.T, dir string) {
	t.Helper()
	if promisors := strings.TrimSpace(f.setup.Out(dir, f.git, "config", "--get-regexp", `^remote\..*\.promisor$`)); promisors != "remote.origin.promisor true" {
		t.Errorf("the review clone at %s names the promisor remotes %q, want origin alone", dir, promisors)
	}
}

// commitFile commits a file of its own, name holding its name, on origin's current branch and
// answers the commit. A diff of the commit reads that one file's blob, which a review clone holds
// where its head holds the file, its checkout having fetched the head's blobs.
func (f reviewFixture) commitFile(t *testing.T, name string) string {
	t.Helper()
	return f.commitFiles(t, map[string]string{name: name + "\n"}, name)
}

// mergeInto merges commit into origin's current branch, a merge commit whose parents are the
// branch and commit, and answers the merge.
func (f reviewFixture) mergeInto(t *testing.T, commit string) string {
	t.Helper()
	f.setup.Run(f.origin, f.git, "merge", "--quiet", "--no-ff", "--no-edit", commit)
	return f.setup.Run(f.origin, f.git, "rev-parse", "HEAD")
}

// holdsTree is whether the review clone at dir holds the tree of commit, a commit it holds, read
// without fetching it: git reads the tree to resolve `^{tree}`.
func (f reviewFixture) holdsTree(t *testing.T, dir, commit string) bool {
	t.Helper()
	_, err := f.setup.With("GIT_NO_LAZY_FETCH=1").Try(dir, f.git, "cat-file", "-e", commit+"^{tree}")
	return err == nil
}

// objectNotFound matches jj's answer to a read of an object its repository lacks, `Object <id> of
// type tree not found` (or of type file), and not the note jj prints at its first command in a
// repository, that the repository's configuration was not found.
var objectNotFound = regexp.MustCompile(`Object [0-9a-f]+ of type \w+ not found`)

// jjReads fails the test where jj, run as the reviewer runs it in its clone at dir, does not answer
// `diff --git -r` and `show` of each of commits, by name, or prints an error in its default log.
// jj fetches no object the clone lacks, so a read that needs one exits 255 naming an object not
// found (objectNotFound), and the log prints that error in place of a merge's `(empty)`.
func (f reviewFixture) jjReads(t *testing.T, dir string, commits map[string]string) {
	t.Helper()
	for name, commit := range commits {
		for _, read := range [][]string{{"diff", "--git", "-r", commit}, {"show", commit}} {
			argv := slices.Concat([]string{f.jj}, read, []string{"-R", dir, "--ignore-working-copy"})
			if output, err := f.setup.Try(dir, argv...); err != nil || objectNotFound.MatchString(output) {
				t.Errorf("jj %s of %s %s in the review clone: %v\n%s", strings.Join(read, " "), name, commit, err, output)
			}
		}
	}
	if output, err := f.setup.Try(dir, f.jj, "log", "-R", dir, "--ignore-working-copy"); err != nil || strings.Contains(output, "Error") {
		t.Errorf("jj log in the review clone: %v\n%s", err, output)
	}
}

// fixtureLines is how many lines f.txt holds, the file each commit of a bounded-history fixture
// changes one line of (changeLine). Each commit changes a line of its own, two lines apart from
// any other's, so the two parents of each merge change the file at lines git and jj merge cleanly
// over their common ancestor, and the file conflicts where a checkout finds no common ancestor.
const fixtureLines = 40

// changeLine commits f.txt on origin's current branch with its line n (from 1) naming text, the
// file written whole where the branch holds none, and answers the commit.
func (f reviewFixture) changeLine(t *testing.T, n int, text string) string {
	t.Helper()
	lines := make([]string, fixtureLines)
	for i := range lines {
		lines[i] = fmt.Sprintf("line %d", i+1)
	}
	if body, err := os.ReadFile(filepath.Join(f.origin, "f.txt")); err == nil {
		lines = strings.Split(strings.TrimSuffix(string(body), "\n"), "\n")
	} else if !os.IsNotExist(err) {
		t.Fatal(err)
	}
	lines[n-1] = fmt.Sprintf("line %d: %s", n, text)
	return f.commitFiles(t, map[string]string{"f.txt": strings.Join(lines, "\n") + "\n"}, text)
}

// mergeAs merges commit into origin's current branch, a merge commit whose parents are the branch
// and commit, with message, and answers the merge: two merges of the same parents and tree are
// two commits only where their messages differ.
func (f reviewFixture) mergeAs(t *testing.T, commit, message string) string {
	t.Helper()
	f.setup.Run(f.origin, f.git, "merge", "--quiet", "--no-ff", "--message", message, commit)
	return f.setup.Run(f.origin, f.git, "rev-parse", "HEAD")
}

// pad commits n commits that change nothing on origin's current branch, in one git fast-import,
// each stamped now: old history that a review clone's bounded history stops in.
func (f reviewFixture) pad(t *testing.T, n int) {
	t.Helper()
	f.padAt(t, n, time.Now().Unix())
}

// padAt is pad with each commit stamped at, in seconds since the epoch.
func (f reviewFixture) padAt(t *testing.T, n int, at int64) {
	t.Helper()
	branch := f.setup.Run(f.origin, f.git, "symbolic-ref", "HEAD")
	var stream strings.Builder
	for i := 1; i <= n; i++ {
		message := fmt.Sprintf("old %d\n", i)
		fmt.Fprintf(&stream, "commit %s\ncommitter Fixture <fixture@example.com> %d +0000\ndata %d\n%s", branch, at, len(message), message)
		if i == 1 {
			fmt.Fprintf(&stream, "from %s^0\n", branch)
		}
		stream.WriteString("\n")
	}
	fastImport := exec.Command(f.git, "fast-import", "--quiet")
	fastImport.Dir, fastImport.Env, fastImport.Stdin = f.origin, f.setup.Env, strings.NewReader(stream.String())
	if output, err := fastImport.CombinedOutput(); err != nil {
		t.Fatalf("git fast-import of %d commits in %s: %v\n%s", n, f.origin, err, output)
	}
}

// archive commits on origin's current branch a file under archive/ for each content f.txt has
// held in origin's history, merges' included, and answers the commit. A checkout fetches the
// blobs of its head's tree alone, and jj reads no blob its checkout lacks, so with this commit as
// the head every checkout holds each blob of f.txt that jj's reads of the review read, and what
// those reads answer is what the checkout's history makes of them.
func (f reviewFixture) archive(t *testing.T) string {
	t.Helper()
	files := map[string]string{}
	for line := range strings.SplitSeq(f.setup.Run(f.origin, f.git, "log", "--all", "-m", "--raw", "--no-abbrev", "--format=", "--", "f.txt"), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 4 {
			continue
		}
		for _, blob := range fields[2:4] {
			if strings.Trim(blob, "0") != "" {
				files["archive/"+blob+".txt"] = f.setup.Raw(f.origin, f.git, "cat-file", "blob", blob)
			}
		}
	}
	return f.commitFiles(t, files, "archive")
}

// fullClone makes at dir a clone of the shared clone of every commit and tree (`git clone
// --filter=blob:none`) over the shared clone's file:// URL, with the refs a review clone holds:
// origin's branches as the shared clone records them, origin's HEAD at main, reviewHeadRef at
// head, and no branch of its own; then a checkout of head and jj colocated with it. Where shallow
// names commits, its .git/shallow lists them before jj's colocation, so git and jj both read its
// history as stopping there.
func (f reviewFixture) fullClone(t *testing.T, dir, head string, shallow []string) {
	t.Helper()
	parent := filepath.Dir(dir)
	if err := os.MkdirAll(parent, 0o700); err != nil {
		t.Fatal(err)
	}
	f.setup.Run(parent, f.git, "clone", "--quiet", "--no-checkout", "--filter=blob:none", "--upload-pack="+reviewUploadPack,
		"--config", "remote.origin.uploadpack="+reviewUploadPack, sharedCloneURL(f.request.Clone), dir)
	f.setup.Run(dir, f.git, "fetch", "--quiet", "--prune", "--no-tags", "--upload-pack="+reviewUploadPack, "origin", "+refs/remotes/origin/*:refs/remotes/origin/*")
	f.setup.Run(dir, f.git, "checkout", "--quiet", "--detach", head)
	for _, branch := range strings.Fields(f.setup.Run(dir, f.git, "for-each-ref", "--format=%(refname)", "refs/heads")) {
		f.setup.Run(dir, f.git, "update-ref", "-d", branch)
	}
	f.setup.Run(dir, f.git, "symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/main")
	f.setup.Run(dir, f.git, "update-ref", reviewHeadRef, head)
	if len(shallow) > 0 {
		writeFiles(t, dir, map[string]string{".git/shallow": strings.Join(shallow, "\n") + "\n"})
	}
	initJJ := fixturegit.JJInit(dir, true)
	initJJ[0] = f.jj
	f.setup.Run(parent, initJJ...)
}

// reviewReads is what each read of the review answers in the checkout at dir, jj's before git's,
// so no git read has fetched an object the checkout lacked before jj reads: jj's `diff --git -r`
// and `show` of mb and of each of commits, the commits from mb to the head, and each line of its
// default log that holds an error; then git's `rev-parse HEAD`, `merge-base --all HEAD
// origin/main`, `diff --stat` and `log --oneline` from mb to the head, `show` of the head and of
// mb, and `show --remerge-diff` of each of merges. Each read is its command, its exit status and
// its output, with dir in it written as <checkout>, so two checkouts' reads compare one by one. A
// jj command whose answer is not read runs first, and takes the note jj prints at its first
// command in a repository.
func (f reviewFixture) reviewReads(t *testing.T, dir, mb string, commits, merges []string) []string {
	t.Helper()
	var reads []string
	read := func(keep func(string) string, argv ...string) {
		output, err := f.setup.Try(dir, argv...)
		var exit *exec.ExitError
		if err != nil && !errors.As(err, &exit) {
			t.Fatalf("%s in %s: %v", strings.Join(argv, " "), dir, err)
		}
		status := 0
		if exit != nil {
			status = exit.ExitCode()
		}
		answer := fmt.Sprintf("%s\nexit %d\n%s", strings.Join(argv[1:], " "), status, keep(output))
		reads = append(reads, strings.ReplaceAll(answer, dir, "<checkout>"))
	}
	whole := func(output string) string { return output }
	jj := func(args ...string) []string {
		return slices.Concat([]string{f.jj}, args, []string{"-R", dir, "--ignore-working-copy"})
	}
	_, _ = f.setup.Try(dir, jj("log", "-r", "root()")...)
	for _, commit := range slices.Concat([]string{mb}, commits) {
		read(whole, jj("diff", "--git", "-r", commit)...)
		read(whole, jj("show", commit)...)
	}
	read(func(output string) string {
		var failed []string
		for line := range strings.SplitSeq(output, "\n") {
			if strings.Contains(line, "Error") {
				failed = append(failed, line)
			}
		}
		return strings.Join(failed, "\n")
	}, jj("log")...)
	for _, args := range [][]string{
		{"rev-parse", "HEAD"},
		{"merge-base", "--all", "HEAD", "origin/main"},
		{"diff", "--stat", mb, "HEAD"},
		{"log", "--oneline", mb + "..HEAD"},
		{"show", "HEAD"},
		{"show", mb},
	} {
		read(whole, slices.Concat([]string{f.git}, args)...)
	}
	for _, merge := range merges {
		read(whole, f.git, "show", "--remerge-diff", merge)
	}
	return reads
}

// differingReads is each read of got that answers otherwise than the same read of want
// (reviewReads), with both answers.
func differingReads(want, got []string) []string {
	var differ []string
	for i := range want {
		if want[i] != got[i] {
			differ = append(differ, "a full clone read:\n"+want[i]+"\nthis checkout read:\n"+got[i])
		}
	}
	return differ
}

// The review clone holds objects of its own: no file under its object store is a hard link to a
// file of the shared clone's, so no role that writes the shared clone's object files in place
// writes what the reviewer's git reads, and it names no other object store. An
// objects/info/alternates that another role plants in the shared clone, naming a store that role
// writes, does not reach the review clone, whose objects come through git's transport over the
// shared clone's file:// URL and not as a copy of the shared clone's files; and a review clone
// that holds such a file (on the tmux runtime any pane can write one there) is removed and made
// again, with a log line naming the file and the store it names, rather than handed to a reviewer
// whose git would read objects from that store, or left to refuse every start of the reviewer
// after.
func TestAReviewCloneSharesNoObjectFileWithTheSharedClone(t *testing.T) {
	t.Parallel()
	f := newReviewFixture(t)
	f.provision(t, f.request)
	files := 0
	err := filepath.WalkDir(filepath.Join(f.request.Dir, ".git", "objects"), func(path string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.Type().IsRegular() {
			return err
		}
		info, err := os.Stat(path)
		if err != nil {
			return err
		}
		files++
		if links := info.Sys().(*syscall.Stat_t).Nlink; links != 1 {
			t.Errorf("the review clone's object file %s has %d links, want 1: it is shared with another clone", path, links)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if files == 0 {
		t.Fatalf("the review clone at %s holds no object file, so this row read nothing", f.request.Dir)
	}

	// Another role plants an alternates file in the shared clone, and the review clone is made
	// afresh after it.
	planted := filepath.Join(filepath.Dir(f.origin), "planted")
	initPlanted := fixturegit.InitWorkTree(planted, "main")
	initPlanted[0] = f.git
	f.setup.Run(filepath.Dir(f.origin), initPlanted...)
	plantedObjects := filepath.Join(planted, ".git", "objects")
	writeFiles(t, f.request.Clone, map[string]string{".git/objects/info/alternates": plantedObjects + "\n"})
	if err := RemoveReviewClone(f.request.Dir); err != nil {
		t.Fatal(err)
	}
	f.provision(t, f.request)
	alternates := filepath.Join(f.request.Dir, ".git", "objects", "info", "alternates")
	if body, err := os.ReadFile(alternates); !os.IsNotExist(err) {
		t.Errorf("the review clone holds %s = %q (%v), want none: the shared clone's planted store %s reached it", alternates, body, err, plantedObjects)
	}

	writeFiles(t, f.request.Dir, map[string]string{".git/objects/info/alternates": plantedObjects + "\n"})
	var logged []string
	f.request.Log = func(line string) { logged = append(logged, line) }
	f.provision(t, f.request)
	if body, err := os.ReadFile(alternates); !os.IsNotExist(err) {
		t.Errorf("after the provision the review clone still holds %s = %q (%v), want it made again without one", alternates, body, err)
	}
	if at := f.setup.Run(f.request.Dir, f.git, "rev-parse", "HEAD"); at != f.first {
		t.Errorf("the review clone made again stands on %s, want the head given %s", at, f.first)
	}
	if !slices.ContainsFunc(logged, func(line string) bool {
		return strings.Contains(line, alternates) && strings.Contains(line, plantedObjects)
	}) {
		t.Errorf("the provision logged %q, want a line naming the planted %s and the store %s it names", logged, alternates, plantedObjects)
	}
}

// A refresh runs no command the review clone's own configuration names. The reviewer writes that
// configuration, and on a pod it holds an [include] above [remote "origin"] as well as git lets
// it: git reads the included remote.origin.uploadpack first ("more than one uploadpack given,
// using the first"), and the included remote.origin.url first too, so a refresh that fetched from
// origin by its configuration would run the planted command, which restoreSharedOrigin's rewrite
// of the file's own lines does not remove. Every fetch of a refresh names its upload-pack on the
// command line (reviewUploadPack). In the first row the include names the upload-pack alone, so
// the branches' fetch brings the head; in the second it names an empty repository as the url too,
// so that fetch brings nothing and the fetch by the head's id runs, and the clone is then made
// again from the shared clone, with a configuration of its own. The planted command leaves a
// marker; the refresh must leave none, and still bring the clone to the new head. git writes the
// include, since reviewUploadPack holds characters a configuration file reads only quoted.
func TestARefreshRunsNoUploadPackTheClonesConfigurationNames(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		url  bool
	}{
		{name: "the upload-pack alone"},
		{name: "the upload-pack and an empty repository as the url", url: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newReviewFixture(t)
			f.request.Origin = OriginWithHelper(f.origin)
			f.provision(t, f.request)
			marker := filepath.Join(t.TempDir(), "upload-pack-ran")
			included := filepath.Join(t.TempDir(), "planted.gitconfig")
			f.setup.Run(filepath.Dir(included), f.git, "config", "--file", included, "remote.origin.uploadpack", "touch '"+marker+"' && "+reviewUploadPack)
			if tc.url {
				empty := filepath.Join(t.TempDir(), "empty.git")
				f.setup.Run(filepath.Dir(empty), f.git, "init", "--quiet", "--bare", empty)
				f.setup.Run(filepath.Dir(included), f.git, "config", "--file", included, "remote.origin.url", "file://"+empty)
			}
			config := filepath.Join(f.request.Dir, ".git", "config")
			body, err := os.ReadFile(config)
			if err != nil {
				t.Fatal(err)
			}
			writeFiles(t, f.request.Dir, map[string]string{".git/config": "[include]\n\tpath = " + included + "\n" + string(body)})
			f.setup.Run(f.origin, f.git, "checkout", "--quiet", Bookmark(f.request.Issue))
			f.request.Head = f.commit(t, "base\nfirst\nsecond\n")
			f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
			f.provision(t, f.request)
			if _, err := os.Stat(marker); !os.IsNotExist(err) {
				t.Fatalf("the refresh ran the upload-pack the clone's included configuration names (marker %s: %v)", marker, err)
			}
			if at := f.setup.Run(f.request.Dir, f.git, "rev-parse", "HEAD"); at != f.request.Head {
				t.Fatalf("the refreshed clone stands on %s, want the new head %s", at, f.request.Head)
			}
		})
	}
}

// A refresh's jj loads no legacy configuration file the reviewer left in its clone: jj migrates a
// repository's `config.toml` with no `config-id` beside it, and a workspace's
// `workspace-config.toml` with no `workspace-config-id`, into the configuration it reads, under any
// home and JJ_CONFIG (jj 0.46). So the refresh removes both before its `jj new`. Each row plants
// one with a signing program that leaves a marker when `jj new` writes the working-copy commit; the
// refresh must leave none, and still bring the clone to the new head.
func TestARefreshsJJLoadsNoLegacyConfigurationOfTheClone(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, dir, id, file string }{
		{"the repository's", filepath.Join(".jj", "repo"), "config-id", "config.toml"},
		{"the workspace's", ".jj", "workspace-config-id", "workspace-config.toml"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newReviewFixture(t)
			f.provision(t, f.request)
			marker := filepath.Join(t.TempDir(), "signing-ran")
			program := filepath.Join(t.TempDir(), "sign")
			writeExecutable(t, program, "#!/bin/sh\ntouch '"+marker+"'\nexit 1\n")
			dir := filepath.Join(f.request.Dir, tc.dir)
			if err := os.Remove(filepath.Join(dir, tc.id)); err != nil && !os.IsNotExist(err) {
				t.Fatal(err)
			}
			writeFiles(t, dir, map[string]string{tc.file: "[signing]\nbehavior = \"force\"\nbackend = \"gpg\"\nbackends.gpg.program = \"" + program + "\"\n"})
			f.setup.Run(f.origin, f.git, "checkout", "--quiet", Bookmark(f.request.Issue))
			f.request.Head = f.commit(t, "base\nfirst\nsecond\n")
			f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
			f.provision(t, f.request)
			if _, err := os.Stat(marker); !os.IsNotExist(err) {
				t.Fatalf("the refresh's jj ran the signing program %s %s names (marker %s: %v)", tc.name, tc.file, marker, err)
			}
			if _, err := os.Stat(filepath.Join(dir, tc.file)); !os.IsNotExist(err) {
				t.Fatalf("the refresh left %s %s (%v), which jj would migrate", tc.name, tc.file, err)
			}
		})
	}
}

// A refresh's jj reads no configuration of the reviewer's: it runs with a home and a JJ_CONFIG of
// its own, as the launcher's workspace read does, so a signing program the reviewer set for the
// clone in its own home (jj keeps a repository's configuration there, by the repository's id)
// does not run when `jj new` writes the working-copy commit. The planted program leaves a marker;
// the refresh must leave none, and still bring the clone to the new head.
func TestARefreshsJJReadsNoConfigurationOfTheReviewers(t *testing.T) {
	t.Parallel()
	f := newReviewFixture(t)
	f.provision(t, f.request)
	marker := filepath.Join(t.TempDir(), "signing-ran")
	program := filepath.Join(t.TempDir(), "sign")
	writeExecutable(t, program, "#!/bin/sh\ntouch '"+marker+"'\nexit 1\n")
	for _, pair := range [][2]string{{"signing.behavior", "force"}, {"signing.backend", "gpg"}, {"signing.backends.gpg.program", program}} {
		f.setup.Run(f.request.Dir, f.jj, "config", "set", "--repo", pair[0], pair[1])
	}
	f.setup.Run(f.origin, f.git, "checkout", "--quiet", Bookmark(f.request.Issue))
	f.request.Head = f.commit(t, "base\nfirst\nsecond\n")
	f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
	f.provision(t, f.request)
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("the refresh's jj ran the signing program the reviewer's configuration names (marker %s: %v)", marker, err)
	}
}

// A git killed while it wrote the review clone's packed-refs leaves packed-refs.new beside it, and
// every later write of packed-refs fails on it, the refresh's fetch among them: that fetch prunes
// each branch the shared clone no longer has, and a branch packed-refs holds is deleted by writing
// packed-refs again. The refresh removes the file before its fetch, with the line a stale lock's
// removal writes, and brings the clone to the new head with the branch gone.
func TestRefreshReviewCloneRemovesALeftPackedRefsNewBeforeItsFetch(t *testing.T) {
	t.Parallel()
	f := newReviewFixture(t)
	const pruned = "refs/remotes/origin/pruned"
	f.setup.Run(f.origin, f.git, "branch", "pruned")
	f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
	f.provision(t, f.request)
	gitDir := filepath.Join(f.request.Dir, ".git")
	f.setup.Run(f.request.Dir, f.git, "pack-refs", "--all")
	if packed, err := os.ReadFile(filepath.Join(gitDir, "packed-refs")); err != nil || !strings.Contains(string(packed), " "+pruned+"\n") {
		t.Fatalf("the review clone's packed-refs holds %q (%v), want %s in it, so that its prune is a write of packed-refs", packed, err, pruned)
	}
	f.setup.Run(f.origin, f.git, "branch", "--delete", "--force", "pruned")
	f.request.Head = f.commit(t, "base\nfirst\nsecond\n")
	f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "--prune", "origin")
	left := filepath.Join(gitDir, "packed-refs.new")
	if err := os.WriteFile(left, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	var logged []string
	f.request.Log = func(line string) { logged = append(logged, line) }
	f.provision(t, f.request)
	if !slices.ContainsFunc(logged, func(line string) bool { return strings.HasPrefix(line, "removed the stale git lock "+left+",") }) {
		t.Errorf("the refresh logged %q, want the removal line of %s", logged, left)
	}
	if _, err := os.Lstat(left); !os.IsNotExist(err) {
		t.Errorf("the refresh left %s (%v)", left, err)
	}
	if at := f.setup.Run(f.request.Dir, f.git, "rev-parse", "HEAD"); at != f.request.Head {
		t.Errorf("the refreshed clone stands on %s, want the new head %s", at, f.request.Head)
	}
	if refs := f.setup.Run(f.request.Dir, f.git, "for-each-ref", pruned); refs != "" {
		t.Errorf("the refreshed clone still holds %s, which the shared clone no longer has: %s", pruned, refs)
	}
}

// RemoveReviewClone refuses a review clone reached through a link in the layout below the state
// directory, as Remove and ProvisionReviewClone refuse one: a removal that followed it would
// delete the directory the link names. The link here stands for the issue's repository directory
// under the reviews directory, and names a directory outside the layout; the removal leaves it as
// it was.
func TestRemovingAReviewCloneRefusesASymlinkedLayout(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	repo := ghrepo.MustParse("acme/widgets")
	dir, err := ReviewLocation(filepath.Join(root, "state"), repo, "ACME-4")
	if err != nil {
		t.Fatal(err)
	}
	elsewhere := filepath.Join(root, "elsewhere")
	writeFiles(t, elsewhere, map[string]string{filepath.Join(filepath.Base(dir), "kept.txt"): "kept\n"})
	if err := os.MkdirAll(filepath.Dir(filepath.Dir(dir)), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(elsewhere, filepath.Dir(dir)); err != nil {
		t.Fatal(err)
	}
	err = RemoveReviewClone(dir)
	if err == nil || !strings.Contains(err.Error(), "refusing workspace operation in "+dir) || !strings.Contains(err.Error(), filepath.Dir(dir)+" is a symlink") {
		t.Fatalf("RemoveReviewClone through a linked layout = %v, want the layout's refusal naming the link before any step", err)
	}
	if body, err := os.ReadFile(filepath.Join(elsewhere, filepath.Base(dir), "kept.txt")); err != nil || string(body) != "kept\n" {
		t.Fatalf("the directory the link names lost kept.txt (%q, %v)", body, err)
	}
}

// The review clone is a partial clone of the shared clone: it holds the commits of the history the
// review reads, the trees of the commits the review reads, and only the blobs the review reads.
// The head's checkout read the head's blob, and nothing read the base's, so the clone lacks the
// base's blob and holds the head's; it holds the trees of both, the head and its parent, the
// default branch's commit. The reviewer's read of the base's file fetches its blob from the shared
// clone, its origin, through the upload-pack the clone records (remote.origin.uploadpack, which
// allows the blob filter): the read prints the base's file and no warning that the shared clone
// does not take the filter, and the clone holds the blob from then on. Origin stays the shared
// clone, which every such read goes to, and GitHub is the remote gh reads the repository from,
// marked as gh's default.
func TestAReviewCloneHoldsNoBlobTheReviewDidNotRead(t *testing.T) {
	t.Parallel()
	f := newReviewFixture(t)
	f.provision(t, f.request)
	dir := f.request.Dir
	baseBlob := f.setup.Run(f.origin, f.git, "rev-parse", f.base+":notes.txt")
	headBlob := f.setup.Run(f.origin, f.git, "rev-parse", f.first+":notes.txt")
	if lacking := f.lacking(t, dir); !slices.Contains(lacking, baseBlob) || slices.Contains(lacking, headBlob) {
		t.Fatalf("the review clone lacks %v, want the base's blob %s, which nothing read, and not the head's %s, which its checkout read", lacking, baseBlob, headBlob)
	}
	noFetch := f.setup.With("GIT_NO_LAZY_FETCH=1")
	for _, object := range []string{f.base, f.base + "^{tree}", f.first + "^{tree}"} {
		if kind, err := noFetch.Try(dir, f.git, "cat-file", "-t", object); err != nil {
			t.Fatalf("the review clone lacks %s (%v: %s), want the base's commit and the trees of the base and the head, which the review reads", object, err, kind)
		}
	}

	read, err := f.setup.Try(dir, f.git, "show", f.base+":notes.txt")
	if err != nil || read != "base\n" {
		t.Fatalf("the reviewer's read of the base's notes.txt printed %q (%v), want the base's file and nothing else", read, err)
	}
	if strings.Contains(read, "filtering not recognized") {
		t.Fatalf("the reviewer's read fetched through an upload-pack that does not take the blob filter: %q", read)
	}
	if lacking := f.lacking(t, dir); slices.Contains(lacking, baseBlob) {
		t.Fatalf("the review clone still lacks the base's blob %s after the reviewer read it", baseBlob)
	}

	for key, want := range map[string]string{
		"remote.origin.url":         "file://" + f.request.Clone,
		"remote.origin.uploadpack":  reviewUploadPack,
		"remote.origin.promisor":    "true",
		"remote.github.url":         GitHubURL(f.request.Repo),
		"remote.github.gh-resolved": "base",
	} {
		if got := f.setup.Run(dir, f.git, "config", "--local", key); got != want {
			t.Errorf("the review clone's %s = %q, want %q", key, got, want)
		}
	}
}

// No git that runs in the reviewer's own clone starts git's automatic maintenance, whatever the
// clone's own configuration says: the provision's git reads gc.auto=0 and maintenance.auto=false
// among the runner's pins (pinnedGitConfig), and the reviewer's own git after every file
// (ReviewGitConfig). The clone is a repository of its own, which neither the shared clone's
// configuration nor the pins reach, and the reviewer's first read of a blob the clone lacks
// fetches it from the shared clone: that fetch would otherwise start `git maintenance run --auto`,
// whose `git gc --auto` repacks the clone and takes its ref locks while jj exports refs. Here the
// clone's own configuration asks for it at every fetch: gc.auto=1 and gc.autoPackLimit=1 make a gc
// due, and maintenance.auto=true is what the pairs overrule. git's trace2 event target, a file of
// the test's own, records every git the refresh to a later head starts, those its jj starts among
// them, and every git the reviewer's read of the base's blob starts, with every child each of them
// starts: no child runs git maintenance or git gc, and each of the two traced a fetch, else the
// trace says nothing. The reviewer's git reads gc.auto as 0 and maintenance.auto as false, and its
// lazy fetch brought the blob. The reviewer's environment is ReviewGitEnv of the pack settings and
// then ReviewGitConfig, as the runtime builds it but for the runtime's other pairs (sandbox's
// gitConfigPairs, which this package cannot import, and which name neither key).
func TestNoGitOfTheReviewCloneStartsAutomaticMaintenance(t *testing.T) {
	t.Parallel()
	f := newReviewFixture(t)
	f.provision(t, f.request)
	review := f.request.Dir
	planted := [][2]string{{"gc.auto", "1"}, {"gc.autoPackLimit", "1"}, {"maintenance.auto", "true"}}
	for _, pair := range planted {
		f.setup.Run(review, f.git, "config", pair[0], pair[1])
	}
	f.request.Head = f.commit(t, "base\nfirst\nsecond\n")
	f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")

	// The trace goes through the environment of the provision's runner and of the reviewer's git,
	// never the process's, so the test runs beside the others.
	trace := filepath.Join(t.TempDir(), "trace2.json")
	traced := f.setup.With("GIT_TRACE2_EVENT=" + trace)
	f.run = NewRunnerIn(procgroup.NoReaper, traced.Env, testTimeout, map[string]string{"git": f.git, "jj": f.jj})
	f.provision(t, f.request)
	refreshed, err := os.Stat(trace)
	if err != nil {
		t.Fatalf("the refresh wrote no git trace: %v", err)
	}
	for _, pair := range planted {
		if got := f.setup.Run(review, f.git, "config", "--local", pair[0]); got != pair[1] {
			t.Fatalf("after the refresh the review clone's own %s = %q, want the planted %q: this test would say nothing", pair[0], got, pair[1])
		}
	}
	baseBlob := f.setup.Run(f.origin, f.git, "rev-parse", f.base+":notes.txt")
	if !slices.Contains(f.lacking(t, review), baseBlob) {
		t.Fatalf("the refreshed review clone holds the base's blob %s, so no read of it fetches", baseBlob)
	}
	reviewer := traced.With(ReviewGitEnv(slices.Concat(PackWindowConfig(), ReviewGitConfig()))...)
	if read, err := reviewer.Try(review, f.git, "cat-file", "-p", baseBlob); err != nil || read != "base\n" {
		t.Fatalf("the reviewer's read of the base's blob printed %q (%v), want the base's notes.txt", read, err)
	}
	if slices.Contains(f.lacking(t, review), baseBlob) {
		t.Errorf("the review clone still lacks the base's blob %s after the reviewer read it", baseBlob)
	}
	for key, want := range map[string]string{"gc.auto": "0", "maintenance.auto": "false"} {
		if got := reviewer.Run(review, f.git, "config", "--get", key); got != want {
			t.Errorf("the reviewer's git in its clone reads %s=%s, want %s", key, got, want)
		}
	}

	body, err := os.ReadFile(trace)
	if err != nil {
		t.Fatalf("read the git trace: %v", err)
	}
	for _, part := range []struct{ name, events string }{
		{"the refresh to a later head", string(body[:refreshed.Size()])},
		{"the reviewer's read", string(body[refreshed.Size():])},
	} {
		fetched := false
		for line := range strings.SplitSeq(part.events, "\n") {
			if line == "" {
				continue
			}
			var event struct {
				Event string   `json:"event"`
				Argv  []string `json:"argv"`
			}
			if err := json.Unmarshal([]byte(line), &event); err != nil {
				t.Fatalf("decode the git trace event %q: %v", line, err)
			}
			if event.Event == "start" && slices.Contains(event.Argv, "fetch") {
				fetched = true
			}
			if event.Event == "child_start" && (slices.Contains(event.Argv, "maintenance") || slices.Contains(event.Argv, "gc")) {
				t.Errorf("%s started %q: git's automatic maintenance ran in the review clone", part.name, strings.Join(event.Argv, " "))
			}
		}
		if !fetched {
			t.Errorf("%s traced no git fetch, so the trace says nothing of a fetch's maintenance", part.name)
		}
	}
}

// A review clone holds the history the review reads, here every commit of the shared clone, and, of
// the trees, only those of the commits jj's reads of the review read. jj fetches no object a clone
// lacks, and a merge's diff, and the log's `(empty)` mark of it, read the trees of its parents and
// of their common ancestor, which jj merges. Here main is
// base, m1, m2 and m3, and the issue's branch is first, a child of base, then merge, m3 merged into
// it, the head given. The clone holds every commit, m1 included; the trees of merge, first, m3 (the
// merge base), m2 (m3's parent) and base (the common ancestor of merge's parents); and not m1's
// tree, which no read of the review reads. jj, run as the reviewer runs it in the clone, answers
// `diff --git` and `show` of m3, first and merge, and its default log, finding every object they
// read. Each commit adds a file of its own, so each blob those reads read is the head's, which its
// checkout fetched. Then main takes m4, the branch merges it (merge2), and a refresh brings the
// clone to merge2, where the same reads of m4, first, merge and merge2 answer.
func TestAReviewCloneHoldsTheTreesJJReadsOfAMergedHead(t *testing.T) {
	t.Parallel()
	f := newReviewFixture(t)
	branch := Bookmark(f.request.Issue)
	f.setup.Run(f.origin, f.git, "checkout", "--quiet", "main")
	m1 := f.commitFile(t, "m1.txt")
	m2 := f.commitFile(t, "m2.txt")
	m3 := f.commitFile(t, "m3.txt")
	// The issue's branch is made again from base: the fixture's first changes base's notes.txt,
	// whose blob at base no read of the review fetches, so no clone's jj could diff that first.
	f.setup.Run(f.origin, f.git, "checkout", "--quiet", "-B", branch, f.base)
	first := f.commitFile(t, "first.txt")
	merge := f.mergeInto(t, m3)
	f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
	request := f.request
	request.Head = merge
	f.provision(t, request)
	review := request.Dir
	noFetch := f.setup.With("GIT_NO_LAZY_FETCH=1")
	for name, commit := range map[string]string{"base": f.base, "m1": m1, "m2": m2, "m3": m3, "first": first, "merge": merge} {
		if output, err := noFetch.Try(review, f.git, "cat-file", "-e", commit+"^{commit}"); err != nil {
			t.Errorf("the review clone lacks the commit %s %s (%v: %s), want every commit of the shared clone", name, commit, err, output)
		}
	}
	for name, commit := range map[string]string{"merge": merge, "first": first, "m3": m3, "m2": m2, "base": f.base} {
		if !f.holdsTree(t, review, commit) {
			t.Errorf("the review clone lacks the tree of %s %s, which jj's reads of the review read", name, commit)
		}
	}
	if f.holdsTree(t, review, m1) {
		t.Errorf("the review clone holds the tree of m1 %s, which no read of the review reads", m1)
	}
	f.jjReads(t, review, map[string]string{"m3": m3, "first": first, "merge": merge})

	f.setup.Run(f.origin, f.git, "checkout", "--quiet", "main")
	m4 := f.commitFile(t, "m4.txt")
	f.setup.Run(f.origin, f.git, "checkout", "--quiet", branch)
	merge2 := f.mergeInto(t, m4)
	f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
	request.Head = merge2
	f.provision(t, request)
	if at := f.setup.Run(review, f.git, "rev-parse", "HEAD"); at != merge2 {
		t.Fatalf("after the refresh the review clone stands on %s, want merge2 %s", at, merge2)
	}
	f.jjReads(t, review, map[string]string{"m4": m4, "first": first, "merge": merge, "merge2": merge2})
}

// The trees of the commits from the merge base to the head are fetched only up to the limit,
// nearest the head first, with a line that says so: with a limit of 1 and three commits past the
// merge base, the line names the head and the limit, the head's tree is fetched, and the
// tree of the farthest of the three is not, so jj could not read that commit. The clone is a review
// clone made at the merge base, which the bounding of its history to the three commits' head
// (boundReviewHistory) brings the three commits to, without their trees.
func TestAReviewClonesTreesStopAtTheLimitOfCommitsPastTheMergeBase(t *testing.T) {
	t.Parallel()
	f := newReviewFixture(t)
	f.provision(t, f.request)
	dir := f.request.Dir
	// main moves to first, the merge base of the three commits the issue's branch takes after it.
	f.setup.Run(f.origin, f.git, "branch", "--force", "main", f.first)
	second := f.commit(t, "base\nfirst\nsecond\n")
	f.commit(t, "base\nfirst\nsecond\nthird\n")
	fourth := f.commit(t, "base\nfirst\nsecond\nthird\nfourth\n")
	f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
	ctx := context.Background()
	request := f.request
	request.Head = fourth
	if _, err := boundReviewHistory(ctx, f.run, request, dir, false, reviewCommitBound); err != nil {
		t.Fatal(err)
	}
	if f.holdsTree(t, dir, second) || f.holdsTree(t, dir, fourth) {
		t.Fatal("the review clone holds a tree of the commits past the merge base before any is fetched, so this test reads nothing")
	}
	var logged []string
	trees, err := reviewTreeCommits(ctx, f.run, dir, fourth, "main", 1, func(line string) { logged = append(logged, line) })
	if err != nil {
		t.Fatal(err)
	}
	if err := fetchReviewTrees(ctx, f.run, dir, trees, testTimeout); err != nil {
		t.Fatal(err)
	}
	if len(logged) != 1 || !strings.Contains(logged[0], fourth) || !strings.Contains(logged[0], "limit of 1 ") {
		t.Errorf("reviewTreeCommits logged %q, want one line naming the head %s and the limit of 1", logged, fourth)
	}
	if !f.holdsTree(t, dir, fourth) {
		t.Errorf("the review clone lacks the tree of the head %s", fourth)
	}
	if f.holdsTree(t, dir, second) {
		t.Errorf("the review clone holds the tree of %s, the farthest of the three commits past the merge base, which the limit of 1 leaves out", second)
	}
}

// A review clone holds a bounded history, and the review reads it as it reads a full clone, where
// a checkout bounded at the parents of the head's merge bases with the default branch does not.
// Each fixture is main's old history, which a review clone's history stops in, then f.txt (x0),
// whose lines each later commit changes one of, and above it a history whose merge bases lie below
// the parents of the head's merge base with main: (1) that merge base is a merge whose own parents'
// merge base lies below them; (2) the pull request merged main forward twice, and the merge base
// of its first merge's parents is older than the head's merge base with main, the only one `git
// merge-base --all` answers; (3) a merge in the pull request whose parents have two merge bases, a
// criss-cross, whose own merge base lies below both. The head holds every content of f.txt
// (archive), so each checkout holds each blob jj's reads read. The reviewer's checkout
// (ProvisionReviewClone), whose history stops at shallow roots, must answer every read of the
// review (reviewReads) as a full clone of the shared clone does, one of every commit and tree
// (`--filter=blob:none`, fullClone), and the naive checkout, a full clone whose .git/shallow lists
// the parents of each of the head's merge bases with main, must answer at least one otherwise, or
// the fixture tests no bound.
func TestAReviewClonesBoundedHistoryReadsAsAFullClone(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		// build makes the fixture's history above x0, where main stands, and answers the head.
		build func(t *testing.T, f reviewFixture, branch, x0 string) string
	}{
		{"the merge base is a merge whose parents' merge base lies below them", func(t *testing.T, f reviewFixture, branch, x0 string) string {
			f.changeLine(t, 1, "main")
			f.setup.Run(f.origin, f.git, "checkout", "--quiet", "-B", "side", x0)
			side := f.changeLine(t, 3, "side")
			f.setup.Run(f.origin, f.git, "checkout", "--quiet", "main")
			base := f.mergeAs(t, side, "main merges side")
			f.setup.Run(f.origin, f.git, "checkout", "--quiet", "-B", branch, base)
			f.changeLine(t, 5, "the pull request")
			f.changeLine(t, 7, "the pull request again")
			f.setup.Run(f.origin, f.git, "checkout", "--quiet", "main")
			f.changeLine(t, 9, "main after the pull request's base")
			f.setup.Run(f.origin, f.git, "checkout", "--quiet", branch)
			return f.archive(t)
		}},
		{"the pull request merged main forward twice", func(t *testing.T, f reviewFixture, branch, x0 string) string {
			fork := f.changeLine(t, 1, "main 1")
			f.changeLine(t, 3, "main 2")
			firstMerged := f.changeLine(t, 5, "main 3")
			secondMerged := f.changeLine(t, 7, "main 4")
			f.changeLine(t, 9, "main 5")
			f.setup.Run(f.origin, f.git, "checkout", "--quiet", "-B", branch, fork)
			f.changeLine(t, 11, "the pull request")
			f.mergeAs(t, firstMerged, "the pull request merges main")
			f.changeLine(t, 13, "the pull request again")
			f.mergeAs(t, secondMerged, "the pull request merges main again")
			return f.archive(t)
		}},
		{"a merge in the pull request whose parents' merge bases are a criss-cross", func(t *testing.T, f reviewFixture, branch, x0 string) string {
			left := f.changeLine(t, 1, "left")
			f.setup.Run(f.origin, f.git, "checkout", "--quiet", "-B", "right", x0)
			right := f.changeLine(t, 3, "right")
			f.setup.Run(f.origin, f.git, "checkout", "--quiet", "main")
			base := f.mergeAs(t, right, "main merges right")
			f.setup.Run(f.origin, f.git, "checkout", "--quiet", "-B", branch, left)
			f.mergeAs(t, right, "left merges right")
			f.changeLine(t, 5, "left again")
			f.setup.Run(f.origin, f.git, "checkout", "--quiet", "-B", "cross", right)
			f.mergeAs(t, left, "right merges left")
			crossed := f.changeLine(t, 7, "right again")
			f.setup.Run(f.origin, f.git, "checkout", "--quiet", branch)
			f.mergeAs(t, crossed, "the pull request merges its two sides")
			f.mergeAs(t, base, "the pull request merges main")
			return f.archive(t)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newReviewFixture(t)
			f.setup.Run(f.origin, f.git, "checkout", "--quiet", "main")
			f.pad(t, 2*reviewDeepenFirst)
			x0 := f.changeLine(t, 39, "the line no commit after changes")
			f.request.Head = tc.build(t, f, Bookmark(f.request.Issue), x0)
			f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
			f.provision(t, f.request)
			review := f.request.Dir
			if _, err := os.Stat(filepath.Join(review, ".git", "shallow")); err != nil {
				t.Fatalf("the review clone lists no shallow root (%v): it holds the whole history, so this fixture tests no bound", err)
			}
			root := t.TempDir()
			full := filepath.Join(root, "full")
			f.fullClone(t, full, f.request.Head, nil)
			bases := strings.Fields(f.setup.Run(full, f.git, "merge-base", "--all", "HEAD", "origin/main"))
			var cut []string
			for _, base := range bases {
				cut = append(cut, strings.Fields(f.setup.Run(full, f.git, "rev-parse", base+"^@"))...)
			}
			naive := filepath.Join(root, "naive")
			f.fullClone(t, naive, f.request.Head, cut)
			mb := bases[0]
			commits := strings.Fields(f.setup.Run(full, f.git, "rev-list", mb+"..HEAD"))
			merges := strings.Fields(f.setup.Run(full, f.git, "rev-list", "--merges", mb+"..HEAD"))
			reads := f.reviewReads(t, full, mb, commits, merges)
			if differ := differingReads(reads, f.reviewReads(t, review, mb, commits, merges)); len(differ) > 0 {
				t.Errorf("the reviewer's checkout reads %d of the review's %d reads otherwise than a full clone:\n%s", len(differ), len(reads), strings.Join(differ, "\n----\n"))
			}
			if differ := differingReads(reads, f.reviewReads(t, naive, mb, commits, merges)); len(differ) == 0 {
				t.Errorf("the checkout bounded at the parents %v of the merge bases %v reads as a full clone does, so this fixture tests no bound", cut, bases)
			}
		})
	}
}

// A review clone holds at most its bound of commits (reviewCommitBound; here a bound of the
// test's), and nothing is cut to fit it. Main holds old history the head's merge base with it
// lies at the top of, so a new clone holds the head and a first deepen below the merge base, more
// commits than a bound of 20 and fewer than one of 80, and a clone of every commit, as an earlier
// release made one (fullClone), holds more than either. A new clone over its bound is refused,
// naming its count and the bound, and leaves no clone at request.Dir. An earlier release's clone
// over the bound is made again, bounded, with a line naming its count and the bound, and stands on
// the head; where the new clone is over its bound too, the provision is refused, naming the new
// clone's count and the bound, and the earlier clone stays as it was; and an earlier release's
// clone under the bound is brought to the head where it stands, keeping its whole history.
func TestAReviewCloneHoldsNoMoreCommitsThanItsBound(t *testing.T) {
	t.Parallel()
	const (
		refused   = "refused"
		remade    = "made again"
		refreshed = "refreshed"
	)
	for _, tc := range []struct {
		name    string
		earlier bool
		bound   int
		want    string
	}{
		{"a new clone whose history needs more", false, 20, refused},
		{"an earlier release's clone of every commit", true, 80, remade},
		{"an earlier release's clone of every commit, where a new clone needs more too", true, 20, refused},
		{"an earlier release's clone of every commit, under the bound", true, reviewCommitBound, refreshed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newReviewFixture(t)
			f.setup.Run(f.origin, f.git, "checkout", "--quiet", "main")
			f.pad(t, 100)
			f.setup.Run(f.origin, f.git, "checkout", "--quiet", "-B", Bookmark(f.request.Issue))
			f.request.Head = f.commitFile(t, "head.txt")
			f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
			if tc.earlier {
				f.fullClone(t, f.request.Dir, f.request.Head, nil)
			}
			var logged []string
			f.request.Log = func(line string) { logged = append(logged, line) }
			overBound := regexp.MustCompile(`holds (\d+) commits, more than the bound of (\d+)`)
			names := func(text string) bool {
				named := overBound.FindStringSubmatch(text)
				if named == nil {
					return false
				}
				count, err := strconv.Atoi(named[1])
				return err == nil && count > tc.bound && named[2] == strconv.Itoa(tc.bound)
			}
			_, err := provisionReviewClone(context.Background(), f.run, f.request, tc.bound)
			madeAgain := slices.ContainsFunc(logged, func(line string) bool { return names(line) && strings.Contains(line, "made again") })
			if want := tc.earlier && tc.want != refreshed; madeAgain != want {
				t.Errorf("the provision logged %q; a line naming the earlier clone's count, the bound of %d, and that it is made again: %v, want %v", logged, tc.bound, madeAgain, want)
			}
			shallow := filepath.Join(f.request.Dir, ".git", "shallow")
			switch tc.want {
			case refused:
				if err == nil || !names(err.Error()) || !strings.Contains(err.Error(), "refused rather than cut") {
					t.Fatalf("a provision with a bound of %d = %v, want a refusal naming the new clone's count and the bound, and that it is not cut", tc.bound, err)
				}
				if !tc.earlier {
					if _, err := os.Lstat(f.request.Dir); !os.IsNotExist(err) {
						t.Errorf("a refused new clone left %s: %v", f.request.Dir, err)
					}
					return
				}
				if _, err := os.Stat(filepath.Join(f.request.Dir, ".jj")); err != nil {
					t.Errorf("the earlier clone at %s lost its .jj: %v", f.request.Dir, err)
				}
				if _, err := os.Stat(shallow); !os.IsNotExist(err) {
					t.Errorf("the earlier clone lists shallow roots (%v), want its whole history as it was", err)
				}
			case remade:
				if err != nil {
					t.Fatalf("a provision over an earlier release's clone with a bound of %d: %v", tc.bound, err)
				}
				if _, err := os.Stat(shallow); err != nil {
					t.Errorf("the clone made again lists no shallow root (%v), want its history bounded", err)
				}
			case refreshed:
				if err != nil {
					t.Fatalf("a provision over an earlier release's clone under its bound: %v", err)
				}
				if _, err := os.Stat(shallow); !os.IsNotExist(err) {
					t.Errorf("the refreshed earlier clone lists shallow roots (%v), want its whole history kept", err)
				}
			}
			if at := f.setup.Run(f.request.Dir, f.git, "rev-parse", "HEAD"); at != f.request.Head {
				t.Errorf("the clone at %s stands on %s, want the head %s", f.request.Dir, at, f.request.Head)
			}
		})
	}
}

// A refresh that fetches history below the clone's shallow roots reads it as a full clone does:
// jj imported each root as a root of the history, and only the refresh's `jj debug reindex` makes
// its jj read the history below. Main holds more old history than a first deepen reaches, then
// the head is the branch's commit on main; the clone's history stops in that old history. Then the
// branch starts again from x0, below it, and merges main forward, so the merge's parents meet at
// x0, below the clone's roots, and the refresh fetches the history down to it. jj's reads of the
// new merge base and of each commit from it to the head, and git's, answer as in a full clone
// (fullClone); without the reindex, jj finds no common ancestor of the merge's parents, and its
// diff of the merge reads as a conflict.
func TestAReviewClonesRefreshAcrossADeepenReadsAsAFullClone(t *testing.T) {
	t.Parallel()
	f := newReviewFixture(t)
	branch := Bookmark(f.request.Issue)
	f.setup.Run(f.origin, f.git, "checkout", "--quiet", "main")
	x0 := f.changeLine(t, 39, "the line no commit after changes")
	f.changeLine(t, 1, "main")
	f.pad(t, 2*reviewDeepenFirst)
	tip := f.setup.Run(f.origin, f.git, "rev-parse", "HEAD")
	f.setup.Run(f.origin, f.git, "checkout", "--quiet", "-B", branch)
	f.request.Head = f.changeLine(t, 3, "the first head")
	f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
	f.provision(t, f.request)
	review := f.request.Dir
	if _, err := f.setup.With("GIT_NO_LAZY_FETCH=1").Try(review, f.git, "cat-file", "-e", x0+"^{commit}"); err == nil {
		t.Fatalf("the review clone holds x0 %s before the refresh, so no refresh fetches history below its roots", x0)
	}

	f.setup.Run(f.origin, f.git, "checkout", "--quiet", "-B", branch, x0)
	f.changeLine(t, 5, "the branch again")
	f.mergeAs(t, tip, "the branch merges main")
	f.request.Head = f.archive(t)
	f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
	f.provision(t, f.request)
	full := filepath.Join(t.TempDir(), "full")
	f.fullClone(t, full, f.request.Head, nil)
	mb := f.setup.Run(full, f.git, "merge-base", "HEAD", "origin/main")
	commits := strings.Fields(f.setup.Run(full, f.git, "rev-list", mb+"..HEAD"))
	merges := strings.Fields(f.setup.Run(full, f.git, "rev-list", "--merges", mb+"..HEAD"))
	reads := f.reviewReads(t, full, mb, commits, merges)
	if differ := differingReads(reads, f.reviewReads(t, review, mb, commits, merges)); len(differ) > 0 {
		t.Errorf("after the refresh the reviewer's checkout reads %d of the review's %d reads otherwise than a full clone:\n%s", len(differ), len(reads), strings.Join(differ, "\n----\n"))
	}
}

// A review clone of a pull request that forked far below the trunk's tip, and merged the trunk
// forward near it, holds the history the review reads within its bound and reads as a full clone
// does. Main holds old history much longer than a first deepen reaches, then fork, where the
// branch starts, then more commits than the first two deepens reach, merged, and main's tip; the
// branch changes a line, merges merged, and its head holds every content of f.txt (archive). The
// first deepen leaves main cut between its roots and fork: the head reaches fork through its own
// first commit, but its merge base with main, merged, reaches fork only across that gap, so `git
// rev-list <head> <main> --not merged` lists fork and the old history below it, down to a root.
// Only a fetch below the root merged reaches fills the gap; one that deepened the listed root alone
// would go further down the old history, away from it, until the bound refused the clone. With a
// bound of 600, under the old history's length, the provision succeeds, the clone holds fewer
// commits than the bound and lists shallow roots, and every read of the review answers as in a full
// clone (fullClone).
func TestAReviewCloneOfABranchThatForkedFarBelowTheTrunksTipReadsAsAFullClone(t *testing.T) {
	t.Parallel()
	const bound = 600
	f := newReviewFixture(t)
	branch := Bookmark(f.request.Issue)
	f.setup.Run(f.origin, f.git, "checkout", "--quiet", "main")
	f.pad(t, 1000)
	fork := f.changeLine(t, 1, "main where the pull request forks")
	f.pad(t, 2*reviewDeepenFirst+10)
	merged := f.changeLine(t, 3, "main that the pull request merges")
	f.changeLine(t, 5, "main after the pull request's merge")
	f.setup.Run(f.origin, f.git, "checkout", "--quiet", "-B", branch, fork)
	f.changeLine(t, 7, "the pull request")
	f.mergeAs(t, merged, "the pull request merges main")
	f.request.Head = f.archive(t)
	f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
	if _, err := provisionReviewClone(context.Background(), f.run, f.request, bound); err != nil {
		t.Fatalf("a provision with a bound of %d: %v", bound, err)
	}
	review := f.request.Dir
	if _, err := os.Stat(filepath.Join(review, ".git", "shallow")); err != nil {
		t.Fatalf("the review clone lists no shallow root (%v): it holds the whole history, so this fixture tests no bound", err)
	}
	held := f.setup.With("GIT_NO_LAZY_FETCH=1").Run(review, f.git, "rev-list", "--count", "--all")
	if count, err := strconv.Atoi(held); err != nil || count >= bound {
		t.Errorf("the review clone holds %q commits (%v), want fewer than the bound of %d", held, err, bound)
	}
	full := filepath.Join(t.TempDir(), "full")
	f.fullClone(t, full, f.request.Head, nil)
	mb := f.setup.Run(full, f.git, "merge-base", "HEAD", "origin/main")
	commits := strings.Fields(f.setup.Run(full, f.git, "rev-list", mb+"..HEAD"))
	merges := strings.Fields(f.setup.Run(full, f.git, "rev-list", "--merges", mb+"..HEAD"))
	reads := f.reviewReads(t, full, mb, commits, merges)
	if differ := differingReads(reads, f.reviewReads(t, review, mb, commits, merges)); len(differ) > 0 {
		t.Errorf("the reviewer's checkout reads %d of the review's %d reads otherwise than a full clone:\n%s", len(differ), len(reads), strings.Join(differ, "\n----\n"))
	}
}

// While the head and the trunk share no commit a review clone holds, its provision deepens only
// the side whose newest shallow root is the newer by committer date (both sides where they tie),
// as git's own merge-base walk takes the newest commit first, and not both sides by as much at
// each fetch. Here main ran trunkAhead commits ahead of fork, each newer than the old history
// below fork, and the branch is one commit off fork, newer still. The first deepen below the head
// reaches fork and the old history below it; each fetch after deepens main alone, until it meets
// fork. The history needs the trunkAhead commits from main's tip down to fork, fork's parent and
// the head, and a provision with a bound of trunkAhead + 2*reviewDeepenFirst, a little above that,
// succeeds and stands on the head; deepening both sides at each fetch would take the head's side
// down the old history as deep as main's, past the bound.
func TestAReviewCloneOfABranchOffATrunkFarAheadHoldsLittleMoreThanItsHistoryNeeds(t *testing.T) {
	t.Parallel()
	const (
		trunkAhead = 300
		bound      = trunkAhead + 2*reviewDeepenFirst
	)
	f := newReviewFixture(t)
	now := time.Now().Unix()
	f.setup.Run(f.origin, f.git, "checkout", "--quiet", "main")
	f.padAt(t, 2*trunkAhead, now+60)
	fork := f.setup.Run(f.origin, f.git, "rev-parse", "HEAD")
	f.padAt(t, trunkAhead, now+120)
	f.setup.Run(f.origin, f.git, "checkout", "--quiet", "-B", Bookmark(f.request.Issue), fork)
	later := f
	later.setup = f.setup.With(fmt.Sprintf("GIT_COMMITTER_DATE=%d +0000", now+180))
	f.request.Head = later.commitFile(t, "head.txt")
	f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
	if _, err := provisionReviewClone(context.Background(), f.run, f.request, bound); err != nil {
		t.Fatalf("a provision with a bound of %d: %v", bound, err)
	}
	if _, err := os.Stat(filepath.Join(f.request.Dir, ".git", "shallow")); err != nil {
		t.Fatalf("the review clone lists no shallow root (%v): it holds the whole history, so this fixture tests no bound", err)
	}
	if at := f.setup.Run(f.request.Dir, f.git, "rev-parse", "HEAD"); at != f.request.Head {
		t.Errorf("the clone at %s stands on %s, want the head %s", f.request.Dir, at, f.request.Head)
	}
}

// A fetch from origin in a review clone takes, by the clone's one refspec, the shared clone's
// record of the default branch, and never the shared clone's HEAD, a local branch of the issue's
// workspace: here an old commit of main, below the clone's roots, as `git symbolic-ref HEAD` and
// `git update-ref` in the shared clone set it, whose whole history a fetch into a shallow clone
// sends. No reviewer is told to deepen its clone, since git's deepen can cut history the clone
// holds (ProvisionReviewClone), but the fetch here deepens by n so that it brings commits at all,
// the default branch not having moved: run with the reviewer's git environment, it exits 0, adds
// to the clone's object store at least one commit and at most n for each root the clone listed,
// and leaves base, the first commit of main, far below the old commit, absent.
func TestADeepenFetchInAReviewCloneBringsNoHistoryOfTheSharedClonesHEAD(t *testing.T) {
	t.Parallel()
	const n = 3
	f := newReviewFixture(t)
	f.setup.Run(f.origin, f.git, "checkout", "--quiet", "main")
	f.pad(t, 3*reviewDeepenFirst)
	f.setup.Run(f.origin, f.git, "checkout", "--quiet", "-B", Bookmark(f.request.Issue))
	f.request.Head = f.commitFile(t, "head.txt")
	f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
	f.provision(t, f.request)
	review := f.request.Dir
	noFetch := f.setup.With("GIT_NO_LAZY_FETCH=1")
	old := f.setup.Run(f.origin, f.git, "rev-parse", "main~"+strconv.Itoa(2*reviewDeepenFirst))
	if _, err := noFetch.Try(review, f.git, "cat-file", "-e", old+"^{commit}"); err == nil {
		t.Fatalf("the review clone holds the old commit %s, so it stands below none of the clone's roots", old)
	}
	shallow, err := os.ReadFile(filepath.Join(review, ".git", "shallow"))
	if err != nil {
		t.Fatalf("the review clone lists no shallow root (%v): it holds the whole history, so no fetch deepens it", err)
	}
	roots := strings.Fields(string(shallow))
	f.setup.Run(f.request.Clone, f.git, "update-ref", "refs/heads/stale", old)
	f.setup.Run(f.request.Clone, f.git, "symbolic-ref", "HEAD", "refs/heads/stale")
	// count is how many commits the clone's object store holds, reached from a ref or not: a commit
	// fetched into FETCH_HEAD alone counts too.
	count := func() int {
		t.Helper()
		return strings.Count(noFetch.Run(review, f.git, "cat-file", "--batch-all-objects", "--batch-check=%(objecttype)")+"\n", "commit\n")
	}
	before := count()
	reviewer := f.setup.With(ReviewGitEnv(ReviewGitConfig())...)
	if output, err := reviewer.Try(review, f.git, "fetch", "--deepen="+strconv.Itoa(n), "origin"); err != nil {
		t.Fatalf("git fetch --deepen=%d origin in the review clone: %v\n%s", n, err, output)
	}
	if grown := count() - before; grown < 1 || grown > n*len(roots) {
		t.Errorf("git fetch --deepen=%d origin added %d commits to the clone's object store, want at least 1 and at most %d for each of the clone's %d shallow roots", n, grown, n, len(roots))
	}
	if _, err := noFetch.Try(review, f.git, "cat-file", "-e", f.base+"^{commit}"); err == nil {
		t.Errorf("after git fetch --deepen=%d origin the review clone holds base %s, the first commit of the old commit %s's history: the fetch brought the shared clone's HEAD with its whole history", n, f.base, old)
	}
}

// Git checks each object it fetches against its name, so an object another role changed in the
// shared clone fails the reviewer's read and changes nothing the reviewer reads. Here a role
// writes, over the shared clone's file of the base's blob, the object of other content: the shared
// clone's own git now reads that content under the blob's name. The reviewer's read of the base's
// file, which fetches that blob from the shared clone, fails and prints none of the planted
// content, the clone still lacks the blob, and the head's file reads as the head's.
func TestAChangedObjectInTheSharedCloneFailsTheReviewersRead(t *testing.T) {
	t.Parallel()
	f := newReviewFixture(t)
	f.provision(t, f.request)
	dir := f.request.Dir
	baseBlob := f.setup.Run(f.origin, f.git, "rev-parse", f.base+":notes.txt")
	loose := filepath.Join(f.request.Clone, ".git", "objects", baseBlob[:2], baseBlob[2:])
	if _, err := os.Stat(loose); err != nil {
		t.Fatalf("the shared clone holds no loose object file of the base's blob at %s (%v), so this row would change nothing", loose, err)
	}
	plant := filepath.Join(t.TempDir(), "plant")
	initPlant := fixturegit.InitWorkTree(plant, "main")
	initPlant[0] = f.git
	f.setup.Run(filepath.Dir(plant), initPlant...)
	writeFiles(t, plant, map[string]string{"planted.txt": "planted by another role\n"})
	plantedBlob := f.setup.Run(plant, f.git, "hash-object", "-w", "planted.txt")
	body, err := os.ReadFile(filepath.Join(plant, ".git", "objects", plantedBlob[:2], plantedBlob[2:]))
	if err != nil {
		t.Fatal(err)
	}
	// The file is a hard link of origin's, so the role writes a new file and renames it over the
	// shared clone's, as a role that means to leave origin alone would.
	staged := loose + ".planted"
	if err := os.WriteFile(staged, body, 0o444); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(staged, loose); err != nil {
		t.Fatal(err)
	}
	if changed := f.setup.Run(f.request.Clone, f.git, "cat-file", "-p", baseBlob); changed != "planted by another role" {
		t.Fatalf("the shared clone's git reads %s as %q after the change, so this row changed nothing it reads", baseBlob, changed)
	}

	read, err := f.setup.Try(dir, f.git, "show", f.base+":notes.txt")
	if err == nil || strings.Contains(read, "planted") {
		t.Fatalf("the reviewer's read of the changed blob printed %q (%v), want it to fail with none of the planted content", read, err)
	}
	if lacking := f.lacking(t, dir); !slices.Contains(lacking, baseBlob) {
		t.Errorf("the review clone holds %s after the failed read, want it still lacking", baseBlob)
	}
	if head := f.setup.Run(dir, f.git, "show", f.first+":notes.txt"); head != "base\nfirst" {
		t.Errorf("the head's notes.txt reads %q after the failed read, want the head's", head)
	}
}

// skipJJNew is a runner that answers every `jj new` as done without running it, as a refresh that
// failed to move the working copy and said nothing would: the clone stays where it was.
type skipJJNew struct{ Runner }

func (r skipJJNew) Run(ctx context.Context, command Command) (Result, error) {
	if len(command.Argv) > 1 && filepath.Base(command.Argv[0]) == "jj" && slices.Contains(command.Argv, "new") {
		return Result{}, nil
	}
	return r.Runner.Run(ctx, command)
}

// A review clone whose checked-out HEAD is not the head the daemon gives the reviewer is refused,
// naming both commits, rather than handed to a reviewer that would read another commit.
func TestAReviewCloneLeftAtAnotherCommitIsRefused(t *testing.T) {
	t.Parallel()
	f := newReviewFixture(t)
	f.provision(t, f.request)
	second := f.commit(t, "base\nfirst\nsecond\n")
	f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
	f.request.Head = second
	_, err := ProvisionReviewClone(context.Background(), skipJJNew{f.run}, f.request)
	if err == nil || !strings.Contains(err.Error(), f.first) || !strings.Contains(err.Error(), second) {
		t.Fatalf("a provision that left the clone at %s rather than %s = %v, want a refusal naming both", f.first, second, err)
	}
}

// A provision answers the head its review clone stands on, read in the clone at request.Dir once
// that clone is in place, which role-init logs as the head its reviewer starts on: the head the
// daemon gives, for a new clone and for one brought to a new head; the head of the issue's branch
// the shared clone records, where the daemon gives none; and nothing where the head cannot be had,
// the clone left on the head it stood on.
func TestAProvisionAnswersTheHeadItsReviewCloneStandsOn(t *testing.T) {
	t.Parallel()
	f := newReviewFixture(t)
	standsOn := func() string { return f.setup.Run(f.request.Dir, f.git, "rev-parse", "HEAD") }

	head, err := ProvisionReviewClone(context.Background(), f.run, f.request)
	if err != nil {
		t.Fatalf("a new clone at %s: %v", f.first, err)
	}
	if at := standsOn(); head != f.first || at != f.first {
		t.Fatalf("a new clone at %s answered %q and stands on %s; want %s for both", f.first, head, at, f.first)
	}

	second := f.commit(t, "base\nfirst\nsecond\n")
	f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
	f.request.Head = second
	if head, err = ProvisionReviewClone(context.Background(), f.run, f.request); err != nil {
		t.Fatalf("the clone brought to %s: %v", second, err)
	}
	if at := standsOn(); head != second || at != second {
		t.Fatalf("the clone brought to %s answered %q and stands on %s; want %s for both", second, head, at, second)
	}

	third := f.commit(t, "base\nfirst\nsecond\nthird\n")
	f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
	f.request.Head = ""
	if head, err = ProvisionReviewClone(context.Background(), f.run, f.request); err != nil {
		t.Fatalf("the clone brought to the issue's branch, at %s, with no head given: %v", third, err)
	}
	if at := standsOn(); head != third || at != third {
		t.Fatalf("with no head given the clone answered %q and stands on %s; want %s, the branch's head, for both", head, at, third)
	}

	gone := strings.Repeat("ab", 20)
	f.request.Head = gone
	if head, err = ProvisionReviewClone(context.Background(), f.run, f.request); err == nil || head != "" || !strings.Contains(err.Error(), gone) {
		t.Fatalf("a provision at %s, which nothing holds = %q, %v; want no head and a refusal naming it", gone, head, err)
	}
	if at := standsOn(); at != third {
		t.Fatalf("after the refused provision the clone stands on %s, want %s, where it stood", at, third)
	}
}

// afterColocate runs each command on Runner and, once the command that colocates jj with a new
// review clone has run, calls then: the moment a new clone stands whole in its temporary sibling,
// before it is renamed into place.
type afterColocate struct {
	Runner
	then func()
}

func (r afterColocate) Run(ctx context.Context, command Command) (Result, error) {
	result, err := r.Runner.Run(ctx, command)
	if slices.Contains(command.Argv, "--colocate") {
		r.then()
	}
	return result, err
}

// A new review clone whose rename into place finds a finished clone already there, as a provision
// of the same reviewer that ran beside it leaves, hands the reviewer that clone only where it
// stands on the head given: the provision reads the HEAD of the clone at request.Dir, not of the
// clone it made, and refuses one on another commit, naming both, so no reviewer starts on a commit
// no check read.
func TestAProvisionRefusesAFinishedCloneThatTookItsPlaceOnAnotherCommit(t *testing.T) {
	t.Parallel()
	f := newReviewFixture(t)
	other := f.request
	other.Dir = filepath.Join(filepath.Dir(f.request.Dir), "other")
	other.Head = f.base
	f.provision(t, other)
	moved := false
	run := afterColocate{Runner: f.run, then: func() {
		if moved {
			return
		}
		moved = true
		if err := os.Rename(other.Dir, f.request.Dir); err != nil {
			t.Errorf("move the finished clone at %s into %s: %v", f.base, f.request.Dir, err)
		}
	}}
	head, err := ProvisionReviewClone(context.Background(), run, f.request)
	if !moved {
		t.Fatal("the provision colocated no new clone, so this test put no clone in its place")
	}
	if at := f.setup.Run(f.request.Dir, f.git, "rev-parse", "HEAD"); at != f.base {
		t.Fatalf("the clone at %s stands on %s, not %s, the clone moved there, so this test met no collision", f.request.Dir, at, f.base)
	}
	if err == nil || head != "" || !strings.Contains(err.Error(), f.base) || !strings.Contains(err.Error(), f.first) {
		t.Fatalf("a provision at %s whose place a clone on %s took = %q, %v; want no head and a refusal naming both", f.first, f.base, head, err)
	}
}

// The review clone stands on the head the daemon gives the reviewer (ReviewRequest.Head, the pull
// request's head the daemon records), never on what the shared clone records for the issue's
// branch, which any role that writes the shared clone can move and which goes stale when the
// branch moves at origin without the shared clone's fetch. A head the shared clone holds is
// checked out, fetched by its id where no branch the shared clone records reaches it, whatever the
// shared clone's branch names; with no origin to fetch from (a zero ReviewRequest.Origin), a head
// it does not hold is refused, naming the head and the commit the shared clone records for the
// branch, on a fresh clone and on one already there; and a head that is not a full commit id is
// refused before git reads it.
func TestAReviewCloneStandsOnTheHeadTheDaemonGives(t *testing.T) {
	t.Parallel()
	f := newReviewFixture(t)
	second := f.commit(t, "base\nfirst\nsecond\n")

	f.request.Head = second
	if _, err := ProvisionReviewClone(context.Background(), f.run, f.request); err == nil || !strings.Contains(err.Error(), second) || !strings.Contains(err.Error(), f.first) {
		t.Fatalf("a first provision at %s, which the shared clone does not hold (its branch at %s) = %v, want a refusal naming both", second, f.first, err)
	}
	if _, err := os.Lstat(f.request.Dir); !os.IsNotExist(err) {
		t.Fatalf("a refused first provision left %s: %v", f.request.Dir, err)
	}

	// Another role moves the shared clone's record of the issue's branch back to the base.
	f.setup.Run(f.request.Clone, f.git, "update-ref", "refs/remotes/origin/"+Bookmark("ACME-4"), f.base)
	f.request.Head = f.first
	f.provision(t, f.request)
	if at := f.setup.Run(f.request.Dir, f.git, "rev-parse", "HEAD"); at != f.first {
		t.Fatalf("with the shared clone's branch moved to %s, the review clone stands on %s, want the head given %s", f.base, at, f.first)
	}

	f.request.Head = second
	if _, err := ProvisionReviewClone(context.Background(), f.run, f.request); err == nil || !strings.Contains(err.Error(), second) || !strings.Contains(err.Error(), f.base) {
		t.Fatalf("a refresh at %s, which the shared clone does not hold (its branch at %s) = %v, want a refusal naming both", second, f.base, err)
	}
	if at := f.setup.Run(f.request.Dir, f.git, "rev-parse", "HEAD"); at != f.first {
		t.Fatalf("a refused refresh moved the review clone to %s, want it left on %s", at, f.first)
	}

	// The shared clone fetches the head, then another role moves its record of the branch back to
	// the base again, so no branch the review clone fetches reaches the head.
	f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
	f.setup.Run(f.request.Clone, f.git, "update-ref", "refs/remotes/origin/"+Bookmark("ACME-4"), f.base)
	f.provision(t, f.request)
	if at := f.setup.Run(f.request.Dir, f.git, "rev-parse", "HEAD"); at != second {
		t.Fatalf("the review clone stands on %s, want the head given %s", at, second)
	}
	if body, err := os.ReadFile(filepath.Join(f.request.Dir, "notes.txt")); err != nil || string(body) != "base\nfirst\nsecond\n" {
		t.Fatalf("the review clone's working copy holds notes.txt = %q (%v), want the head's", body, err)
	}

	for _, head := range []string{"main", "--upload-pack=touch", second[:12], strings.ToUpper(second)} {
		f.request.Head = head
		if _, err := ProvisionReviewClone(context.Background(), f.run, f.request); err == nil || !strings.Contains(err.Error(), "full commit id") {
			t.Errorf("a provision at head %q = %v, want a refusal of a head that is no full commit id", head, err)
		}
	}
}

// A refresh puts the working copy on the head by its id, not on a ref named with it: jj reads a
// bare word as a tag or a bookmark before it reads it as a commit id. Here the reviewer's jj has put
// a bookmark or a tag named with the next head on the head its clone stands on, whose files the
// clone holds, and the refresh to the next head still stands the clone on that head itself.
func TestARefreshStandsOnTheHeadNotARefNamedWithIt(t *testing.T) {
	t.Parallel()
	for _, ref := range []string{"bookmark", "tag"} {
		t.Run(ref, func(t *testing.T) {
			t.Parallel()
			f := newReviewFixture(t)
			review := f.request.Dir
			f.provision(t, f.request)
			second := f.commit(t, "base\nfirst\nsecond\n")
			f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
			f.setup.Run(review, f.jj, ref, "set", second, "-r", f.first, "-R", review, "--ignore-working-copy")
			if got := strings.TrimSpace(f.setup.Out(review, f.jj, "log", "-R", review, "--ignore-working-copy", "-r", second, "--no-graph", "-T", "commit_id")); got != f.first {
				t.Fatalf("a bare %s reads as %q, want the %s's commit %s", second, got, ref, f.first)
			}

			f.request.Head = second
			f.provision(t, f.request)
			if at := f.setup.Run(review, f.git, "rev-parse", "HEAD"); at != second {
				t.Errorf("the review clone's HEAD is %s, want the head given %s, not the %s's commit %s", at, second, ref, f.first)
			}
			if at := strings.TrimSpace(f.setup.Out(review, f.jj, "log", "-R", review, "--ignore-working-copy", "-r", "@-", "--no-graph", "-T", "commit_id")); at != second {
				t.Errorf("the review clone's working copy stands on %s, want the head given %s", at, second)
			}
		})
	}
}

// Where the shared clone does not hold the head the daemon gives, the provision fetches that
// commit from origin — the URL the request names, the issue's recorded repository — straight into
// a review clone it has just made, with the credential the request names: the tmux daemon's read
// lease, asked only when that fetch runs and removed after it, or a pod reviewer's own GitHub
// credential helper. A clone already there is made again for it, with a log line, so the fetch
// reads only a configuration the provision has just made, and the reviewer starts on the head,
// in a clone whose one promisor remote is the shared clone, its origin, though git recorded the
// URL it fetched from as one. The fetch's own git reads no configuration of the shared clone's:
// its url.<base>.insteadOf (for GitHub, and for this test's local origin), its http.proxy and its
// remote.origin.url, each another role's plant, change nothing, and the shared clone is not
// written. Only a head origin does not hold either is refused, naming it and the commit the
// shared clone records for the issue's branch; and an origin URL that is neither GitHub over
// https nor a local repository is never fetched from.
func TestAReviewCloneFetchesAHeadTheSharedCloneLacksFromOrigin(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		lease bool
	}{{"the daemon's read lease", true}, {"the reviewer's own credential helper", false}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newReviewFixture(t)
			credentials := t.TempDir()
			minted := 0
			f.request.Origin = OriginWithHelper(f.origin)
			if tc.lease {
				f.request.Origin = OriginWithToken(f.origin, func() (string, error) { minted++; return "read-lease", nil }, credentials)
			}
			var logged []string
			f.request.Log = func(line string) { logged = append(logged, line) }
			f.provision(t, f.request)
			if minted != 0 {
				t.Errorf("a provision at a head the shared clone holds asked for the read lease %d times, want none", minted)
			}
			holds := func(commit string) bool {
				_, err := f.setup.Try(f.request.Clone, f.git, "cat-file", "-e", commit+"^{commit}")
				return err == nil
			}

			// Another role plants configuration in the shared clone that would send a fetch, and
			// the credential it carries, elsewhere: GitHub, and this test's origin, rewritten to a
			// port nothing serves, a proxy there, and its origin pointed there too.
			for _, setting := range [][2]string{
				{"url.https://127.0.0.1:1/.insteadOf", "https://github.com/"},
				{"url.https://127.0.0.1:1/origin.insteadOf", f.origin},
				{"http.proxy", "http://127.0.0.1:1"},
			} {
				f.setup.Run(f.request.Clone, f.git, "config", "--add", setting[0], setting[1])
			}
			f.setup.Run(f.request.Clone, f.git, "remote", "set-url", "origin", "https://127.0.0.1:1/planted")

			// The branch moves at origin, and the shared clone does not fetch it.
			second := f.commit(t, "base\nfirst\nsecond\n")
			f.request.Head = second
			f.provision(t, f.request)
			if at := f.setup.Run(f.request.Dir, f.git, "rev-parse", "HEAD"); at != second {
				t.Fatalf("the review clone stands on %s, want the head given %s", at, second)
			}
			f.onlyOriginIsAPromisor(t, f.request.Dir)
			if holds(second) {
				t.Errorf("the shared clone holds %s, want it untouched: the fetch from origin goes into the review clone", second)
			}
			if !slices.ContainsFunc(logged, func(line string) bool {
				return strings.Contains(line, "made again") && strings.Contains(line, f.origin)
			}) {
				t.Errorf("the provision logged %q, want a line saying the clone is made again to fetch from %s", logged, f.origin)
			}
			if tc.lease && minted != 1 {
				t.Errorf("the fetch from origin asked for the read lease %d times, want once", minted)
			}
			if left, err := os.ReadDir(credentials); err != nil || len(left) != 0 {
				t.Errorf("the credential directory holds %v (%v) after the fetch, want nothing", left, err)
			}

			// A fresh clone, at a head the shared clone lacks again.
			if err := RemoveReviewClone(f.request.Dir); err != nil {
				t.Fatal(err)
			}
			third := f.commit(t, "base\nfirst\nsecond\nthird\n")
			f.request.Head = third
			f.provision(t, f.request)
			if at := f.setup.Run(f.request.Dir, f.git, "rev-parse", "HEAD"); at != third {
				t.Fatalf("the fresh review clone stands on %s, want the head given %s", at, third)
			}
			f.onlyOriginIsAPromisor(t, f.request.Dir)

			nowhere := strings.Repeat("ab", 20)
			f.request.Head = nowhere
			if _, err := ProvisionReviewClone(context.Background(), f.run, f.request); err == nil || !strings.Contains(err.Error(), nowhere) || !strings.Contains(err.Error(), f.first) {
				t.Fatalf("a provision at %s, which origin does not hold either (the shared clone's branch at %s) = %v, want a refusal naming both", nowhere, f.first, err)
			}

			// An origin URL that names a command.
			marker := filepath.Join(t.TempDir(), "ran")
			command := "ext::sh -c touch% " + marker
			fourth := f.commit(t, "base\nfirst\nsecond\nthird\nfourth\n")
			named := f.request
			named.Head = fourth
			named.Origin = OriginWithHelper(command)
			if _, err := ProvisionReviewClone(context.Background(), f.run, named); err == nil || !strings.Contains(err.Error(), fourth) || !strings.Contains(err.Error(), "ext::") {
				t.Fatalf("a provision at %s from origin %q = %v, want a refusal naming the head and that origin", fourth, command, err)
			}
			if _, err := os.Lstat(marker); !os.IsNotExist(err) {
				t.Fatalf("the origin's command ran: %s exists (%v)", marker, err)
			}
		})
	}
}

// A pod reviewer's clone fetches a head the shared clone lacks from GitHub with the reviewer's own
// credential helper (OriginWithHelper): git asks `legion git-credential`, here a stand-in first on
// PATH that answers as the reviewer's gh bundle does, for https://github.com and the repository's
// path, and presents the token it answers. The stand-in GitHub takes no request without that
// token, so a fetch that does not ask the helper, or asks it for no path, cannot have the head, and
// the provision is refused. The review clone holds commits alone, with no tree, and GitHub sends
// the head alone (--depth=1) and no object that a commit the clone holds reaches: in the second
// row the head leaves unchanged a nested directory of the commit before it, which the clone holds,
// so GitHub sends neither that directory's tree nor its blob. The fetch then reads no submodule
// configuration from the tree of the clone's HEAD, which the clone lacks and the fetch cannot
// fetch from the shared clone over its https transport, and takes GitHub's pack as a promisor
// pack, so its connectivity check passes; the provision fetches the left-out tree from the shared
// clone, and the clone stands on the head with the head's files. In the third row GitHub holds the
// head's parent too, which the shared clone lacks as well: the provision fetches it from GitHub
// (walkGitHubFrontier), and their parent from the shared clone, so the head's log shows all
// three. In the fourth row the head, which only GitHub holds, carries one more `parent` header
// after `committer`, whose text is an option that runs a command (`--upload-pack=touch
// <marker>;git-upload-pack`): `git hash-object -t commit -w` stores such a commit and git reads
// the header as no parent, and so does the provision (recordedParents), so the text reaches no
// fetch's command line, the marker is not made, and the clone stands on the head, whose one parent
// the shared clone holds. In each row the clone then names the shared clone, its origin, as its one
// promisor remote, though git recorded GitHub's URL as one at each fetch from it.
func TestAPodReviewersCloneFetchesAHeadTheSharedCloneLacksWithItsOwnCredentialHelper(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                        string
		nested, behind, extraParent bool
	}{
		{"a head that changes the one file", false, false, false},
		{"a head that leaves a nested directory unchanged", true, false, false},
		{"a head whose parent only GitHub holds too", false, true, false},
		{"a head whose last header is one more parent, an option that runs a command", false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newReviewFixture(t)
			run, github := f.podReviewerGitHub(t)

			files := map[string]string{"notes.txt": "base\nfirst\nsecond\n"}
			if tc.nested {
				// The branch takes a nested directory, and the shared clone fetches it.
				f.commitFile(t, "dir/deeper/a.txt")
				f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
				files["dir/deeper/a.txt"] = "dir/deeper/a.txt\n"
			}
			// The branch moves at GitHub, and the shared clone does not fetch it.
			behind := ""
			if tc.behind {
				behind = f.commit(t, "base\nfirst\nbehind\n")
			}
			second := f.commit(t, "base\nfirst\nsecond\n")
			marker := filepath.Join(t.TempDir(), "upload-pack-ran")
			if tc.extraParent {
				headers, message, _ := strings.Cut(f.setup.Raw(f.origin, f.git, "cat-file", "commit", second), "\n\n")
				objects := t.TempDir()
				writeFiles(t, objects, map[string]string{"commit": headers + "\nparent --upload-pack=touch " + marker + ";git-upload-pack\n\n" + message})
				second = f.setup.Run(f.origin, f.git, "hash-object", "-t", "commit", "-w", filepath.Join(objects, "commit"))
				f.setup.Run(f.origin, f.git, "update-ref", "refs/heads/"+Bookmark("ACME-4"), second)
				if parents := f.setup.Run(f.origin, f.git, "log", "-1", "--format=%P", second); parents != f.first {
					t.Fatalf("git reads the parents of the head %s as %q, want %s alone, so this row tests no header git reads as no parent", second, parents, f.first)
				}
			}
			f.setup.Run(f.origin, f.git, "push", "--quiet", github.remote, "HEAD:refs/heads/"+Bookmark("ACME-4"))
			for _, commit := range []string{second, behind} {
				if commit == "" {
					continue
				}
				if _, err := f.setup.Try(f.request.Clone, f.git, "cat-file", "-e", commit+"^{commit}"); err == nil {
					t.Fatalf("the shared clone holds %s, so this test would fetch it from GitHub", commit)
				}
			}
			f.request.Head = second
			f.request.Origin = OriginWithHelper(GitHubURL(f.request.Repo))
			_, err := ProvisionReviewClone(context.Background(), run, f.request)
			if _, statErr := os.Lstat(marker); !os.IsNotExist(statErr) {
				t.Errorf("the provision ran the command the head's extra parent header names (marker %s: %v)", marker, statErr)
			}
			if err != nil {
				t.Fatalf("a provision at %s, which the shared clone lacks and GitHub holds: %v", second, err)
			}
			if at := f.setup.Run(f.request.Dir, f.git, "rev-parse", "HEAD"); at != second {
				t.Fatalf("the review clone stands on %s, want the head given %s", at, second)
			}
			for name, want := range files {
				if body, err := os.ReadFile(filepath.Join(f.request.Dir, name)); err != nil || string(body) != want {
					t.Errorf("the review clone's working copy holds %s = %q (%v), want the head's %q", name, body, err, want)
				}
			}
			f.onlyOriginIsAPromisor(t, f.request.Dir)
			if tc.behind {
				logged := strings.Fields(f.setup.With("GIT_NO_LAZY_FETCH=1").Run(f.request.Dir, f.git, "log", "--format=%H", second))
				for name, commit := range map[string]string{"the head": second, "its parent from GitHub": behind, "their parent from the shared clone": f.first} {
					if !slices.Contains(logged, commit) {
						t.Errorf("the log of the head %s in the review clone shows %v, want %s %s", second, logged, name, commit)
					}
				}
			}
			github.tokensPresented(t, podReviewerToken)
		})
	}
}

// podReviewerToken is the one token a pod reviewer's GitHub stand-in takes (podReviewerGitHub).
const podReviewerToken = "reviewer-helper-token"

// podReviewerGitHub is a GitHub stand-in that takes podReviewerToken alone, and a runner whose git
// reaches it and finds first on PATH a stand-in `legion`, which answers `git-credential get` as the
// reviewer's gh bundle does: with that token, for github.com and acme/widgets alone.
func (f reviewFixture) podReviewerGitHub(t *testing.T) (Runner, *gitHubStandIn) {
	t.Helper()
	github := newGitHubStandIn(t, false, podReviewerToken)
	bin := t.TempDir()
	writeExecutable(t, filepath.Join(bin, "legion"), `#!/bin/sh
[ "$1 $2" = "git-credential get" ] || exit 0
request=$(cat)
printf '%s\n' "$request" | grep -qx 'host=github.com' || exit 0
printf '%s\n' "$request" | grep -qx 'path=acme/widgets' || exit 0
printf 'username=x-access-token\npassword=%s\n' '`+podReviewerToken+`'
`)
	env := slices.Concat(f.setup.Env, github.env, []string{"PATH=" + bin + ":" + filepath.Dir(f.git) + ":/usr/bin:/bin"})
	return NewRunnerIn(procgroup.NoReaper, env, testTimeout, map[string]string{"git": f.git, "jj": f.jj}), github
}

// A reviewer whose issue's pull request merged, and whose branch GitHub then deleted, starts on the
// head the daemon gives it: the pull request's last head, which GitHub keeps (refs/pull/<n>/head)
// and the shared clone does not hold. The request is the one a pod reviewer's role-init makes
// (ReviewRequestFor). The head changes one line of a file its parent holds; the review clone holds
// that parent as a commit and a tree but, as a partial clone, not the file's blob, and GitHub sends
// the head's version as a delta against the parent's (a thin pack). git reads that base from the
// clone's promisor, the shared clone, over the file transport, while it takes the pack in. The
// clone stands on the head with the head's file, and holds the base's blob, which only that delta
// needed, while it still lacks the blob of an older version that nothing read: so the pack was a
// thin one, and the clone fetched no blob of the history besides. Both are read with `rev-list
// --missing=print`, which fetches nothing. A head GitHub does not hold either is refused, naming
// it, and the clone already there stays on the head it stood on.
func TestAPodReviewerStartsOnTheHeadOfAMergedPullRequestWhoseBranchIsGone(t *testing.T) {
	t.Parallel()
	f := newReviewFixture(t)
	run, github := f.podReviewerGitHub(t)
	branch := Bookmark("ACME-4")
	var lines strings.Builder
	for line := range 400 {
		lines.WriteString("line " + strconv.Itoa(line) + " of a file big enough that git stores a change to it as a delta\n")
	}
	file := lines.String()
	const changed = "line 200, which the pull request changed, "

	// main takes the file, and the shared clone fetches main.
	f.setup.Run(f.origin, f.git, "checkout", "--quiet", "main")
	f.commit(t, file)
	f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
	base := f.setup.Run(f.origin, f.git, "rev-parse", "main:notes.txt")
	older := f.setup.Run(f.origin, f.git, "rev-parse", f.base+":notes.txt")

	// The branch, rebased on main, changes one line of the file, and only GitHub takes it.
	f.setup.Run(f.origin, f.git, "checkout", "--quiet", "-B", branch, "main")
	head := f.commit(t, strings.Replace(file, "line 200 ", changed, 1))
	f.setup.Run(f.origin, f.git, "push", "--quiet", "--force", github.remote, "main:refs/heads/main", "HEAD:refs/heads/"+branch, "HEAD:refs/pull/7/head")

	// The pull request merges as GitHub squashes it, and GitHub deletes the branch.
	f.setup.Run(f.origin, f.git, "checkout", "--quiet", "main")
	f.setup.Run(f.origin, f.git, "merge", "--quiet", "--squash", branch)
	f.setup.Run(f.origin, f.git, "commit", "--quiet", "--message", "the pull request (#7)")
	f.setup.Run(f.origin, f.git, "branch", "--quiet", "--delete", "--force", branch)
	f.setup.Run(f.origin, f.git, "push", "--quiet", github.remote, "main:refs/heads/main", ":refs/heads/"+branch)
	if out, err := f.setup.Try(github.remote, f.git, "rev-parse", "--verify", "--quiet", "refs/heads/"+branch); err == nil {
		t.Fatalf("GitHub still holds %s (%s), so this test reads no deleted branch", branch, out)
	}

	// The shared clone's fetch of the issue's branches prunes the branch, and takes no merge of main's.
	f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "--prune", "origin", "+refs/heads/"+branch+"*:refs/remotes/origin/"+branch+"*")
	if _, err := f.setup.Try(f.request.Clone, f.git, "cat-file", "-e", head+"^{commit}"); err == nil {
		t.Fatalf("the shared clone holds %s, so this test would fetch nothing from GitHub", head)
	}

	request, err := ReviewRequestFor(f.request.Dir, "ACME-4", "main", head)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ProvisionReviewClone(context.Background(), run, request); err != nil {
		t.Fatalf("a provision at %s, the head of a merged pull request whose branch is gone, which GitHub holds: %v", head, err)
	}
	if at := f.setup.Run(f.request.Dir, f.git, "rev-parse", "HEAD"); at != head {
		t.Fatalf("the review clone stands on %s, want the head given %s", at, head)
	}
	if read, err := os.ReadFile(filepath.Join(f.request.Dir, "notes.txt")); err != nil || !strings.Contains(string(read), changed) {
		t.Errorf("the review clone's notes.txt holds no line %q (%v), want the head's file", changed, err)
	}
	if lacking := f.lacking(t, f.request.Dir); slices.Contains(lacking, base) || !slices.Contains(lacking, older) {
		t.Errorf("the review clone lacks %v: it must hold %s, the parent's version of the file, which only a delta of GitHub's pack against it needed, and lack %s, an older version nothing read; else this test met no thin pack", lacking, base, older)
	}
	github.tokensPresented(t, podReviewerToken)

	gone := strings.Repeat("cd", 20)
	request.Head = gone
	if _, err := ProvisionReviewClone(context.Background(), run, request); err == nil || !strings.Contains(err.Error(), gone) {
		t.Fatalf("a provision at %s, which GitHub does not hold either = %v, want a refusal naming it", gone, err)
	}
	if at := f.setup.Run(f.request.Dir, f.git, "rev-parse", "HEAD"); at != head {
		t.Fatalf("after the refused start the review clone stands on %s, want %s, where it stood", at, head)
	}
}

// The request a pod reviewer's role-init makes fetches a head the shared clone lacks from GitHub
// at the repository the layout names, the issue's recorded repository, with the reviewer's own
// credential helper, and never from a URL the shared clone's configuration names.
func TestAPodReviewersRequestFetchesFromTheRecordedRepository(t *testing.T) {
	t.Parallel()
	repo := ghrepo.MustParse("acme/widgets")
	review, err := ReviewLocation("/legion", repo, "ACME-3")
	if err != nil {
		t.Fatal(err)
	}
	request, err := ReviewRequestFor(review, "ACME-3", "main", strings.Repeat("ab", 20))
	if err != nil {
		t.Fatal(err)
	}
	if request.Origin.IsZero() || request.Origin.URL != GitHubURL(repo) {
		t.Fatalf("the pod reviewer's request fetches from %q (zero: %v), want %s", request.Origin.URL, request.Origin.IsZero(), GitHubURL(repo))
	}
}

// A review clone that is already there is brought to the head at every provision, from the shared
// clone and with no network, as a fresh clone would stand: a reviewer started on it reviews the
// head of now, not the one its clone was first made at. The request gives no head, as a daemon
// that records no pull request head for the issue gives none, so the head is the one the shared
// clone records. What the reviewer wrote in it before stays in a change of its own, and the
// working copy holds the new head's tree, whose blob the clone lacked until the refresh fetched it,
// since jj reads no blob a partial clone lacks; a lock a reviewer's git killed mid-write left in
// the clone does not stop it, and an origin the reviewer's git pointed elsewhere is set back to the
// shared clone.
// Once origin no longer holds the issue's branch and the shared clone has pruned it, the clone
// stands on the default branch instead, never on the branch's stale head; and with neither branch
// at origin, the provision is refused, naming both.
func TestAReviewCloneIsBroughtToTheCurrentHeadAtEachProvision(t *testing.T) {
	t.Parallel()
	f := newReviewFixture(t)
	request := f.request
	request.Head = ""
	review := request.Dir
	f.provision(t, request)
	if at := f.setup.Run(review, f.git, "rev-parse", "HEAD"); at != f.first {
		t.Fatalf("the review clone stands on %s, want the first head %s", at, f.first)
	}

	// The branch moves at origin, the shared clone fetches it, the reviewer has written a file of
	// its own in its clone since, its git was killed holding the lock of the branch's ref, and it
	// pointed origin at a repository that is no shared clone.
	second := f.commit(t, "base\nfirst\nsecond\n")
	f.setup.Run(request.Clone, f.git, "fetch", "--quiet", "origin")
	writeFiles(t, review, map[string]string{
		"reviewer-scratch.txt": "notes\n",
		".git/refs/remotes/origin/" + Bookmark(request.Issue) + ".lock": "",
	})
	f.setup.Run(review, f.git, "remote", "set-url", "origin", f.origin)
	f.provision(t, request)
	if at := f.setup.Run(review, f.git, "rev-parse", "HEAD"); at != second {
		t.Fatalf("after the shared clone moved, the review clone stands on %s, want the second head %s", at, second)
	}
	if body, err := os.ReadFile(filepath.Join(review, "notes.txt")); err != nil || string(body) != "base\nfirst\nsecond\n" {
		t.Fatalf("the review clone's working copy holds notes.txt = %q (%v), want the second head's", body, err)
	}
	if url := f.setup.Run(review, f.git, "config", "--local", "remote.origin.url"); url != "file://"+request.Clone {
		t.Fatalf("the refreshed review clone's origin is %s, want the shared clone's file://%s", url, request.Clone)
	}
	// The provision's jj ran in a home of its own (reviewJJEnv), so the reviewer's jj, here the
	// fixture's, makes its per-repository configuration in its own home at its first command in the
	// clone, saying so once.
	if output, err := f.setup.Try(review, f.jj, "status", "-R", review, "--ignore-working-copy"); err != nil {
		t.Fatalf("the reviewer's first jj in its clone: %v\n%s", err, output)
	}
	if empty := f.setup.Run(review, f.jj, "log", "-R", review, "--ignore-working-copy", "-r", "@", "--no-graph", "-T", "empty"); empty != "true" {
		t.Fatalf("the review clone's working copy is not an empty change on the head (empty=%s)", empty)
	}
	if kept := f.setup.Run(review, f.jj, "log", "-R", review, "--ignore-working-copy", "-r", `files("reviewer-scratch.txt") & ~@`, "--no-graph", "-T", `"kept"`); kept != "kept" {
		t.Fatalf("the reviewer's own file is in no change of its own after the move: %q", kept)
	}

	// The issue's branch goes from origin and from the shared clone's record of it.
	f.setup.Run(f.origin, f.git, "checkout", "--quiet", "main")
	f.setup.Run(f.origin, f.git, "branch", "--quiet", "--delete", "--force", Bookmark(request.Issue))
	f.setup.Run(request.Clone, f.git, "fetch", "--quiet", "--prune", "origin")
	f.provision(t, request)
	if at := f.setup.Run(review, f.git, "rev-parse", "HEAD"); at != f.base {
		t.Fatalf("after the issue's branch went, the review clone stands on %s, want the default branch's %s", at, f.base)
	}
	// The clone's trunk() is the default branch, which its jj resolves with the issue's branch
	// gone: jj names trunk() after origin's HEAD at `jj git init`, and an alias naming the issue's
	// branch fails every jj command once that branch goes (jj 0.46 resolves it for the short
	// prefixes of each commit it prints, so the provision's own `jj new` fails too).
	if trunk := f.setup.Run(review, f.jj, "log", "-R", review, "--ignore-working-copy", "-r", "trunk()", "--no-graph", "-T", "commit_id"); trunk != f.base {
		t.Fatalf("the review clone's trunk() is %q after the issue's branch went, want the default branch's %s", trunk, f.base)
	}
	request.DefaultBranch = "release/v7"
	if _, err := ProvisionReviewClone(context.Background(), f.run, request); err == nil || !strings.Contains(err.Error(), Bookmark(request.Issue)) || !strings.Contains(err.Error(), "release/v7") {
		t.Fatalf("a provision with neither branch at origin = %v, want a refusal naming both", err)
	}
}

// A `codegraph init` in a reviewer's clone leaves the reviewer's working copy clean, as one in an
// issue's workspace does: the review clone is a git repository of its own, and its own
// .git/info/exclude holds `.codegraph/` once when the clone is made, is left byte for byte as it
// was when a provision brings the clone to a new head, and holds the line once again after a
// provision of a clone whose exclude file lacks it, as one an older build made does. CodeGraph's
// own generated `.codegraph/.gitignore` (`*` then `!.gitignore`) would otherwise be snapshotted
// into the reviewer's working-copy change by its next jj command, which the fixture's `jj status`
// stands for.
func TestACodegraphInitLeavesAReviewClonesWorkingCopyClean(t *testing.T) {
	t.Parallel()
	f := newReviewFixture(t)
	request := f.request
	request.Head = ""
	review := request.Dir
	exclude := filepath.Join(review, ".git", "info", "exclude")
	// codegraphInit writes the file `codegraph init` leaves for git to see in the review clone,
	// runs the reviewer's jj with no --ignore-working-copy, so it snapshots the working copy, and
	// removes the file again, so each provision below is judged on its own.
	codegraphInit := func(after string) {
		t.Helper()
		writeFiles(t, review, map[string]string{".codegraph/.gitignore": "*\n!.gitignore\n"})
		if status := f.setup.Run(review, f.jj, "status", "-R", review); strings.Contains(status, "codegraph") {
			t.Errorf("after %s, jj status in the review clone = %q, want no .codegraph path tracked", after, status)
		}
		if err := os.RemoveAll(filepath.Join(review, ".codegraph")); err != nil {
			t.Fatal(err)
		}
	}

	f.provision(t, request)
	codegraphInit("the provision that made the clone")
	made, lines := codegraphLines(t, exclude)
	if lines != 1 {
		t.Errorf("after the provision that made the clone, %s = %q holds %d lines .codegraph/, want 1", exclude, made, lines)
	}

	f.commit(t, "base\nfirst\nsecond\n")
	f.setup.Run(request.Clone, f.git, "fetch", "--quiet", "origin")
	f.provision(t, request)
	codegraphInit("a provision that brought the clone to a new head")
	if after, _ := codegraphLines(t, exclude); after != made {
		t.Errorf("%s changed on a provision that brought the clone to a new head: %q -> %q", exclude, made, after)
	}

	// The clone's exclude file loses the line, as one a build before the line was written holds.
	if err := os.WriteFile(exclude, []byte(strings.ReplaceAll(made, ".codegraph/\n", "")), 0o600); err != nil {
		t.Fatal(err)
	}
	if body, lines := codegraphLines(t, exclude); lines != 0 {
		t.Fatalf("%s = %q still holds %d lines .codegraph/ once they were taken out", exclude, body, lines)
	}
	f.provision(t, request)
	codegraphInit("a provision of a clone whose exclude file lacked the line")
	if body, lines := codegraphLines(t, exclude); lines != 1 {
		t.Errorf("after a provision of a clone whose exclude file lacked it, %s = %q holds %d lines .codegraph/, want 1", exclude, body, lines)
	}
}

// A review clone whose .git/info/exclude a refresh cannot write `.codegraph/` into is made again
// beside it and replaces it once whole, rather than refused at every later provision until someone
// removes it: here the reviewer left there a symlink to a file outside the clone, or a fifo, and
// the write refuses each, the fifo rather than waiting on it, so the provision is waited for with
// no span of its own (testwait.Receive). The new clone stands on the head and its exclude file is
// a regular file holding `.codegraph/` once; the file outside the clone is left as it was; and
// the log holds one line, naming the exclude file and why it was refused.
func TestAReviewCloneWhoseExcludeFileCannotBeWrittenIsMadeAgain(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name  string
		plant func(t *testing.T, exclude, outside string)
		why   string
	}{
		{name: "a symlink to a file outside the clone", plant: func(t *testing.T, exclude, outside string) {
			if err := os.Symlink(outside, exclude); err != nil {
				t.Fatal(err)
			}
		}, why: "is a symlink"},
		{name: "a fifo", plant: func(t *testing.T, exclude, _ string) {
			if err := syscall.Mkfifo(exclude, 0o600); err != nil {
				t.Fatal(err)
			}
		}, why: "is a fifo"},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			f := newReviewFixture(t)
			request := f.request
			review := request.Dir
			exclude := filepath.Join(review, ".git", "info", "exclude")
			f.provision(t, request)

			outside := filepath.Join(t.TempDir(), "exclude")
			const before = "# a file outside the clone\n"
			if err := os.WriteFile(outside, []byte(before), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(exclude); err != nil {
				t.Fatal(err)
			}
			row.plant(t, exclude, outside)
			var logged []string
			request.Log = func(line string) { logged = append(logged, line) }
			done := make(chan error, 1)
			go func() { _, err := ProvisionReviewClone(context.Background(), f.run, request); done <- err }()
			if err := testwait.Receive(t, "ProvisionReviewClone of a review clone whose exclude file "+row.why, done); err != nil {
				t.Fatalf("a provision of a review clone whose %s %s = %v, want the clone made again", exclude, row.why, err)
			}

			if at := f.setup.Run(review, f.git, "rev-parse", "HEAD"); at != request.Head {
				t.Errorf("the review clone made again stands on %s, want the head given %s", at, request.Head)
			}
			if info, err := os.Lstat(exclude); err != nil || !info.Mode().IsRegular() {
				t.Fatalf("%s after the provision is %v (%v), want a regular file", exclude, info, err)
			}
			if body, lines := codegraphLines(t, exclude); lines != 1 {
				t.Errorf("%s = %q holds %d lines .codegraph/, want 1", exclude, body, lines)
			}
			if body, err := os.ReadFile(outside); err != nil || string(body) != before {
				t.Errorf("%s, outside the clone, now holds %q (%v), want %q", outside, body, err, before)
			}
			if len(logged) != 1 || !strings.Contains(logged[0], exclude+" "+row.why) {
				t.Errorf("the provision logged %q, want one line naming the clone's %s, which %s", logged, exclude, row.why)
			}
		})
	}
}

// A review clone whose jj working copy is stale is brought to the next head all the same. A
// provision cut off after its jj recorded an operation and before that jj updated the working copy
// leaves one, and jj refuses every later command that reads the working copy, the refresh's `jj
// new <head>` among them, so each later launch failed. Here the clone stands on the first head,
// then on a second, so it holds the files of both, and a jj that ignores the working copy moves @
// to a new change on another commit, which records an operation and leaves the working copy
// stale, as `jj status` then says. The next provision, at a third head, stands the clone on that
// head with a working copy jj no longer finds stale. In the first row @ moves onto the first head,
// whose files the clone holds, and the refresh updates the working copy. In the second it moves
// onto the default branch's commit, whose file the clone lacks and jj never fetches, as git's
// `rev-list --missing=print` of that commit shows before the next provision (a row whose commit
// holds no blob the clone lacks would test nothing), so jj cannot update the working copy, and
// the clone is made again, with a log line naming the stale working copy.
func TestAReviewCloneWhoseJJWorkingCopyIsStaleIsBroughtToTheNextHead(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		remade bool
	}{
		{"@ on a commit whose files the clone holds", false},
		{"@ on a commit whose files the clone lacks", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newReviewFixture(t)
			review := f.request.Dir
			var logged []string
			f.request.Log = func(line string) { logged = append(logged, line) }
			f.provision(t, f.request)
			f.request.Head = f.commit(t, "base\nfirst\nsecond\n")
			f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
			f.provision(t, f.request)

			home := t.TempDir()
			if err := os.WriteFile(filepath.Join(home, reviewJJConfig), nil, 0o600); err != nil {
				t.Fatal(err)
			}
			jj := f.setup.With(reviewJJEnv(home)...)
			onto := f.first
			if tc.remade {
				onto = f.base
			}
			jj.Run(review, f.jj, "--ignore-working-copy", "new", onto, "--color=never", "-R", review)
			if status, err := jj.Try(review, f.jj, "status", "--color=never", "-R", review); err == nil || !strings.Contains(status, "The working copy is stale") {
				t.Fatalf("jj status in the review clone, after a jj that ignored its working copy moved @ = %v\n%s\nwant the stale working copy, else this test made no stale clone", err, status)
			}
			if tc.remade {
				listed := f.setup.With("GIT_NO_LAZY_FETCH=1").Run(review, f.git, "rev-list", "--objects", "--no-walk", "--missing=print", onto)
				lacked := false
				for _, line := range strings.Split(listed, "\n") {
					if id, missing := strings.CutPrefix(line, "?"); missing && f.setup.Run(f.origin, f.git, "cat-file", "-t", id) == "blob" {
						lacked = true
					}
				}
				if !lacked {
					t.Fatalf("git rev-list --objects --no-walk --missing=print %s in the review clone lists no blob the clone lacks:\n%s\nso this row's stale commit holds none, and the row tests no lacking blob", onto, listed)
				}
			}

			f.request.Head = f.commit(t, "base\nfirst\nsecond\nthird\n")
			f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
			logged = nil
			if _, err := ProvisionReviewClone(context.Background(), f.run, f.request); err != nil {
				t.Fatalf("a provision at %s of a review clone whose jj working copy is stale: %v", f.request.Head, err)
			}
			if at := f.setup.Run(review, f.git, "rev-parse", "HEAD"); at != f.request.Head {
				t.Fatalf("the review clone stands on %s, want the later head %s", at, f.request.Head)
			}
			if status, err := jj.Try(review, f.jj, "status", "--color=never", "-R", review); err != nil || strings.Contains(status, "stale") {
				t.Fatalf("jj status in the review clone after the provision = %v\n%s\nwant a working copy jj does not find stale", err, status)
			}
			remade := slices.ContainsFunc(logged, func(line string) bool {
				return strings.Contains(line, "made again") && strings.Contains(line, "stale working copy")
			})
			if remade != tc.remade {
				t.Errorf("the provision logged %q, want a line saying the clone is made again for its stale working copy: %t", logged, tc.remade)
			}
		})
	}
}

// codegraphLines is the exclude file at path and how many of its lines are `.codegraph/`: "" and
// 0 where there is no file.
func codegraphLines(t *testing.T, path string) (string, int) {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	lines := 0
	for _, line := range strings.Split(string(body), "\n") {
		if line == ".codegraph/" {
			lines++
		}
	}
	return string(body), lines
}

// A review clone prints each object id abbreviated as a clone of the whole repository prints it:
// its core.abbrev is the length git abbreviates ids to by itself in the shared clone, which git
// takes from the count of the shared clone's packed objects, where git's own length in the review
// clone, which holds a bounded history, comes from the review clone's few objects. Here the shared
// clone fetches, in one pack, a branch of 20,000 commits that change nothing, so git abbreviates
// its ids to 8 hex digits, and the review clone holds only that branch's tip, so git's own length
// there is 7; the test fails where it is not shorter, since it would then test nothing. The review
// clone's core.abbrev is then the length of the head's id as the shared clone abbreviates it, and
// `git log --oneline -1` in the review clone prints that id; and after the reviewer adds a value
// of its own to core.abbrev, the next provision sets it back to that one value.
func TestAReviewClonePrintsIdsAbbreviatedAsTheSharedClonePrintsThem(t *testing.T) {
	t.Parallel()
	f := newReviewFixture(t)
	f.setup.Run(f.origin, f.git, "checkout", "--quiet", "-b", "padding")
	f.pad(t, 20000)
	f.setup.Run(f.origin, f.git, "checkout", "--quiet", Bookmark(f.request.Issue))
	f.setup.Run(f.request.Clone, f.git, "fetch", "--quiet", "origin")
	short := f.setup.Run(f.request.Clone, f.git, "rev-parse", "--short", f.first)
	review := f.request.Dir
	f.provision(t, f.request)
	if own := f.setup.Run(review, f.git, "-c", "core.abbrev=auto", "rev-parse", "--short", "HEAD"); len(own) >= len(short) {
		t.Fatalf("git abbreviates the head to %s by itself in the review clone and to %s in the shared clone, want it shorter in the review clone, else this test tests nothing", own, short)
	}
	prints := func(when string) {
		t.Helper()
		if abbrev, err := f.setup.Try(review, f.git, "config", "--get-all", "core.abbrev"); err != nil || strings.TrimSpace(abbrev) != strconv.Itoa(len(short)) {
			t.Errorf("%s, the review clone's core.abbrev = %q (%v), want %d, the length of %s, the head as the shared clone abbreviates it", when, abbrev, err, len(short), short)
		}
		if line := f.setup.Run(review, f.git, "log", "--oneline", "-1"); !strings.HasPrefix(line, short+" ") {
			t.Errorf("%s, git log --oneline -1 in the review clone prints %q, want the head's id as the shared clone abbreviates it, %s", when, line, short)
		}
	}
	prints("in a new review clone")
	f.setup.Run(review, f.git, "config", "--add", "core.abbrev", "auto")
	f.provision(t, f.request)
	prints("after the reviewer added core.abbrev=auto and the clone was provisioned again")
}

// The count a review clone's core.abbrev is set from is the number of objects the shared clone's
// pack indexes hold, as git counts them (`git count-objects -v`, in-pack), read from each
// version-2 index without running git. An index with no pack beside it, here a copy of the shared
// clone's one index, counts nothing and is told to no log, as git counts nothing of it (git's own
// count, read with that index in place, is unchanged). Beside a pack each, an index of version 1,
// which git index-pack writes here of the shared clone's pack, and one of version 3, one too short
// to hold its fanout table, one whose fanout table names more objects than its size holds, one
// whose fanout table goes down, a link and a FIFO are each left out, with a line to log naming it
// and why, in rolefile.OpenRegular's words for the link and the FIFO. The FIFO stays bare, with no
// reader or writer, and the count is waited for with no span of its own (testwait.Receive), so a
// read that waits on the FIFO fails this row by name before the test binary's deadline.
func TestAReviewClonesAbbreviationCountsTheSharedClonesPackedObjects(t *testing.T) {
	t.Parallel()
	f := newReviewFixture(t)
	f.setup.Run(f.request.Clone, f.git, "repack", "--quiet", "-a", "-d")
	inPack := func() uint64 {
		t.Helper()
		for line := range strings.SplitSeq(f.setup.Run(f.request.Clone, f.git, "count-objects", "-v"), "\n") {
			if count, ok := strings.CutPrefix(line, "in-pack: "); ok {
				packed, err := strconv.ParseUint(count, 10, 64)
				if err != nil {
					t.Fatal(err)
				}
				return packed
			}
		}
		t.Fatal("git count-objects -v printed no in-pack line")
		return 0
	}
	packed := inPack()
	pack := filepath.Join(f.request.Clone, ".git", "objects", "pack")
	indexes, err := filepath.Glob(filepath.Join(pack, "pack-*.idx"))
	if err != nil || len(indexes) != 1 || packed == 0 {
		t.Fatalf("the repacked shared clone holds the pack indexes %q (%v) and %d packed objects, want one index of them", indexes, err, packed)
	}
	copied, err := os.ReadFile(indexes[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pack, "pack-orphan.idx"), copied, 0o600); err != nil {
		t.Fatal(err)
	}
	if counted := inPack(); counted != packed {
		t.Fatalf("git counts %d packed objects with an index of no pack beside it, want %d, as without it", counted, packed)
	}

	refused := map[string]string{
		"pack-v1.idx":        "is of version 1, not 2",
		"pack-v3.idx":        "is of version 3, not 2",
		"pack-short.idx":     "fanout table",
		"pack-unsized.idx":   "is of 1032 bytes, which no index of the 1048576 objects its fanout table names is",
		"pack-unordered.idx": "fanout table whose entries go down",
		"pack-link.idx":      "is a symlink",
		"pack-fifo.idx":      "is a fifo",
	}
	for name := range refused {
		if err := os.WriteFile(filepath.Join(pack, strings.TrimSuffix(name, ".idx")+".pack"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	f.setup.Run(pack, f.git, "index-pack", "--index-version=1", "-o", filepath.Join(pack, "pack-v1.idx"), strings.TrimSuffix(indexes[0], ".idx")+".pack")
	fanout := make([]byte, 256*4)
	binary.BigEndian.PutUint32(fanout[len(fanout)-4:], 1<<20)
	// One object, a fanout table whose first entry names two, and the size of an index of one.
	unordered := make([]byte, 256*4+28+40)
	for entry := range 256 {
		binary.BigEndian.PutUint32(unordered[4*entry:], 1)
	}
	binary.BigEndian.PutUint32(unordered, 2)
	for name, body := range map[string][]byte{
		"pack-v3.idx":        slices.Concat([]byte("\xfftOc\x00\x00\x00\x03"), fanout),
		"pack-short.idx":     []byte("\xfftOc\x00\x00\x00\x02"),
		"pack-unsized.idx":   slices.Concat([]byte("\xfftOc\x00\x00\x00\x02"), fanout),
		"pack-unordered.idx": slices.Concat([]byte("\xfftOc\x00\x00\x00\x02"), unordered),
	} {
		if err := os.WriteFile(filepath.Join(pack, name), body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(indexes[0], filepath.Join(pack, "pack-link.idx")); err != nil {
		t.Fatal(err)
	}
	fifo := filepath.Join(pack, "pack-fifo.idx")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	var logged []string
	done := make(chan uint64, 1)
	go func() {
		done <- sharedCloneObjects(f.request.Clone, func(line string) { logged = append(logged, line) })
	}()
	if count := testwait.Receive(t, "sharedCloneObjects of a shared clone whose pack directory holds the FIFO "+fifo, done); count != packed {
		t.Errorf("the shared clone's pack indexes hold %d objects by sharedCloneObjects, want git's count of its packed objects, %d", count, packed)
	}
	for name, why := range refused {
		index := filepath.Join(pack, name)
		if !slices.ContainsFunc(logged, func(line string) bool {
			return strings.Contains(line, index) && strings.Contains(line, why) && strings.Contains(line, "left out of the count")
		}) {
			t.Errorf("sharedCloneObjects logged %q, want a line saying %s %s and is left out of the count", logged, index, why)
		}
	}
	if len(logged) != len(refused) {
		t.Errorf("sharedCloneObjects logged %d lines, want one for each of the %d indexes beside a pack it leaves out, and none for the index of no pack: %q", len(logged), len(refused), logged)
	}
}

// A review clone's core.abbrev is the length git 2.53 abbreviates an object id to by itself for
// the count of a repository's packed objects (repo_find_unique_abbrev_r): the index of the count's
// highest set bit plus one, halved and rounded up, and at least 7. So it is 7 below 2^14 objects,
// one digit more at each power of 4 from there, and 12 for the 15.48 million objects of a large
// shared clone.
func TestAReviewClonesAbbreviationIsGitsLengthForTheSharedClonesCount(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		count uint64
		want  int
	}{
		{0, 7}, {1, 7}, {1 << 13, 7}, {1<<14 - 1, 7},
		{1 << 14, 8}, {1 << 15, 8}, {1<<16 - 1, 8},
		{1 << 16, 9}, {1<<18 - 1, 9},
		{1 << 18, 10}, {1<<20 - 1, 10},
		{1 << 20, 11}, {1<<22 - 1, 11},
		{1 << 22, 12}, {15_480_000, 12}, {1<<24 - 1, 12},
		{1 << 24, 13},
		{1<<32 - 1, 16}, {1 << 32, 17},
	} {
		if got := reviewAbbrev(row.count); got != row.want {
			t.Errorf("reviewAbbrev(%d) = %d, want %d", row.count, got, row.want)
		}
	}
}

// A review clone reads a commit's parents as git reads them (recordedParents): the `parent` lines
// that directly follow its `tree` line, and no later `parent` header, such as one after
// `committer` whose text is an option that runs a command, nor a line of the message that reads
// like one. Parents are 40 hex digits of SHA-1 in either case, returned lower-case. Every other
// value and a commit whose first header is no tree are refused, naming the commit and what it records.
func TestAReviewCloneReadsACommitsParentsAsGitReadsThem(t *testing.T) {
	t.Parallel()
	commit, tree := strings.Repeat("c", 40), strings.Repeat("e", 40)
	first, second, sha256 := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("d", 64)
	const people = "author A <a@example.com> 1 +0000\ncommitter A <a@example.com> 1 +0000\n"
	for _, tc := range []struct {
		name, object string
		parents      []string
		refused      string
	}{
		{"a commit with no parent", "tree " + tree + "\n" + people + "\nroot\n", nil, ""},
		{"a merge", "tree " + tree + "\nparent " + first + "\nparent " + second + "\n" + people + "\nmerge\n", []string{first, second}, ""},
		{"a parent of SHA-256's length", "tree " + tree + "\nparent " + sha256 + "\n" + people + "\none\n", nil, `records the parent "` + sha256 + `", which is no full SHA-1 commit id`},
		{"one more parent header after committer", "tree " + tree + "\nparent " + first + "\n" + people + "parent --upload-pack=touch marker;git-upload-pack\n\nevil\n", []string{first}, ""},
		{"a message line that reads as a parent", "tree " + tree + "\nparent " + first + "\n" + people + "\nparent " + second + "\n", []string{first}, ""},
		{"a parent git reads that is no full commit id", "tree " + tree + "\nparent " + first + "\nparent --upload-pack=touch marker\n" + people + "\nevil\n", nil, `records the parent "--upload-pack=touch marker", which is no full SHA-1 commit id`},
		{"a parent of upper-case hex", "tree " + tree + "\nparent " + strings.ToUpper(first) + "\n" + people + "\none\n", []string{first}, ""},
		{"a parent of mixed-case hex", "tree " + tree + "\nparent " + first[:20] + strings.ToUpper(first[20:]) + "\n" + people + "\none\n", []string{first}, ""},
		{"a parent of 39 hex digits", "tree " + tree + "\nparent " + first[:39] + "\n" + people + "\none\n", nil, `records the parent "` + first[:39] + `", which is no full SHA-1 commit id`},
		{"a parent of 41 hex digits", "tree " + tree + "\nparent " + first + "a\n" + people + "\none\n", nil, `records the parent "` + first + `a", which is no full SHA-1 commit id`},
		{"a parent of 40 digits with a non-hex digit", "tree " + tree + "\nparent " + first[:39] + "g\n" + people + "\none\n", nil, `records the parent "` + first[:39] + `g", which is no full SHA-1 commit id`},
		{"an empty parent", "tree " + tree + "\nparent \n" + people + "\none\n", nil, `records the parent "", which is no full SHA-1 commit id`},
		{"a parent with leading whitespace", "tree " + tree + "\nparent  " + first + "\n" + people + "\none\n", nil, `records the parent " ` + first + `", which is no full SHA-1 commit id`},
		{"a parent with trailing whitespace", "tree " + tree + "\nparent " + first + " \n" + people + "\none\n", nil, `records the parent "` + first + ` ", which is no full SHA-1 commit id`},
		{"a commit whose first header is no tree", "parent " + first + "\ntree " + tree + "\n" + people + "\none\n", nil, "not its tree"},
	} {
		parents, err := recordedParents(commit, tc.object)
		switch {
		case tc.refused == "" && (err != nil || !slices.Equal(parents, tc.parents)):
			t.Errorf("%s: recordedParents = %q, %v, want %q", tc.name, parents, err, tc.parents)
		case tc.refused != "" && (err == nil || !strings.Contains(err.Error(), commit) || !strings.Contains(err.Error(), tc.refused)):
			t.Errorf("%s: recordedParents = %q, %v, want a refusal naming %s and saying %q", tc.name, parents, err, commit, tc.refused)
		}
	}
}

// A review clone's remote of GitHub fetches by one refspec, the default branch's, and with no
// default branch by none, and never by git remote add's wildcard, by which a bare `git fetch
// github` in the shallow clone would fetch from GitHub the whole history of each branch whose
// history passes through no commit the clone holds. A new clone holds that refspec alone; then
// the reviewer's git removes the remote and adds it again as `git remote add` adds one, at another
// URL, with the wildcard refspec and no mark of gh's default, as an earlier release's clone holds
// it, and the next provision sets the remote again as a new clone has it: GitHub's URL, the one
// refspec or none, and gh's default.
func TestAReviewClonesGitHubRemoteFetchesTheDefaultBranchAlone(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, defaultBranch string
		fetch               []string
	}{
		{"a request that names the default branch", "main", []string{"+refs/heads/main:refs/remotes/github/main"}},
		{"a request that names no default branch", "", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newReviewFixture(t)
			f.request.DefaultBranch = tc.defaultBranch
			dir := f.request.Dir
			remote := func(when string) {
				t.Helper()
				// git config exits 1 where the key is not there, which prints nothing.
				fetch, _ := f.setup.Try(dir, f.git, "config", "--get-all", "remote.github.fetch")
				if got := strings.Fields(fetch); !slices.Equal(got, tc.fetch) {
					t.Errorf("%s, the review clone's remote.github.fetch is %q, want %q", when, got, tc.fetch)
				}
				for key, want := range map[string]string{"remote.github.url": GitHubURL(f.request.Repo), "remote.github.gh-resolved": "base"} {
					if got, err := f.setup.Try(dir, f.git, "config", "--get-all", key); err != nil || strings.TrimSpace(got) != want {
						t.Errorf("%s, the review clone's %s is %q (%v), want %q", when, key, got, err, want)
					}
				}
			}
			f.provision(t, f.request)
			remote("in a new review clone")
			f.setup.Run(dir, f.git, "remote", "remove", ReviewGitHubRemote)
			f.setup.Run(dir, f.git, "remote", "add", ReviewGitHubRemote, "https://github.com/acme/elsewhere")
			if wildcard := f.setup.Run(dir, f.git, "config", "--get-all", "remote.github.fetch"); wildcard != "+refs/heads/*:refs/remotes/github/*" {
				t.Fatalf("git remote add gave the remote github the refspec %q, want its wildcard, else this row tests no wildcard", wildcard)
			}
			f.provision(t, f.request)
			remote("after the reviewer added the remote again with git remote add and the clone was provisioned again")
		})
	}
}

// A review clone's origin fetches by one refspec, the default branch's record at origin, and with
// no default branch by none. A new clone holds that refspec or none; then the reviewer's git gives
// origin the refspec `git clone` gave an earlier release's clone,
// +refs/heads/*:refs/remotes/origin/*, by which a bare `git fetch origin` takes every local branch
// of the shared clone, and the next provision sets origin's refspec again as a new clone has it:
// the one refspec or none.
func TestAReviewClonesOriginFetchesTheDefaultBranchsRecordAlone(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, defaultBranch string
		fetch               []string
	}{
		{"a request that names the default branch", "main", []string{"+refs/remotes/origin/main:refs/remotes/origin/main"}},
		{"a request that names no default branch", "", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newReviewFixture(t)
			f.request.DefaultBranch = tc.defaultBranch
			dir := f.request.Dir
			origin := func(when string) {
				t.Helper()
				// git config exits 1 where the key is not there, which prints nothing.
				fetch, _ := f.setup.Try(dir, f.git, "config", "--get-all", "remote.origin.fetch")
				if got := strings.Fields(fetch); !slices.Equal(got, tc.fetch) {
					t.Errorf("%s, the review clone's remote.origin.fetch is %q, want %q", when, got, tc.fetch)
				}
			}
			f.provision(t, f.request)
			origin("in a new review clone")
			f.setup.Run(dir, f.git, "config", "--replace-all", "remote.origin.fetch", "+refs/heads/*:refs/remotes/origin/*")
			f.provision(t, f.request)
			origin("after the reviewer gave origin git clone's refspec +refs/heads/*:refs/remotes/origin/* and the clone was provisioned again")
		})
	}
}

// A review provision removes the temporary sibling a killed attempt left beside the clone, its
// directory and reviewStagingSuffix, and never the review clone of a task beside it: the task whose
// slug is review-x has its review clone at `<key>.review-x`, and what the task wrote there stays.
func TestAReviewProvisionRemovesItsStagingSiblingAndKeepsATasksReviewClone(t *testing.T) {
	t.Parallel()
	f := newReviewFixture(t)
	task := f.request.Dir + ".review-x"
	writeFiles(t, task, map[string]string{"work.txt": "the task's\n"})
	staging := f.request.Dir + ".review_killed"
	writeFiles(t, staging, map[string]string{".git/HEAD": "ref: refs/heads/main\n"})
	f.provision(t, f.request)
	if body, err := os.ReadFile(filepath.Join(task, "work.txt")); err != nil || string(body) != "the task's\n" {
		t.Errorf("the review clone of the task review-x at %s holds work.txt = %q (%v) after a provision, want it kept", task, body, err)
	}
	if _, err := os.Lstat(staging); !os.IsNotExist(err) {
		t.Errorf("the temporary clone a killed attempt left at %s is still there: %v", staging, err)
	}
}

// A review provision removes a sibling of the clone named its directory, oldReviewStagingPrefix
// and decimal digits alone, as os.MkdirTemp named an earlier release's temporary clone, and never
// the review clone of a task whose slug begins with review- and goes on with anything but digits
// alone: what the tasks review-x and review-12a wrote in theirs stays.
func TestAReviewProvisionRemovesAnOldStagingSiblingOfDigitsAndKeepsATasksReviewClone(t *testing.T) {
	t.Parallel()
	f := newReviewFixture(t)
	old := f.request.Dir + ".review-4242"
	writeFiles(t, old, map[string]string{".git/HEAD": "ref: refs/heads/main\n"})
	tasks := []string{f.request.Dir + ".review-x", f.request.Dir + ".review-12a"}
	for _, task := range tasks {
		writeFiles(t, task, map[string]string{"work.txt": "the task's\n"})
	}
	f.provision(t, f.request)
	for _, task := range tasks {
		if body, err := os.ReadFile(filepath.Join(task, "work.txt")); err != nil || string(body) != "the task's\n" {
			t.Errorf("the task's review clone at %s holds work.txt = %q (%v) after a provision, want it kept", task, body, err)
		}
	}
	if _, err := os.Lstat(old); !os.IsNotExist(err) {
		t.Errorf("the temporary clone an earlier release left at %s is still there: %v", old, err)
	}
}

// gitCommandLog runs every command through Runner and keeps each git command it ran, its argv and
// its environment.
type gitCommandLog struct {
	Runner
	mu       sync.Mutex
	commands []Command
}

func (l *gitCommandLog) Run(ctx context.Context, command Command) (Result, error) {
	if command.Argv[0] == "git" {
		l.mu.Lock()
		l.commands = append(l.commands, Command{Argv: slices.Clone(command.Argv), Env: slices.Clone(command.Env)})
		l.mu.Unlock()
	}
	return l.Runner.Run(ctx, command)
}

func (l *gitCommandLog) ran() []Command {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.commands)
}

// gitReads is the value git reads for key under command's environment and the `-c` pairs its argv
// holds before the first other argument, run through run in dir, a directory that holds no
// repository, so only what command itself carries and what run adds to every process can answer:
// "" where git reads no value.
func gitReads(t *testing.T, run Runner, command Command, dir, key string) string {
	t.Helper()
	argv := []string{"git"}
	for i := 1; i+1 < len(command.Argv) && command.Argv[i] == "-c"; i += 2 {
		argv = append(argv, "-c", command.Argv[i+1])
	}
	result, err := run.Run(context.Background(), Command{Argv: append(argv, "config", "--get", key), Env: command.Env, Dir: dir, Timeout: testTimeout})
	if err != nil {
		t.Fatalf("read %s as %q reads it: %v", key, strings.Join(command.Argv, " "), err)
	}
	if result.ExitCode != 0 {
		return ""
	}
	return strings.TrimSpace(result.Stdout)
}

// Every git of a review clone's provision reads the four pack settings (packWindowConfig), which
// bound the pack windows gVisor counts as the pod's memory: that git reads no system configuration,
// so the image's /etc/gitconfig does not reach it, and its runner removes the role environment's
// pairs, so it reads them from its own environment (reviewProvisionEnv, reviewInspectEnv) or, for
// the fetch from origin, whose credential carries pairs of its own, from its command line
// (fetchFromOrigin). The provisions are a new clone, a clone made again to fetch a head only
// origin holds, and a clone already there brought to its head. The control is a git with no
// configuration of its own under the same runner, which reads none of the four: what each command
// reads is its own.
func TestEveryGitOfAReviewClonesProvisionReadsThePackWindows(t *testing.T) {
	t.Parallel()
	f := newReviewFixture(t)
	run := f.run
	log := &gitCommandLog{Runner: run}
	f.run = log
	f.request.Origin = OriginWithHelper(f.origin)
	f.provision(t, f.request)
	f.request.Head = f.commit(t, "base\nfirst\nsecond\n")
	f.provision(t, f.request)
	f.provision(t, f.request)
	commands := log.ran()
	if !slices.ContainsFunc(commands, func(c Command) bool { return slices.Contains(c.Argv, "fetch") && slices.Contains(c.Argv, f.origin) }) {
		t.Fatalf("no git of the provisions fetched from origin %s, so this test reads no fetch from origin: %d commands", f.origin, len(commands))
	}
	dir := t.TempDir()
	bare := Command{Argv: []string{"git", "status"}, Env: slices.Clone(isolatedGitConfig)}
	for _, pair := range packWindows {
		if got := gitReads(t, run, bare, dir, pair[0]); got != "" {
			t.Fatalf("control: a git with no configuration of its own reads %s=%q, want nothing", pair[0], got)
		}
	}
	for _, command := range commands {
		for _, pair := range packWindows {
			if got := gitReads(t, run, command, dir, pair[0]); got != pair[1] {
				t.Errorf("%q reads %s=%q, want %q", strings.Join(command.Argv, " "), pair[0], got, pair[1])
			}
		}
	}
}

// IssueWorkspace answers the issue's own workspace for a reviewer's clone, and any other directory
// as it is: the launcher's git lock sweep and its read of the workspace's creation work the issue's
// workspace whichever role's LEGION_WORKSPACE they read.
func TestIssueWorkspaceIsTheWorkspaceOfAReviewClonesIssue(t *testing.T) {
	t.Parallel()
	repo := ghrepo.MustParse("acme/widgets")
	located, err := Location("/legion", repo, "ACME-3")
	if err != nil {
		t.Fatal(err)
	}
	review, err := ReviewLocation("/legion", repo, "ACME-3")
	if err != nil {
		t.Fatal(err)
	}
	for dir, want := range map[string]string{
		review:                                located.Dir,
		located.Dir:                           located.Dir,
		"":                                    "",
		"/legion/reviews/acme/widgets":        "/legion/reviews/acme/widgets",
		"/elsewhere/reviews/acme/w/acme-3":    "/elsewhere/workspaces/acme/w/acme-3",
		"/legion/reviews/acme/widgets/ACME-3": "/legion/reviews/acme/widgets/ACME-3",
	} {
		if got := IssueWorkspace(dir); got != want {
			t.Errorf("IssueWorkspace(%q) = %q, want %q", dir, got, want)
		}
	}
}

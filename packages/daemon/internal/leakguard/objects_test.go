package leakguard

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/fixturegit"
	"github.com/sjawhar/legion/daemon/internal/leakguard/leakguardtest"
)

// annotatedTag writes the annotated tag name of target in repo with message, made by tagger's
// identity, and answers the tag object. A tag of a tag is written with no advice of git's.
func annotatedTag(t *testing.T, tagger fixturegit.Runner, repo, name, target, message string) string {
	t.Helper()
	tagger.Run(repo, "git", "-c", "advice.nestedTag=false", "tag", "--annotate", "--message", message, name, target)
	return tagger.Run(repo, "git", "rev-parse", "refs/tags/"+name)
}

// tagPush is the push of pushed to refs/tags/pushed, a ref the destination does not hold, whose
// name names nothing.
func tagPush(repo, pushed, destination string) PushRequest {
	return PushRequest{Dir: repo, Remote: "origin", URL: destination,
		Updates: []Update{{LocalRef: "refs/tags/pushed", LocalSHA: pushed, RemoteRef: "refs/tags/pushed", RemoteSHA: noSHA}}}
}

// An annotated tag publishes its name, its tagger and its message with it, so a push of one reads
// each, as records labelled as a commit's identity and message are, and reads the tag a tag is of
// in turn, whose name no ref of the push need name. Every tag here is of the commit the
// destination holds on its main, so the push adds no commit, and each is pushed to
// refs/tags/pushed (tagPush). A tag the destination already holds, at a ref of its own, is not
// read again: its message names a host here, and a push of it to another ref passes.
func TestAnAnnotatedTagsTaggerAndMessageAreRead(t *testing.T) {
	home, root := t.TempDir(), t.TempDir()
	repo := filepath.Join(root, "repo")
	fixture := fixturegit.Isolated(t, home)
	fixture.Run(root, fixturegit.InitWorkTree(repo, "main")...)
	base := commitFiles(t, fixture, repo, map[string]string{"README.md": "one\n"}, "the commit the destination holds")
	held := annotatedTag(t, fixture, repo, "held", base, "moved the run to "+leakguardtest.RulesHost+" this morning")
	destination := destinationAt(t, fixture, repo, base+":refs/heads/main", "refs/tags/held:refs/tags/held")
	for _, tc := range []struct {
		name string
		// build writes the case's tags and answers the one the push is of, and the report, nil
		// where the push passes.
		build func(t *testing.T) (pushed string, want []string)
	}{
		{
			name: "the message names a host",
			build: func(t *testing.T) (string, []string) {
				pushed := annotatedTag(t, fixture, repo, "message", base, "moved the run to "+leakguardtest.RulesHost+" this morning")
				return pushed, []string{"tag " + short(pushed) + " message: " + leakguardtest.RulesHostClass}
			},
		},
		{
			name: "the tagger identity names a host",
			build: func(t *testing.T) (string, []string) {
				pushed := annotatedTag(t, fixture.With("GIT_COMMITTER_EMAIL=builder@"+leakguardtest.RulesHost), repo, "tagger", base, "a message of no interest")
				return pushed, []string{"tag " + short(pushed) + " tagger: " + leakguardtest.RulesHostClass}
			},
		},
		{
			name: "the message of the tag a tag is of names a host",
			build: func(t *testing.T) (string, []string) {
				inner := annotatedTag(t, fixture, repo, "inner", base, "moved the run to "+leakguardtest.RulesHost+" this morning")
				return annotatedTag(t, fixture, repo, "outer", inner, "a message of no interest"), []string{"tag " + short(inner) + " message: " + leakguardtest.RulesHostClass}
			},
		},
		{
			name: "the name of the tag a tag is of names a host",
			build: func(t *testing.T) (string, []string) {
				inner := annotatedTag(t, fixture, repo, "inner-"+leakguardtest.RulesHost, base, "a message of no interest")
				return annotatedTag(t, fixture, repo, "named", inner, "a message of no interest"), []string{"tag " + short(inner) + " name: " + leakguardtest.RulesHostClass}
			},
		},
		{
			name: "a tag that names nothing",
			build: func(t *testing.T) (string, []string) {
				return annotatedTag(t, fixture, repo, "clean", base, "a message of no interest"), nil
			},
		},
		{
			name: "a tag the destination holds",
			build: func(t *testing.T) (string, []string) {
				return held, nil
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pushed, want := tc.build(t)
			guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public)
			wantReport(t, guard.Push(bound(t), tagPush(repo, pushed, destination)), want...)
		})
	}
}

// A ref can be at a blob or a tree, and so can the tag a tag chain ends at, and a push of one
// publishes that content with no commit around it. A blob is read as a file a commit adds that has
// no path, each line of it a record labelled by the blob; a tree is read as a root commit's files
// are, each path it holds, which a path that names something refuses alone, and each line of each
// of its text files. A path the path rule matches is reported as the path, beside the word rule's
// match in the path's own text, as a commit's path is (TestAPushReadsItsPathsAsPaths). Each file
// is read within the bound a commit's file is, 64 bytes here: a binary blob adds no line, and a
// text file above the bound refuses the push as a setup failure that names it. Every case pushes
// refs/tags/pushed (tagPush). A blob the destination holds, at a tag of its own, is not read
// again: it names a host here, and a push of it to another ref passes.
func TestABlobOrATreeARefOrATagIsAtIsRead(t *testing.T) {
	home, root := t.TempDir(), t.TempDir()
	repo := filepath.Join(root, "repo")
	fixture := fixturegit.Isolated(t, home)
	fixture.Run(root, fixturegit.InitWorkTree(repo, "main")...)
	base := commitFiles(t, fixture, repo, map[string]string{"README.md": "one\n"}, "the commit the destination holds")
	const named = "the runner answers at " + leakguardtest.RulesHost + "\n"
	const notes = "docs/" + leakguardtest.Word + "-notes.md"
	big := strings.Repeat("a line of ordinary prose\n", 4)
	const failed = "LEAK CHECK SETUP ERROR: the push to origin: what the push adds could not be read: "
	// blob writes content as a blob, as written, and answers it.
	blob := func(t *testing.T, content string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "blob")
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return fixture.Run(repo, "git", "hash-object", "-w", "--no-filters", path)
	}
	// treeOf writes a tree of files, each path a file of mode 100644 holding its content, through
	// an index of its own, and answers it.
	treeOf := func(t *testing.T, files map[string]string) string {
		t.Helper()
		index := fixture.With("GIT_INDEX_FILE=" + filepath.Join(t.TempDir(), "index"))
		for path, content := range files {
			index.Run(repo, "git", "update-index", "--add", "--cacheinfo", "100644,"+blob(t, content)+","+path)
		}
		return index.Run(repo, "git", "write-tree")
	}
	// tree writes a tree of README.md and docs/notes.md, the second holding notes, and answers it.
	tree := func(t *testing.T, notes string) string {
		t.Helper()
		return treeOf(t, map[string]string{"README.md": "one\n", "docs/notes.md": notes})
	}
	held := blob(t, "held "+named)
	destination := destinationAt(t, fixture, repo, base+":refs/heads/main", held+":refs/tags/held")
	for _, tc := range []struct {
		name string
		// build writes the case's objects and answers the one the push is at, and the report, nil
		// where the push passes.
		build func(t *testing.T) (pushed string, want []string)
		// whole is whether want is the whole report, each line whole, rather than each line's
		// record and class (reports).
		whole bool
		// failure is the setup failure the push is refused with, as a function of the object it is
		// at, and nil where there is none.
		failure func(pushed string) string
	}{
		{
			name: "an annotated tag of a blob that names a host",
			build: func(t *testing.T) (string, []string) {
				of := blob(t, "one\n"+named)
				return annotatedTag(t, fixture, repo, "blob-named", of, "a message of no interest"), []string{"blob " + short(of) + ": " + leakguardtest.RulesHostClass}
			},
		},
		{
			name: "a ref at a blob that names a host",
			build: func(t *testing.T) (string, []string) {
				pushed := blob(t, named+"two\n")
				return pushed, []string{"blob " + short(pushed) + ": " + leakguardtest.RulesHostClass}
			},
		},
		{
			name: "a ref at a tree whose file names a host",
			build: func(t *testing.T) (string, []string) {
				return tree(t, "one\n"+named), []string{"docs/notes.md: " + leakguardtest.RulesHostClass}
			},
		},
		{
			name: "an annotated tag of a tree whose file names a host",
			build: func(t *testing.T) (string, []string) {
				return annotatedTag(t, fixture, repo, "tree-named", tree(t, named+"two\n"), "a message of no interest"), []string{"docs/notes.md: " + leakguardtest.RulesHostClass}
			},
		},
		{
			name: "a ref at a tree whose path alone names the invented word",
			build: func(t *testing.T) (string, []string) {
				// Its one file is empty, so the file's path is the one record the tree adds: a
				// line of the file would be a record labelled by that path, which the path rule
				// matches as well.
				return treeOf(t, map[string]string{notes: ""}), []string{
					notes + ": " + leakguardtest.WordPathClass + ": matched the path",
					leakguardtest.ReportLine(notes, leakguardtest.WordClass, "/"+leakguardtest.Word+"-", 1, notes),
				}
			},
			whole: true,
		},
		{
			name: "a tag of a blob that names nothing",
			build: func(t *testing.T) (string, []string) {
				return annotatedTag(t, fixture, repo, "blob-clean", blob(t, "a line of ordinary prose\n"), "a message of no interest"), nil
			},
		},
		{
			name: "a ref at a tree that names nothing",
			build: func(t *testing.T) (string, []string) {
				return tree(t, "a line of ordinary prose\n"), nil
			},
		},
		{
			name: "a binary blob",
			build: func(t *testing.T) (string, []string) {
				return blob(t, "\x00"+named), nil
			},
		},
		{
			name: "a blob the destination holds",
			build: func(t *testing.T) (string, []string) {
				return held, nil
			},
		},
		{
			name: "a text blob above the bound",
			build: func(t *testing.T) (string, []string) {
				return blob(t, big), nil
			},
			failure: func(pushed string) string {
				return failed + "blob " + short(pushed) + " is 100 bytes, more than the 64 bytes a blob is read up to"
			},
		},
		{
			name: "a tree whose text file is above the bound",
			build: func(t *testing.T) (string, []string) {
				return tree(t, big), nil
			},
			failure: func(pushed string) string {
				return failed + "tree " + short(pushed) + "'s file docs/notes.md is 100 bytes, more than the 64 bytes a tree's file is read up to"
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pushed, want := tc.build(t)
			guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public)
			guard.blobBound = 64
			err := guard.Push(bound(t), tagPush(repo, pushed, destination))
			switch {
			case tc.failure != nil:
				if got, want := setupFailure(t, err).Error(), tc.failure(pushed); got != want {
					t.Errorf("the setup failure is %q, want %q", got, want)
				}
			case tc.whole:
				if got := refusal(t, err).Lines; !slices.Equal(got, want) {
					t.Errorf("the report is\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
				}
			default:
				wantReport(t, err, want...)
			}
		})
	}
}

// A merge of a signed tag holds that whole tag object in its mergetag header, the tag's name, its
// tagger, its message and its signature, which the merge publishes whether or not the tag itself
// is pushed, so a push of the merge reads that header as a record labelled by the merge, as its
// identities and message are. git writes the header for a signed tag alone, so each tag here is
// signed, with an ed25519 key of the test's own under gpg.format=ssh, and each merge is made onto
// main with a message that names nothing. The destination holds the base on main and the tagged
// commit on a branch of its own, so the push of main adds the merge alone, and no tag is pushed:
// what a tag names reaches the push through the mergetag header alone. A merge of a tag that
// names nothing, whose own author names a host, is refused for its author once: the merge's
// author is read as its author record, and no header record reads it again.
func TestAMergeOfASignedTagHasItsMergetagRead(t *testing.T) {
	if _, err := exec.LookPath("ssh-keygen"); err != nil {
		t.Skip("no ssh-keygen on this machine, which git signs a tag with under gpg.format=ssh")
	}
	home, root := t.TempDir(), t.TempDir()
	repo := filepath.Join(root, "repo")
	fixture := fixturegit.Isolated(t, home)
	fixture.Run(root, fixturegit.InitWorkTree(repo, "main")...)
	base := commitFiles(t, fixture, repo, map[string]string{"README.md": "one\n"}, "the commit the destination holds")
	fixture.Run(repo, "git", "checkout", "--quiet", "-b", "release")
	release := commitFiles(t, fixture, repo, map[string]string{"release.md": "a line of the release\n"}, "the release")
	destination := destinationAt(t, fixture, repo, base+":refs/heads/main", release+":refs/heads/release")
	key := filepath.Join(t.TempDir(), "key")
	fixture.Run(root, "ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", "a key of the test's own", "-f", key)
	for _, tc := range []struct {
		name string
		// tag is the signed tag of the release the merge is of, made by tagger with message.
		tag, message string
		tagger       fixturegit.Runner
		// merger makes the merge, as its author.
		merger fixturegit.Runner
		// record is the merge's record the push is refused for, "" where the push passes.
		record string
	}{
		{
			name:    "the tagger of the tag a merge is of names a host",
			tag:     "tagger",
			message: "a message of no interest",
			tagger:  fixture.With("GIT_COMMITTER_EMAIL=builder@" + leakguardtest.RulesHost),
			merger:  fixture,
			record:  "mergetag",
		},
		{
			name:    "the message of the tag a merge is of names a host",
			tag:     "message",
			message: "moved the run to " + leakguardtest.RulesHost + " this morning",
			tagger:  fixture,
			merger:  fixture,
			record:  "mergetag",
		},
		{
			name:    "a merge of a signed tag that names nothing",
			tag:     "clean",
			message: "a message of no interest",
			tagger:  fixture,
			merger:  fixture,
		},
		{
			name:    "a merge of a signed tag that names nothing, whose author names a host",
			tag:     "authored",
			message: "a message of no interest",
			tagger:  fixture,
			merger:  fixture.With("GIT_AUTHOR_EMAIL=builder@" + leakguardtest.RulesHost),
			record:  "author",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.tagger.Run(repo, "git", "-c", "gpg.format=ssh", "-c", "user.signingkey="+key+".pub", "tag", "-s", "-m", tc.message, tc.tag, release)
			tc.merger.Run(repo, "git", "checkout", "--quiet", "-B", "main", base)
			tc.merger.Run(repo, "git", "merge", "--quiet", "--no-ff", "-m", "Merge the release", tc.tag)
			merge := fixture.Run(repo, "git", "rev-parse", "HEAD")
			if !strings.Contains(fixture.Run(repo, "git", "cat-file", "commit", merge), "\nmergetag object ") {
				t.Fatalf("the merge %s holds no mergetag header, so the case would prove nothing", short(merge))
			}
			var want []string
			if tc.record != "" {
				want = []string{"commit " + short(merge) + " " + tc.record + ": " + leakguardtest.RulesHostClass}
			}
			guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public)
			wantReport(t, guard.Push(bound(t), mainPush(repo, base, merge, "origin", destination)), want...)
		})
	}
}

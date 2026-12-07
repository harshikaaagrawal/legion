package leakguard

import (
	"bytes"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/fixtureenv"
	"github.com/sjawhar/legion/daemon/internal/fixturegit"
	"github.com/sjawhar/legion/daemon/internal/leakguard/leakguardtest"
	"github.com/sjawhar/legion/daemon/internal/redact"
)

// A push's records are read from the commits it would add, out of a real repository: the
// message, the author identity, each added line of each file, and the ref name are each read,
// and a commit the destination already holds is not read at all. Every case here pushes one commit
// that names something private in one of those places, and the last one names nothing anywhere
// and is passed.
func TestAPushsRecordsAreReadFromItsCommits(t *testing.T) {
	home, root := t.TempDir(), t.TempDir()
	remote, repo := filepath.Join(root, "remote.git"), filepath.Join(root, "repo")
	// The fixture's own git runs under an environment that reaches no repository, remote,
	// credential or configuration but the test's (docs/testing.md).
	fixture := fixturegit.Isolated(t, home)
	fixture.Run(root, fixturegit.InitBare(remote, "main")...)
	fixture.Run(root, fixturegit.InitWorkTree(repo, "main")...)
	noAutoMaintenance(fixture, "git", remote, repo)
	write := func(t *testing.T, name, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(repo, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	commit := func(t *testing.T, message string, env ...string) string {
		t.Helper()
		fixture.Run(repo, "git", "add", "-A")
		fixture.With(env...).Run(repo, "git", "commit", "--quiet", "-m", message)
		return fixture.Run(repo, "git", "rev-parse", "HEAD")
	}
	write(t, "README.md", "one\n")
	base := commit(t, "the commit the destination holds")
	// The destination advertises the base on main.
	fixture.Run(repo, "git", "push", "--quiet", remote, "main")
	branch := func(t *testing.T, name string) {
		t.Helper()
		fixture.Run(repo, "git", "checkout", "--quiet", "-B", name, base)
	}

	for _, tc := range []struct {
		name string
		// build makes the case's commit on a branch of its own and answers its sha.
		build func(t *testing.T) string
		// ref is the ref the destination would hold, "refs/heads/main" where the case leaves it
		// empty.
		ref string
		// newRef means the update names no remote SHA. The destination still advertises main.
		newRef bool
		// want is the report, "<record>: <class>" a line, as a function of the commit's sha, and
		// nil where the push passes.
		want func(head string) []string
	}{
		{
			name: "the message names a host",
			build: func(t *testing.T) string {
				branch(t, "message")
				write(t, "README.md", "one\ntwo\n")
				return commit(t, "moved the run to "+leakguardtest.RulesHost+" this morning")
			},
			want: func(head string) []string {
				return []string{"commit " + short(head) + " message: " + leakguardtest.RulesHostClass}
			},
		},
		{
			name: "the author identity names a host",
			build: func(t *testing.T) string {
				branch(t, "author")
				write(t, "README.md", "one\nthree\n")
				return commit(t, "a message of no interest", "GIT_AUTHOR_EMAIL=builder@"+leakguardtest.RulesHost)
			},
			want: func(head string) []string {
				return []string{"commit " + short(head) + " author: " + leakguardtest.RulesHostClass}
			},
		},
		{
			name: "an added line of a tracked file names a host",
			build: func(t *testing.T) string {
				branch(t, "line")
				write(t, "README.md", "one\nthe runner answers at "+leakguardtest.RulesHost+"\n")
				return commit(t, "a message of no interest")
			},
			want: func(string) []string { return []string{"README.md: " + leakguardtest.RulesHostClass} },
		},
		{
			name: "the ref name names a host",
			build: func(t *testing.T) string {
				branch(t, "ref-name")
				write(t, "README.md", "one\nfour\n")
				return commit(t, "a message of no interest")
			},
			ref:    "refs/heads/legion/" + leakguardtest.RulesHost,
			newRef: true,
			want:   func(string) []string { return []string{"the ref name: " + leakguardtest.RulesHostClass} },
		},
		{
			name: "a commit that names nothing",
			build: func(t *testing.T) string {
				branch(t, "clean")
				if err := os.MkdirAll(filepath.Join(repo, "docs"), 0o700); err != nil {
					t.Fatal(err)
				}
				write(t, "docs/notes.md", "a line of ordinary prose\n")
				return commit(t, "a message of no interest")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			head := tc.build(t)
			ref, remoteSHA := tc.ref, base
			if ref == "" {
				ref = "refs/heads/main"
			}
			if tc.newRef {
				remoteSHA = noSHA
			}
			guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public)
			err := guard.Push(bound(t), PushRequest{
				Dir:    repo,
				Remote: "origin",
				URL:    remote,
				Updates: []Update{{
					LocalRef:  ref,
					LocalSHA:  head,
					RemoteRef: ref,
					RemoteSHA: remoteSHA,
				}},
			})
			if tc.want == nil {
				if err != nil {
					t.Fatalf("a push that names nothing: %v", err)
				}
				return
			}
			reports(t, refusal(t, err).Lines, tc.want(head)...)
		})
	}
}

// A push the rules refuse shows, for each finding, the record, the class, the match and the line
// it stands on, and the line is the line of the message or of the file: a commit message's third
// line; two lines a commit of one parent adds past a file's first line, read from its blob, counted
// in it; a line of a merge's own resolution counted in the merge's file, past a line of the
// parents' that the resolution keeps; and the ref name, a line of its own. Each line is the one
// git and the engine wrote for a real push, and the message's third line holds the engine to
// counting a record's lines from 0.
func TestPushRefusalShowsMatch(t *testing.T) {
	const (
		host  = leakguardtest.RulesHost
		class = leakguardtest.RulesHostClass
	)
	home, root := t.TempDir(), t.TempDir()
	remote, repo := filepath.Join(root, "remote.git"), filepath.Join(root, "repo")
	fixture := fixturegit.Isolated(t, home)
	fixture.Run(root, fixturegit.InitBare(remote, "main")...)
	fixture.Run(root, fixturegit.InitWorkTree(repo, "main")...)
	noAutoMaintenance(fixture, "git", remote, repo)
	write := func(t *testing.T, name, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(repo, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	commit := func(t *testing.T, message string) string {
		t.Helper()
		fixture.Run(repo, "git", "add", "-A")
		fixture.Run(repo, "git", "commit", "--quiet", "-m", message)
		return fixture.Run(repo, "git", "rev-parse", "HEAD")
	}
	write(t, "README.md", "one\ntwo\nthree\nfour\nfive\n")
	write(t, "notes.md", "first\nsecond\nthird\nfourth\nfifth\n")
	base := commit(t, "the commit the destination holds")
	fixture.Run(repo, "git", "remote", "add", "origin", remote)
	fixture.Run(repo, "git", "push", "--quiet", "origin", "main")
	branch := func(t *testing.T, name string) {
		t.Helper()
		fixture.Run(repo, "git", "checkout", "--quiet", "-B", name, base)
	}

	for _, tc := range []struct {
		name string
		// build makes the case's commits on a branch of their own and answers the head's sha.
		build func(t *testing.T) string
		// ref is a new ref the push creates, and empty for a push to main.
		ref string
		// want is the whole report, as a function of the head's sha.
		want func(head string) []string
	}{
		{
			name: "the commit message",
			build: func(t *testing.T) string {
				branch(t, "message")
				write(t, "README.md", "one\ntwo\nthree\nfour\nfive\nsix\n")
				return commit(t, "a subject of no interest\n\nmoved the run to "+host+" this morning")
			},
			want: func(head string) []string {
				return []string{leakguardtest.ReportLine("commit "+short(head)+" message", class, host+" ", 3, "moved the run to "+host+" this morning")}
			},
		},
		{
			name: "added lines, in hunks that start past the file's first line",
			build: func(t *testing.T) string {
				branch(t, "lines")
				write(t, "README.md", "one\ntwo\nthree\nan added line\nthe runner answers at "+host+"\nfour\nfive\nsix\nthe spare answers at "+host+"\n")
				return commit(t, "a message of no interest")
			},
			want: func(string) []string {
				return []string{
					leakguardtest.ReportLine("README.md", class, host, 5, "the runner answers at "+host),
					leakguardtest.ReportLine("README.md", class, host, 9, "the spare answers at "+host),
				}
			},
		},
		{
			name: "a line of a merge's own resolution",
			build: func(t *testing.T) string {
				branch(t, "side")
				write(t, "notes.md", "first\nsecond\nthird\nthe side's fourth\nfifth\n")
				commit(t, "the side's commit")
				branch(t, "merged")
				write(t, "notes.md", "the merged first\nsecond\nthird\nfourth\nfifth\n")
				commit(t, "the merged branch's commit")
				fixture.Run(repo, "git", "merge", "--quiet", "--no-ff", "--no-commit", "side")
				// The resolution replaces the second line, which both parents hold: it stands at
				// the merge's file's second line, after the first parent's first.
				write(t, "notes.md", "the merged first\nthe resolution answers at "+host+"\nthird\nthe side's fourth\nfifth\n")
				head := commit(t, "the merge")
				if parents := fixture.Run(repo, "git", "rev-list", "--parents", "-n", "1", head); len(strings.Fields(parents)) != 3 {
					t.Fatalf("the fixture's head is %q, want a commit of two parents", parents)
				}
				return head
			},
			want: func(string) []string {
				return []string{leakguardtest.ReportLine("notes.md", class, host, 2, "the resolution answers at "+host)}
			},
		},
		{
			name: "the ref name",
			build: func(t *testing.T) string {
				branch(t, "ref-name")
				write(t, "README.md", "one\ntwo\nthree\nfour\nfive\nseven\n")
				return commit(t, "a message of no interest")
			},
			ref: "refs/heads/legion/" + host,
			want: func(string) []string {
				return []string{leakguardtest.ReportLine("the ref name", class, host, 1, "refs/heads/legion/"+host)}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			head := tc.build(t)
			update := Update{LocalRef: "refs/heads/main", LocalSHA: head, RemoteRef: "refs/heads/main", RemoteSHA: base}
			if tc.ref != "" {
				update = Update{LocalRef: tc.ref, LocalSHA: head, RemoteRef: tc.ref, RemoteSHA: noSHA}
			}
			guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public)
			err := guard.Push(bound(t), PushRequest{
				Dir:     repo,
				Remote:  "origin",
				URL:     remote,
				Updates: []Update{update},
			})
			if got, want := refusal(t, err).Lines, tc.want(head); !slices.Equal(got, want) {
				t.Errorf("the report is\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
		})
	}
}

// A push's paths are read as paths, through the push's own records. A path the path rule matches
// is reported once as the path, though the rule matches every record of the file's, beside the
// word rule's match in the path's own text. The fixture's path-scoped allowlist still clears its
// one vendored file, and not the same line in the file beside it.
func TestAPushReadsItsPathsAsPaths(t *testing.T) {
	const notes = "docs/" + leakguardtest.Word + "-notes.md"
	const line = "var " + leakguardtest.Word + " = require('./lantern')"
	home, root := t.TempDir(), t.TempDir()
	remote, repo := filepath.Join(root, "remote.git"), filepath.Join(root, "repo")
	fixture := fixturegit.Isolated(t, home)
	fixture.Run(root, fixturegit.InitBare(remote, "main")...)
	fixture.Run(root, fixturegit.InitWorkTree(repo, "main")...)
	noAutoMaintenance(fixture, "git", remote, repo)
	write := func(t *testing.T, name, content string) {
		t.Helper()
		path := filepath.Join(repo, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	commit := func(t *testing.T, message string) string {
		t.Helper()
		fixture.Run(repo, "git", "add", "-A")
		fixture.Run(repo, "git", "commit", "--quiet", "-m", message)
		return fixture.Run(repo, "git", "rev-parse", "HEAD")
	}
	write(t, "README.md", "one\n")
	base := commit(t, "the commit the destination holds")
	fixture.Run(repo, "git", "remote", "add", "origin", remote)
	fixture.Run(repo, "git", "push", "--quiet", "origin", "main")

	for _, tc := range []struct {
		name  string
		files map[string]string
		// want is the whole report.
		want []string
	}{
		{
			name:  "a path the path rule matches",
			files: map[string]string{notes: "a line of ordinary prose\nand a second\n"},
			want: []string{
				notes + ": " + leakguardtest.WordPathClass + ": matched the path",
				leakguardtest.ReportLine(notes, leakguardtest.WordClass, "/"+leakguardtest.Word+"-", 1, notes),
			},
		},
		{
			name:  "the vendored file's allowlist",
			files: map[string]string{leakguardtest.AllowedPath: line + "\n", "vendor/glasswing/other.js": line + "\n"},
			want:  []string{leakguardtest.ReportLine("vendor/glasswing/other.js", leakguardtest.WordClass, " "+leakguardtest.Word+" ", 1, line)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture.Run(repo, "git", "checkout", "--quiet", "-B", strings.ReplaceAll(tc.name, " ", "-"), base)
			for name, content := range tc.files {
				write(t, name, content)
			}
			head := commit(t, "a message of no interest")
			guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public)
			err := guard.Push(bound(t), PushRequest{
				Dir:     repo,
				Remote:  "origin",
				URL:     remote,
				Updates: []Update{{LocalRef: "refs/heads/main", LocalSHA: head, RemoteRef: "refs/heads/main", RemoteSHA: base}},
			})
			if got := refusal(t, err).Lines; !slices.Equal(got, tc.want) {
				t.Errorf("the report is\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
			}
		})
	}
}

// A commit of one parent's path comes from diff-tree's listing, which -z writes as it is, and its
// line from the file's blob, counted in the file. So an added line of a file whose path holds a
// space is named by that path in the report, quoted in a patch or not; and a rule file's
// path-scoped allowlist anchored on such a path clears that file's added lines, as it clears the
// added lines of a file whose path holds none.
func TestAPushNamesAFileWhosePathHoldsASpaceByItsPath(t *testing.T) {
	const (
		host  = leakguardtest.RulesHost
		class = leakguardtest.RulesHostClass
		plain = "docs/a b.md"
		quote = `docs/a "b" c.md`
	)
	const vendored = "vendor/glass wing/bundle.js"
	rules := strings.Replace(leakguardtest.Rules, "^vendor/glasswing/bundle[.]js$", "^vendor/glass wing/bundle[.]js$", 1)
	if rules == leakguardtest.Rules {
		t.Fatal("the fixture's allowlist path was not found, so this test would allow nothing")
	}
	rulesFile := filepath.Join(t.TempDir(), "rules.toml")
	if err := os.WriteFile(rulesFile, []byte(rules), 0o600); err != nil {
		t.Fatal(err)
	}
	home, root := t.TempDir(), t.TempDir()
	remote, repo := filepath.Join(root, "remote.git"), filepath.Join(root, "repo")
	fixture := fixturegit.Isolated(t, home)
	fixture.Run(root, fixturegit.InitBare(remote, "main")...)
	fixture.Run(root, fixturegit.InitWorkTree(repo, "main")...)
	noAutoMaintenance(fixture, "git", remote, repo)
	write := func(t *testing.T, name, content string) {
		t.Helper()
		path := filepath.Join(repo, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	commit := func(t *testing.T, message string) string {
		t.Helper()
		fixture.Run(repo, "git", "add", "-A")
		fixture.Run(repo, "git", "commit", "--quiet", "-m", message)
		return fixture.Run(repo, "git", "rev-parse", "HEAD")
	}
	write(t, "README.md", "one\n")
	base := commit(t, "the commit the destination holds")
	fixture.Run(repo, "git", "remote", "add", "origin", remote)
	fixture.Run(repo, "git", "push", "--quiet", "origin", "main")
	write(t, plain, "the runner answers at "+host+"\n")
	write(t, quote, "the spare answers at "+host+"\n")
	write(t, vendored, "var "+leakguardtest.Word+" = require('./lantern')\n")
	head := commit(t, "a message of no interest")

	guard := New(Options{
		Check:      leakguardtest.Write(t, t.TempDir(), passes),
		Visibility: answers(Public, nil),
		Env:        append(fixtureenv.Isolated(t.TempDir()), RulesFileVar+"="+rulesFile),
	})
	err := guard.Push(bound(t), PushRequest{
		Dir:     repo,
		Remote:  "origin",
		URL:     remote,
		Updates: []Update{{LocalRef: "refs/heads/main", LocalSHA: head, RemoteRef: "refs/heads/main", RemoteSHA: base}},
	})
	want := []string{
		leakguardtest.ReportLine(quote, class, host, 1, "the spare answers at "+host),
		leakguardtest.ReportLine(plain, class, host, 1, "the runner answers at "+host),
	}
	if got := refusal(t, err).Lines; !slices.Equal(got, want) {
		t.Errorf("the report is\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// A push the destination already holds everything of adds no commit and so has no record but its
// ref name, which is what a push of an existing commit to a new name is.
func TestAPushThatAddsNoCommitReadsNoCommit(t *testing.T) {
	home, root := t.TempDir(), t.TempDir()
	repo := filepath.Join(root, "repo")
	fixture := fixturegit.Isolated(t, home)
	fixture.Run(root, fixturegit.InitWorkTree(repo, "main")...)
	noAutoMaintenance(fixture, "git", repo)
	if err := os.WriteFile(filepath.Join(repo, "README.md"), []byte("the file names "+leakguardtest.RulesHost+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	fixture.Run(repo, "git", "add", "-A")
	fixture.Run(repo, "git", "commit", "--quiet", "-m", "a commit naming "+leakguardtest.RulesHost)
	head := fixture.Run(repo, "git", "rev-parse", "HEAD")
	// Use the destination path as the remote name, as Git does for a push by URL.
	remote := filepath.Join(root, "remote with a space.git")
	fixture.Run(root, fixturegit.InitBare(remote, "main")...)
	noAutoMaintenance(fixture, "git", remote)
	fixture.Run(repo, "git", "push", "--quiet", remote, "main")
	guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public)
	// The destination holds the commit on main. Only the new ref name needs to be read.
	err := guard.Push(bound(t), PushRequest{
		Dir:     repo,
		Remote:  remote,
		URL:     remote,
		Updates: []Update{{LocalRef: "refs/heads/main", LocalSHA: head, RemoteRef: "refs/heads/work", RemoteSHA: noSHA}},
	})
	if err != nil {
		t.Fatalf("a push that adds no commit: %v", err)
	}
}

// A push that fast-forwards a branch far behind the destination's main reads only the commits
// of its own. The destination holds the branch at an old main, and the push is that branch based
// on today's main, so every main commit between the two tips stands between the branch's old tip
// and its new one. The destination already advertises main, so the push publishes none of its
// commits. One of those main commits has an author a rule refuses. The control is a commit of
// the push's own with that author: the report names it and nothing of main's.
func TestAPushOverTheDestinationsMainReadsOnlyItsOwnCommits(t *testing.T) {
	home, root := t.TempDir(), t.TempDir()
	remote, repo := filepath.Join(root, "remote.git"), filepath.Join(root, "repo")
	fixture := fixturegit.Isolated(t, home)
	fixture.Run(root, fixturegit.InitBare(remote, "main")...)
	fixture.Run(root, fixturegit.InitWorkTree(repo, "main")...)
	noAutoMaintenance(fixture, "git", remote, repo)
	write := func(t *testing.T, name, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(repo, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	commit := func(t *testing.T, message string, env ...string) string {
		t.Helper()
		fixture.Run(repo, "git", "add", "-A")
		fixture.With(env...).Run(repo, "git", "commit", "--quiet", "-m", message)
		return fixture.Run(repo, "git", "rev-parse", "HEAD")
	}
	const branch = "refs/heads/legion/LEGION-1"
	write(t, "README.md", "one\n")
	old := commit(t, "the main the branch was cut from")
	// The destination holds main and the branch, both at that old main.
	fixture.Run(repo, "git", "remote", "add", "origin", remote)
	fixture.Run(repo, "git", "push", "--quiet", "origin", "main", "main:"+branch)
	// Main moves on at the destination, and this repository's origin/main moves with it, as a
	// fetch would leave it. The first of those commits has an author a rule refuses.
	write(t, "README.md", "one\ntwo\n")
	commit(t, "a main commit", "GIT_AUTHOR_EMAIL=builder@"+leakguardtest.RulesHost)
	write(t, "README.md", "one\ntwo\nthree\n")
	commit(t, "a later main commit")
	fixture.Run(repo, "git", "push", "--quiet", "origin", "main")
	// The branch is based on today's main, and the destination still holds it at the old one.
	fixture.Run(repo, "git", "checkout", "--quiet", "-b", "legion/LEGION-1", "origin/main")
	push := func(t *testing.T, head string) error {
		t.Helper()
		guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public)
		return guard.Push(bound(t), PushRequest{
			Dir:     repo,
			Remote:  "origin",
			URL:     remote,
			Updates: []Update{{LocalRef: branch, LocalSHA: head, RemoteRef: branch, RemoteSHA: old}},
		})
	}
	write(t, "work.md", "a line of the branch's own\n")
	own := commit(t, "the branch's own commit")
	if err := push(t, own); err != nil {
		t.Fatalf("a push over main's commits whose own commit names nothing: %v", err)
	}
	write(t, "work.md", "a line of the branch's own\nand another\n")
	named := commit(t, "a second commit of the branch's own", "GIT_AUTHOR_EMAIL=builder@"+leakguardtest.RulesHost)
	// One line, the push's own commit, and none of main's.
	reports(t, refusal(t, push(t, named)).Lines, "commit "+short(named)+" author: "+leakguardtest.RulesHostClass)
}

// A root commit's own added lines are read. A root commit has no parent to diff against, so a
// diff-tree asked for one answers nothing at all, and the first push of a repository — the one
// push that is all root commit — would carry every line of every file past the rules. The
// repository here is the whole of what the push publishes, as a `legion workspace-init` clone
// pushed to a new remote is.
//
// They are read whatever encoding the push sets for git show's output (outputEncodings).
func TestARootCommitsAddedLinesAreRead(t *testing.T) {
	for _, setting := range outputEncodings {
		t.Run(setting.name, func(t *testing.T) {
			home, root := t.TempDir(), t.TempDir()
			repo := filepath.Join(root, "repo")
			fixture := fixturegit.Isolated(t, home)
			fixture.Run(root, fixturegit.InitWorkTree(repo, "main")...)
			noAutoMaintenance(fixture, "git", repo)
			if err := os.WriteFile(filepath.Join(repo, "README.md"), []byte("the runner answers at "+leakguardtest.RulesHost+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			fixture.Run(repo, "git", "add", "-A")
			fixture.Run(repo, "git", "commit", "--quiet", "-m", "the first commit")
			head := fixture.Run(repo, "git", "rev-parse", "HEAD")
			if len(setting.config) > 0 {
				fixture.Run(repo, append([]string{"git", "config"}, setting.config...)...)
			}
			guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public, setting.env...)
			// The destination is empty and the push creates its first ref.
			err := guard.Push(bound(t), PushRequest{
				Dir:     repo,
				Remote:  "origin",
				URL:     destinationAt(t, fixture, repo),
				Updates: []Update{{LocalRef: "refs/heads/main", LocalSHA: head, RemoteRef: "refs/heads/main", RemoteSHA: noSHA}},
			})
			reports(t, refusal(t, err).Lines, "README.md: "+leakguardtest.RulesHostClass)
		})
	}
}

// What a merge's own resolution writes is read. A merge's diff-tree against its first parent is
// empty unless the shape is asked for, so a line that stands in neither parent — the text a
// person wrote while resolving, which is text no other commit of the push carries — would reach
// the destination unread. The merge here is clean and its resolution adds a file of its own,
// which is the "evil merge" every rebase-free branch can hold.
//
// It is read whatever encoding the push sets for git show's output (outputEncodings).
func TestAMergesOwnResolutionIsRead(t *testing.T) {
	for _, setting := range outputEncodings {
		t.Run(setting.name, func(t *testing.T) {
			home, root := t.TempDir(), t.TempDir()
			repo := filepath.Join(root, "repo")
			fixture := fixturegit.Isolated(t, home)
			fixture.Run(root, fixturegit.InitWorkTree(repo, "main")...)
			noAutoMaintenance(fixture, "git", repo)
			write := func(name, content string) {
				t.Helper()
				if err := os.WriteFile(filepath.Join(repo, name), []byte(content), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			commit := func(message string) string {
				t.Helper()
				fixture.Run(repo, "git", "add", "-A")
				fixture.Run(repo, "git", "commit", "--quiet", "-m", message)
				return fixture.Run(repo, "git", "rev-parse", "HEAD")
			}
			write("README.md", "one\n")
			base := commit("the commit the destination holds")
			fixture.Run(repo, "git", "checkout", "--quiet", "-b", "side")
			write("side.md", "a line of the side branch\n")
			commit("the side commit")
			fixture.Run(repo, "git", "checkout", "--quiet", "main")
			write("main.md", "a line of the main branch\n")
			commit("the main commit")
			// The merge itself is clean; what the resolution adds is this file, which stands in
			// neither parent and is the whole of what the merge commit publishes of its own.
			fixture.Run(repo, "git", "merge", "--quiet", "--no-ff", "--no-commit", "side")
			write("resolution.md", "the runner answers at "+leakguardtest.RulesHost+"\n")
			head := commit("the merge")
			if parents := fixture.Run(repo, "git", "rev-list", "--parents", "-n", "1", head); len(strings.Fields(parents)) != 3 {
				t.Fatalf("the fixture's head is %q, want a commit of two parents", parents)
			}
			if len(setting.config) > 0 {
				fixture.Run(repo, append([]string{"git", "config"}, setting.config...)...)
			}
			guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public, setting.env...)
			err := guard.Push(bound(t), PushRequest{
				Dir:     repo,
				Remote:  "origin",
				URL:     destinationAt(t, fixture, repo, base+":refs/heads/main"),
				Updates: []Update{{LocalRef: "refs/heads/main", LocalSHA: head, RemoteRef: "refs/heads/main", RemoteSHA: base}},
			})
			reports(t, refusal(t, err).Lines, "resolution.md: "+leakguardtest.RulesHostClass)
		})
	}
}

// outputEncodings are the encoding settings a push is read under. A `git -c` on the push reaches
// the pre-push hook as GIT_CONFIG_PARAMETERS (env; measured with git 2.47.3).
var outputEncodings = []struct {
	name   string
	config []string
	env    []string
}{
	{name: "no setting"},
	{name: "the repository's configuration sets i18n.logOutputEncoding to UTF-16", config: []string{"i18n.logOutputEncoding", "UTF-16"}},
	{name: "a git -c on the push sets i18n.logOutputEncoding to UTF-16", env: []string{"GIT_CONFIG_PARAMETERS='i18n.logOutputEncoding'='UTF-16'"}},
	{name: "the repository's configuration sets i18n.commitEncoding to UTF-16 after the commit", config: []string{"i18n.commitEncoding", "UTF-16"}},
}

// A forward merge, the default branch merged onto an older tip of a branch the destination
// holds, reads no commit the destination already holds. The default branch's commit adds a
// line the rules refuse, but the destination advertises main. A commit that adds the same line
// on top of the merge is not held there, so it is read and refused.
func TestAForwardMergeReadsNoCommitTheDestinationHolds(t *testing.T) {
	home, root := t.TempDir(), t.TempDir()
	remote, repo := filepath.Join(root, "remote.git"), filepath.Join(root, "repo")
	fixture := fixturegit.Isolated(t, home)
	fixture.Run(root, fixturegit.InitBare(remote, "main")...)
	fixture.Run(root, fixturegit.InitWorkTree(repo, "main")...)
	noAutoMaintenance(fixture, "git", remote, repo)
	write := func(name, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(repo, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	commit := func(message string) string {
		t.Helper()
		fixture.Run(repo, "git", "add", "-A")
		fixture.Run(repo, "git", "commit", "--quiet", "-m", message)
		return fixture.Run(repo, "git", "rev-parse", "HEAD")
	}
	write("README.md", "one\n")
	commit("the first commit")
	fixture.Run(repo, "git", "checkout", "--quiet", "-b", "work")
	write("work.md", "a line of the branch\n")
	tip := commit("the branch's own commit")
	fixture.Run(repo, "git", "checkout", "--quiet", "main")
	write("main.md", "the runner answers at "+leakguardtest.RulesHost+"\n")
	commit("a commit of the default branch")
	// The destination advertises the old tip of work and the default branch.
	fixture.Run(repo, "git", "push", "--quiet", remote, "main", "work")
	fixture.Run(repo, "git", "checkout", "--quiet", "work")
	fixture.Run(repo, "git", "merge", "--quiet", "--no-ff", "-m", "merge main into work", "main")
	merge := fixture.Run(repo, "git", "rev-parse", "HEAD")
	if parents := fixture.Run(repo, "git", "rev-list", "--parents", "-n", "1", merge); len(strings.Fields(parents)) != 3 {
		t.Fatalf("the fixture's merge is %q, want a commit of two parents", parents)
	}
	write("copy.md", "the runner answers at "+leakguardtest.RulesHost+"\n")
	onTop := commit("a commit the destination does not hold")

	for _, tc := range []struct {
		name string
		head string
		// want is the report, "<record>: <class>" a line, and nil where the push passes.
		want []string
	}{
		{name: "the merge alone", head: merge},
		{
			name: "a commit of the same line on top of the merge",
			head: onTop,
			want: []string{"copy.md: " + leakguardtest.RulesHostClass},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public)
			err := guard.Push(bound(t), PushRequest{
				Dir:     repo,
				Remote:  "origin",
				URL:     remote,
				Updates: []Update{{LocalRef: "refs/heads/work", LocalSHA: tc.head, RemoteRef: "refs/heads/work", RemoteSHA: tip}},
			})
			if tc.want == nil {
				if err != nil {
					t.Fatalf("the push of the merge alone: %v", err)
				}
				return
			}
			reports(t, refusal(t, err).Lines, tc.want...)
		})
	}
}

// readCommits are the commits a push reads, each as a report names it (short), in the order it
// reads them: one per commit's author record, which every commit read has exactly one of.
func readCommits(t *testing.T, guard *Guard, req PushRequest) []string {
	t.Helper()
	var commits []string
	ctx := bound(t)
	not, objects, err := guard.advertised(ctx, req.Dir, req.URL)
	if err != nil {
		t.Fatalf("the destination's refs: %v", err)
	}
	err = guard.pushRecords(ctx, req, not, objects, parentHistory{}, func(record Record) error {
		if commit, ok := strings.CutSuffix(record.Label, " author"); ok {
			commits = append(commits, strings.TrimPrefix(commit, "commit "))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("the push's records: %v", err)
	}
	return commits
}

// The guard reads what a push's destination holds from the destination (Guard.advertised) and
// lists no ref of the clone it pushes from. A pod's clone holds a loose ref under refs/jj/keep for
// each commit jj wrote, thousands of small files on a slow mount. The clone here holds 500 such
// refs; refs under refs/remotes/origin/, a symref HEAD among them; and, under other, a remote of
// another repository, a commit the pushed tip reaches that the destination does not hold, so a
// read of the clone's remote-tracking refs reads other commits than a read of the destination's
// tips. The destination holds main and work. Each row is a push the guard reads: to origin by
// name, of a ref the destination has at a commit the clone holds and of a ref the push creates;
// and to the destination's URL, as git hands it for a push to a URL.
//
// Every git the guard starts is a stand-in first on its PATH (recordingGit) that records its
// arguments and its standard input and then runs the real git, and GIT_TRACE_REFS logs each ref
// iteration that git makes, the destination's own included. Across the rows the subcommands are
// exactly the guard's reads of a push, so a git a later change adds fails this test until someone
// reads it and adds it. No git holds --remotes, --all, --branches, --glob or a name under refs/jj
// (listsRefs), and no iteration reaches a ref the destination does not hold. The destination is
// read with one ls-remote for the push. rev-list reads on its standard input the pushed tip and,
// each as ^ and a full commit id, the commits the destination holds: its tips, and its commit at
// the ref where the clone holds it. The commits read are, in order, those that
// `git rev-list <tip> --not [<destination's commit>] <destination's tips>` answers: git's own walk
// of the commits the destination does not hold. The rows read through readCommits, which runs no
// shared check.
func TestPushListsNoRefOfTheClone(t *testing.T) {
	git := realGit(t)
	home, root := t.TempDir(), t.TempDir()
	repo, destination := filepath.Join(root, "repo"), filepath.Join(root, "destination.git")
	fixture := fixturegit.Isolated(t, home)
	fixture.Run(root, fixturegit.InitWorkTree(repo, "main")...)
	fixture.Run(root, fixturegit.InitBare(destination, "main")...)
	write := func(t *testing.T, name, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(repo, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	commit := func(t *testing.T, message string) string {
		t.Helper()
		fixture.Run(repo, "git", "add", "-A")
		fixture.Run(repo, "git", "commit", "--quiet", "-m", message)
		return fixture.Run(repo, "git", "rev-parse", "HEAD")
	}
	const another = "https://github.com/invented-org/another-repo.git"
	write(t, "README.md", "one\n")
	first := commit(t, "the first main commit")
	write(t, "README.md", "one\ntwo\n")
	mainTip := commit(t, "a later main commit")
	fixture.Run(repo, "git", "checkout", "--quiet", "-b", "work")
	write(t, "work.md", "a line the destination holds\n")
	dest := commit(t, "the commit the destination holds at work")
	// The destination is seeded by its path, so the push writes no remote-tracking ref.
	fixture.Run(repo, "git", "push", "--quiet", destination, "main", "work")
	fixture.Run(repo, "git", "remote", "add", "origin", destination)
	fixture.Run(repo, "git", "remote", "add", "other", another)
	fixture.Run(repo, "git", "update-ref", "refs/remotes/origin/main", mainTip)
	fixture.Run(repo, "git", "update-ref", "refs/remotes/origin/old", first)
	fixture.Run(repo, "git", "symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/main")
	write(t, "side.md", "a line of another repository\n")
	side := commit(t, "a commit of another repository")
	fixture.Run(repo, "git", "update-ref", "refs/remotes/other/side", side)
	write(t, "own.md", "a line of the push's own\n")
	own := commit(t, "the push's own commit")
	// tips are the commits the destination advertises, and destinationRefs the refs it holds.
	tips := []string{mainTip, dest}
	destinationRefs := []string{"HEAD", "refs/heads/main", "refs/heads/work"}
	// The keep refs, as jj leaves them: loose files, which `git update-ref --stdin` writes, at the
	// commits of the repository.
	var keep strings.Builder
	commits := []string{first, mainTip, dest, side, own}
	for i := range 500 {
		keep.WriteString("create refs/jj/keep/" + strconv.Itoa(i) + " " + commits[i%len(commits)] + "\n")
	}
	update := exec.Command("git", "update-ref", "--stdin")
	update.Dir, update.Env, update.Stdin = repo, fixture.Env, strings.NewReader(keep.String())
	if out, err := update.CombinedOutput(); err != nil {
		t.Fatalf("git update-ref --stdin of the keep refs: %v\n%s", err, out)
	}
	if loose, err := os.ReadDir(filepath.Join(repo, ".git", "refs", "jj", "keep")); err != nil || len(loose) != 500 {
		t.Fatalf("refs/jj/keep holds %d loose refs (%v), want 500", len(loose), err)
	}

	subcommands := map[string]bool{}
	for _, tc := range []struct {
		name string
		// remote is what git hands the hook in the remote's place: a remote's name, or for a push
		// to a URL, that URL.
		remote string
		// remoteSHA is the destination's commit at the pushed ref, noSHA for a ref the push
		// creates.
		remoteSHA string
	}{
		{name: "origin by name, at a ref the destination has", remote: "origin", remoteSHA: dest},
		{name: "origin by name, a ref the push creates", remote: "origin", remoteSHA: noSHA},
		{name: "the destination's URL, as git hands it for a push to a URL", remote: destination, remoteSHA: noSHA},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bin, logs := t.TempDir(), t.TempDir()
			calls, trace := filepath.Join(logs, "calls"), filepath.Join(logs, "refs.trace")
			recordingGit(t, bin, git, calls)
			guard := New(Options{Env: append(fixtureenv.Isolated(t.TempDir()), pathWith(bin), "GIT_TRACE_REFS="+trace)})
			read := readCommits(t, guard, PushRequest{
				Dir:     repo,
				Remote:  tc.remote,
				URL:     destination,
				Updates: []Update{{LocalRef: "refs/heads/work", LocalSHA: own, RemoteRef: "refs/heads/work", RemoteSHA: tc.remoteSHA}},
			})

			// git's own walk of the commits the destination does not hold, run by the test in the
			// same repository; and the same walk of the clone's remote-tracking refs, which the
			// fixture makes answer other commits.
			walk := []string{"git", "rev-list", "--reverse", "--parents", own, "--not"}
			held := map[string]bool{}
			if tc.remoteSHA != noSHA {
				walk = append(walk, tc.remoteSHA)
				held[tc.remoteSHA] = true
			}
			tracked := append(slices.Clip(walk), "--remotes")
			walk = append(walk, tips...)
			for _, tip := range tips {
				held[tip] = true
			}
			want := walked(t, fixture.Out(repo, walk...))
			if !slices.Equal(read, want) {
				t.Errorf("the push reads %q, want %q, which `%s` answers", read, want, strings.Join(walk, " "))
			}
			if every := walked(t, fixture.Out(repo, tracked...)); slices.Equal(every, want) {
				t.Fatalf("a read of the clone's remote-tracking refs answers %q too: the fixture does not tell the destination's tips from the clone's refs", every)
			}

			listings, walks := 0, 0
			for _, call := range gitCalls(t, calls) {
				if len(call.args) <= len(gitPins) || !slices.Equal(call.args[:len(gitPins)], gitPins) {
					t.Errorf("git %q ran without the guard's pins in front of its subcommand", call.args)
					continue
				}
				sub, args := subcommandOf(call.args[len(gitPins):])
				subcommands[sub] = true
				if arg := listsRefs(args); arg != "" {
					t.Errorf("git %s holds %q, which lists refs of the repository it runs in: %q", sub, arg, args)
				}
				switch sub {
				case "ls-remote":
					listings++
					if !slices.Contains(args, destination) {
						t.Errorf("git ls-remote %q does not name the destination %s", args, destination)
					}
				case "rev-list":
					walks++
					if !slices.Contains(args, "--stdin") {
						t.Errorf("git rev-list %q holds no --stdin: the commits the destination holds are not read on its standard input", args)
					}
					given, pushed := map[string]bool{}, 0
					for line := range strings.Lines(call.stdin) {
						id, excluded := strings.CutPrefix(strings.TrimSuffix(line, "\n"), "^")
						if len(id) != len(own) || strings.Trim(id, "0123456789abcdef") != "" {
							t.Errorf("git rev-list read the line %q on its standard input, want a full commit id, after ^ for a commit the destination holds", line)
							continue
						}
						if !excluded {
							if id != own {
								t.Errorf("git rev-list read %s on its standard input as a commit to walk, want only the pushed tip %s", id, own)
							}
							pushed++
							continue
						}
						given[id] = true
					}
					if pushed != 1 {
						t.Errorf("git rev-list read the pushed tip %d times on its standard input, want once", pushed)
					}
					if got, want := slices.Sorted(maps.Keys(given)), slices.Sorted(maps.Keys(held)); !slices.Equal(got, want) {
						t.Errorf("git rev-list read %q after ^ on its standard input, want the destination's tips and its commit at the ref where the clone holds it, %q", got, want)
					}
				}
			}
			if listings != 1 {
				t.Errorf("the guard ran %d ls-remote, want one read of the destination for the push", listings)
			}
			if walks != 1 {
				t.Errorf("the guard ran %d rev-list, want one for the push's one update", walks)
			}

			reached := refsReached(t, trace)
			for _, ref := range reached {
				if !slices.Contains(destinationRefs, ref) {
					t.Errorf("a git's ref iteration reached %s, which the destination does not hold", ref)
				}
			}
			if !slices.Contains(reached, "refs/heads/work") {
				t.Errorf("GIT_TRACE_REFS logged no iteration that reached the destination's refs/heads/work: the trace did not reach the guard's read of the destination")
			}
		})
	}
	want := []string{"cat-file", "diff-tree", "ls-remote", "rev-list", "show"}
	if got := slices.Sorted(maps.Keys(subcommands)); !slices.Equal(got, want) {
		t.Errorf("the guard ran git %q, want %q: read what a new git reads of the repository's refs before it joins the list", got, want)
	}
}

// subcommandOf is the subcommand of a recorded git's arguments after the guard's pins, and the
// arguments after it: the -c settings in front of it, as the read of the destination carries the
// pod's credential (heldReadCredential), are skipped.
func subcommandOf(args []string) (string, []string) {
	for len(args) >= 2 && args[0] == "-c" {
		args = args[2:]
	}
	if len(args) == 0 {
		return "", nil
	}
	return args[0], args[1:]
}

// walked are the commits `git rev-list --parents` printed in out, each as a report names it
// (short), in its order: the first field of each line, which the commit's parents follow.
func walked(t *testing.T, out string) []string {
	t.Helper()
	commits := []string{}
	for line := range strings.Lines(out) {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			t.Fatalf("git rev-list printed an empty line in %q", out)
		}
		commits = append(commits, short(fields[0]))
	}
	return commits
}

// listsRefs is the argument among args, a recorded git's arguments after its subcommand, that
// lists refs of the repository it runs in, and empty where none does: a pseudo-option of a
// revision walk, which reads every ref of the repository to keep those it matches, or a name
// under refs/jj.
func listsRefs(args []string) string {
	for _, arg := range args {
		name, _, _ := strings.Cut(arg, "=")
		if strings.Contains(arg, "refs/jj") || slices.Contains([]string{"--remotes", "--all", "--branches", "--glob"}, name) {
			return arg
		}
	}
	return ""
}

// gitCall is one git a recording stand-in (recordingGit) was started as: its arguments, the
// program's name not among them, and what it read on its standard input.
type gitCall struct {
	args  []string
	stdin string
}

// recordingGit writes into dir a git that runs real with the arguments it was started with,
// handing real its standard input as real reads it, and once real has exited appends to log those
// arguments and the input real was handed: a stand-in a test puts first on a guard's PATH to read
// every git the guard starts (gitCalls). The input goes through tee rather than being read whole
// first, because a git that answers each line before it reads the next, as cat-file --batch does,
// would otherwise wait for an end of input its caller sends only after the answers. A record is
// the count of the arguments, the arguments and the length of the input, each ended by a zero
// byte, and then the input, so arguments and an input of any bytes read back as they were; it is
// built in a file of its own and appended by one write, so two gits that run at once each leave a
// whole record. The stand-in exits with real's status.
func recordingGit(t *testing.T, dir, real, log string) {
	t.Helper()
	writeProgram(t, dir, "git", "in="+shQuote(log+".")+`$$
tee -- "$in" | `+shQuote(real)+` "$@"
status=$?
{ printf '%s\0' "$#" "$@" && printf '%s\0' "$(wc -c <"$in")" && cat "$in"; } >"$in.record" || exit 125
cat "$in.record" >>`+shQuote(log)+` && rm -f -- "$in" "$in.record" || exit 125
exit "$status"
`)
}

// gitCalls are the gits recorded in log (recordingGit), in the order they ended.
func gitCalls(t *testing.T, log string) []gitCall {
	t.Helper()
	data, err := os.ReadFile(log)
	if err != nil {
		t.Fatalf("the recording git's log: %v", err)
	}
	field := func() string {
		t.Helper()
		end := bytes.IndexByte(data, 0)
		if end < 0 {
			t.Fatalf("the recording git's log ends inside a record: %q", data)
		}
		value := string(data[:end])
		data = data[end+1:]
		return value
	}
	var calls []gitCall
	for len(data) > 0 {
		count, err := strconv.Atoi(field())
		if err != nil {
			t.Fatalf("the recording git's log holds no argument count: %v", err)
		}
		call := gitCall{args: make([]string, count)}
		for i := range call.args {
			call.args[i] = field()
		}
		size, err := strconv.Atoi(strings.TrimSpace(field()))
		if err != nil || size > len(data) {
			t.Fatalf("the recording git's log holds no input length for %q, or a longer one than is left (%d bytes): %v", call.args, len(data), err)
		}
		call.stdin, data = string(data[:size]), data[size:]
		calls = append(calls, call)
	}
	return calls
}

// refsReached are the refs the ref iterations of the GIT_TRACE_REFS log at path reached
// (`iterator_advance: <ref> (0)`), as git 2.47.3's refs/debug.c writes them after its trace
// prefix of the time and the source line.
func refsReached(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("the GIT_TRACE_REFS log: %v", err)
	}
	var reached []string
	for line := range strings.Lines(string(data)) {
		if _, rest, ok := strings.Cut(line, "iterator_advance: "); ok && !strings.HasPrefix(rest, "(") {
			ref, _, _ := strings.Cut(rest, " (")
			reached = append(reached, ref)
		}
	}
	return reached
}

// A push from a shallow repository whose commits run down to a commit with no parent there is
// refused at once, naming that commit and the fetch that ends the boundary, rather than read. A
// shallow commit's parents are not in the clone, so the walk from the advertised tip stops at
// it. The repository here is a clone of the destination's main two commits deep. It merges a
// base branch fetched three deep from the seed, which reaches main's commits beneath origin/main's
// boundary through the base's fork point. The destination advertises main, not base. That fork
// point has an author a rule refuses. A branch based on origin/main alone reads only its own
// commit and passes. After `git fetch --unshallow origin`, the merge's push reads only the base
// commits, the merge and its own commit, and passes.
//
// The refusal names the configured remote or, for a push by URL, the destination URL with its
// userinfo redacted. The test checks the underlying error before report redaction.
func TestAPushPastAShallowBoundaryIsRefusedNamingTheFetch(t *testing.T) {
	home, root := t.TempDir(), t.TempDir()
	remote, seed, clone := filepath.Join(root, "remote.git"), filepath.Join(root, "seed"), filepath.Join(root, "clone")
	fixture := fixturegit.Isolated(t, home)
	fixture.Run(root, fixturegit.InitBare(remote, "main")...)
	fixture.Run(root, fixturegit.InitWorkTree(seed, "main")...)
	noAutoMaintenance(fixture, "git", remote, seed)
	write := func(t *testing.T, repo, name, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(repo, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	commit := func(t *testing.T, repo, message string, env ...string) string {
		t.Helper()
		fixture.Run(repo, "git", "add", "-A")
		fixture.With(env...).Run(repo, "git", "commit", "--quiet", "-m", message)
		return fixture.Run(repo, "git", "rev-parse", "HEAD")
	}
	// The seed's main is m1 to m7. Its base forks from m3 and merges m7 back in.
	write(t, seed, "main.md", "1\n")
	commit(t, seed, "m1")
	write(t, seed, "main.md", "1\n2\n")
	commit(t, seed, "m2")
	write(t, seed, "main.md", "1\n2\n3\n")
	fork := commit(t, seed, "m3", "GIT_AUTHOR_EMAIL=builder@"+leakguardtest.RulesHost)
	fixture.Run(seed, "git", "checkout", "--quiet", "-b", "base")
	write(t, seed, "base.md", "a line of the base branch\n")
	b1 := commit(t, seed, "b1")
	fixture.Run(seed, "git", "checkout", "--quiet", "main")
	for i := 4; i <= 7; i++ {
		write(t, seed, "main.md", strings.Repeat("x\n", i))
		commit(t, seed, "m"+strconv.Itoa(i))
	}
	fixture.Run(seed, "git", "checkout", "--quiet", "base")
	fixture.Run(seed, "git", "merge", "--quiet", "--no-ff", "-m", "b2 merges main", "main")
	b2 := fixture.Run(seed, "git", "rev-parse", "HEAD")
	fixture.Run(seed, "git", "push", "--quiet", remote, "main")

	// The clone holds main two deep, and the base three deep at FETCH_HEAD, on no tracking ref, as
	// a fetch of one branch of a clone of another leaves it. Three deep from b2 is m3 on the
	// base's side and m6 on main's: both are shallow commits, and m4 and m5 are not here.
	fixture.Run(root, "git", "clone", "--quiet", "--depth=2", "--branch=main", "file://"+remote, clone)
	noAutoMaintenance(fixture, "git", clone)
	fixture.Run(clone, "git", "fetch", "--quiet", "--depth=3", "file://"+seed, "base")
	if shallow := fixture.Run(clone, "git", "rev-parse", "--is-shallow-repository"); shallow != "true" {
		t.Fatalf("the clone's --is-shallow-repository is %q, want true", shallow)
	}
	fixture.Run(clone, "git", "checkout", "--quiet", "-b", "plain", "origin/main")
	write(t, clone, "plain.md", "a line of the plain branch\n")
	plain := commit(t, clone, "the plain branch's own commit")
	fixture.Run(clone, "git", "checkout", "--quiet", "-b", "work", "origin/main")
	fixture.Run(clone, "git", "merge", "--quiet", "--no-ff", "-m", "work merges base", "FETCH_HEAD")
	merge := fixture.Run(clone, "git", "rev-parse", "HEAD")
	write(t, clone, "work.md", "a line of the branch's own\n")
	own := commit(t, clone, "the branch's own commit")

	request := func(ref, head string) PushRequest {
		return PushRequest{
			Dir:     clone,
			Remote:  "origin",
			URL:     "file://" + remote,
			Updates: []Update{{LocalRef: ref, LocalSHA: head, RemoteRef: ref, RemoteSHA: noSHA}},
		}
	}
	guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public)
	if read, want := readCommits(t, guard, request("refs/heads/plain", plain)), []string{short(plain)}; !slices.Equal(read, want) {
		t.Errorf("the plain branch's push reads %q, want only its own commit, %q", read, want)
	}
	if err := guard.Push(bound(t), request("refs/heads/plain", plain)); err != nil {
		t.Errorf("the plain branch's push from a shallow clone: %v", err)
	}

	// Redirect only the stand-in's advertisement to the local destination.
	git := shQuote(fixturegit.CompiledGit(t))
	tokenGuard := gitFirst(t, `case " $* " in
*" ls-remote "*) exec `+git+` ls-remote --heads --tags -- `+shQuote(remote)+` ;;
esac
exec `+git+` "$@"
`)
	userinfo := "x-access-token:invented-token"
	withToken := "https://" + userinfo + "@github.com/" + theRepo + ".git"
	for _, tc := range []struct {
		name, remote, url, fetch string
		guard                    *Guard
	}{
		{name: "a push to origin", remote: "origin", url: "file://" + remote, fetch: "origin", guard: guard},
		{name: "a push to a URL with a token in its userinfo", remote: withToken, url: withToken, fetch: "https://" + redact.URLWithCredentials + "/" + theRepo + ".git", guard: tokenGuard},
	} {
		req := request("refs/heads/work", own)
		req.Remote, req.URL = tc.remote, tc.url
		said := setupFailure(t, tc.guard.Push(bound(t), req)).Err.Error()
		if !strings.Contains(said, short(fork)) || !strings.Contains(said, "shallow") {
			t.Errorf("%s: the failure %q does not name shallow commit %s", tc.name, said, short(fork))
		}
		if want := "`git fetch --unshallow " + tc.fetch + "`"; !strings.Contains(said, want) {
			t.Errorf("%s: the failure %q does not say %q", tc.name, said, want)
		}
		if strings.Contains(said, userinfo) {
			t.Errorf("%s: the failure %q holds the URL's userinfo", tc.name, said)
		}
	}

	fixture.Run(clone, "git", "fetch", "--quiet", "--unshallow", "origin")
	read := readCommits(t, guard, request("refs/heads/work", own))
	want := []string{short(b1), short(b2), short(merge), short(own)}
	slices.Sort(read)
	slices.Sort(want)
	if !slices.Equal(read, want) {
		t.Errorf("after the unshallow, the push reads %q, want the base's commits, the merge and its own, %q", read, want)
	}
	if err := guard.Push(bound(t), request("refs/heads/work", own)); err != nil {
		t.Errorf("the push after the unshallow: %v", err)
	}
}

// noAutoMaintenance turns git's automatic maintenance off in each of repos, a fixture's
// repositories, by its own configuration: gc.auto=0 and maintenance.auto=false, the pair
// internal/workspace's isolation_test.go (TestProvisionStartsNoGitMaintenance) pins for a
// provision's gits. Every git repository a fixture of this package makes, by init or clone, is
// pinned right after it is made, before anything runs in it or is pushed into it: under git 2.47 a
// commit, a merge or a fetch in a repository, and a push into one, each start `git maintenance run
// --auto --detach`, which outlives the command and makes and removes objects/maintenance.lock
// behind it, so a test that walks the repository's objects (cloneState) can list the lock and then
// find it gone, and the removal of the test's TempDir can meet it. A jj repository's own store is
// not pinned: jj writes its commits without git, and a push out of a repository starts no
// maintenance in it (measured with git 2.47.3 and jj 0.46.0); the bare remote a jj push lands in is
// pinned like any other.
func noAutoMaintenance(fixture fixturegit.Runner, git string, repos ...string) {
	fixture.TB.Helper()
	for _, repo := range repos {
		fixture.Run(repo, git, "config", "gc.auto", "0")
		fixture.Run(repo, git, "config", "maintenance.auto", "false")
	}
}

// commitFiles writes files into repo's working tree, each path to its content, a directory a path
// names made where it is not there, commits the working tree with message, and answers the commit.
func commitFiles(t *testing.T, fixture fixturegit.Runner, repo string, files map[string]string, message string) string {
	t.Helper()
	for name, content := range files {
		path := filepath.Join(repo, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	fixture.Run(repo, "git", "add", "-A")
	fixture.Run(repo, "git", "commit", "--quiet", "-m", message)
	return fixture.Run(repo, "git", "rev-parse", "HEAD")
}

// ParseUpdates reads git's own pre-push lines, which is how a `legion leak-check` standing in for
// a pre-push hook reads what the push would move, and refuses a line of another shape rather than
// guessing at it.
func TestParseUpdates(t *testing.T) {
	lines := "refs/heads/main abc refs/heads/main def\n\nrefs/heads/work 123 refs/heads/work " + noSHA + "\n"
	updates, err := ParseUpdates(strings.NewReader(lines))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	want := []Update{
		{LocalRef: "refs/heads/main", LocalSHA: "abc", RemoteRef: "refs/heads/main", RemoteSHA: "def"},
		{LocalRef: "refs/heads/work", LocalSHA: "123", RemoteRef: "refs/heads/work", RemoteSHA: noSHA},
	}
	if !slices.Equal(updates, want) {
		t.Errorf("read %v, want %v", updates, want)
	}
	if updates[0].Line() != "refs/heads/main abc refs/heads/main def" {
		t.Errorf("the line is %q", updates[0].Line())
	}
	if _, err := ParseUpdates(strings.NewReader("refs/heads/main abc\n")); err == nil {
		t.Error("a line of three fields was read as a pre-push line")
	}
}

// A git read of a push's records that fails quotes what git wrote on its standard error, never its
// standard output, which is the push's own content: a stand-in git that writes a megabyte of a
// diff's added lines to its standard output and its reason to its standard error is refused with
// the reason alone. A standard error past gitErrorBytes is cut to its end, which holds git's
// `fatal:` line, after the count of the bytes left out. Each stand-in is the one git first on PATH.
func TestAFailedGitReadQuotesItsCappedStandardErrorAlone(t *testing.T) {
	failingGit := func(t *testing.T, script string) *Guard {
		t.Helper()
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "git"), []byte("#!/bin/sh\n"+script+"\nexit 1\n"), 0o700); err != nil {
			t.Fatal(err)
		}
		return New(Options{Env: append(fixtureenv.Isolated(t.TempDir()), "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"))})
	}
	const content = "+the pushed line"
	t.Run("a megabyte of the push's content on standard output", func(t *testing.T) {
		guard := failingGit(t, "yes '"+content+"' | head -c 1048576\necho 'fatal: bad object HEAD' >&2")
		_, err := guard.git(bound(t), t.TempDir(), "diff-tree", "HEAD")
		if want := "git diff-tree exited 1: fatal: bad object HEAD"; err == nil || err.Error() != want {
			t.Errorf("git = %.200v, want %q", err, want)
		}
	})
	t.Run("a standard error past the cap, its reason last", func(t *testing.T) {
		const reason = "fatal: unable to read tree"
		guard := failingGit(t, "yes 'warning: refname is ambiguous' | head -n 4000 >&2\necho '"+reason+"' >&2")
		_, err := guard.git(bound(t), t.TempDir(), "diff-tree", "HEAD")
		if err == nil {
			t.Fatal("git = nil, want its failure")
		}
		said := strings.TrimPrefix(err.Error(), "git diff-tree exited 1: ")
		count, kept, found := strings.Cut(said, " bytes left out) …")
		if !found || !strings.HasPrefix(count, "(") || len(kept) > gitErrorBytes || !strings.HasSuffix(kept, "\n"+reason) {
			t.Errorf("git quoted %d bytes, from %q to %q, want the count of the bytes left out and at most the last %d bytes of its standard error, its reason included",
				len(said), said[:min(len(said), 40)], said[max(0, len(said)-40):], gitErrorBytes)
		}
	})
	// Two-byte characters then one byte put the cut on the second byte of a character.
	t.Run("a cut inside a character moves to the next one", func(t *testing.T) {
		said := gitSaid(strings.Repeat("é", gitErrorBytes) + "x")
		if want := "(4098 bytes left out) …" + strings.Repeat("é", gitErrorBytes/2-1) + "x"; said != want {
			t.Errorf("gitSaid = %d bytes ending %q, want %d bytes ending %q: whole characters after the count",
				len(said), said[max(0, len(said)-25):], len(want), want[len(want)-25:])
		}
	})
	// Bytes that start no character still leave gitErrorBytes of them quoted, never none.
	t.Run("a run that starts no character keeps the whole cap", func(t *testing.T) {
		said := gitSaid(strings.Repeat("\x80", gitErrorBytes+10))
		if want := "(10 bytes left out) …" + strings.Repeat("\x80", gitErrorBytes); said != want {
			t.Errorf("gitSaid = %d bytes, want %d: the count of 10 and the last %d bytes", len(said), len(want), gitErrorBytes)
		}
	})
}

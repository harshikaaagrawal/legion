package leakguard

import (
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/fixturegit"
	"github.com/sjawhar/legion/daemon/internal/leakguard/leakguardtest"
)

// An octopus merge is read from its files, as every merge is. Git's combined diff misreads a merge
// of 33 parents or more: from 33 parents a parent's mark lands on parent n-32, and at 64 a line
// only the merge adds is not written at all (git 2.47.3 writes it again at 65). The fork's release
// merges have 51, 73 and 95 parents (the tags v18.18.6-sami.20261117-013345,
// v18.18.6-sami.20261119-162325 and v18.18.6-sami.20261122-091943 of cybermonklabs/oh-my-pi). So
// a merge of 2, 33, 52, 64 and 65 parents is each read here, each count's fixture built once
// (octopusRepo). Each merge's shared file holds every parent's line, and one parent's line names a
// host: the destination holds every parent, so that line is text it already has, and the merge is
// the whole of what each push adds. Each case holds the whole report, the record, the class, the
// match, the line and its text, so a report of a parent's line in place of the merge's own does
// not pass. A line the resolution adds to the shared file stands at line n+2 of the merge's file:
// the shared file's first line, then the n parents' lines, then the resolution's. A file the merge
// adds is read as a path too, so a path rule and a word in its path refuse it.
func TestAnOctopusMergeIsReadFromItsFiles(t *testing.T) {
	const host, class = leakguardtest.RulesHost, leakguardtest.RulesHostClass
	const notes = "docs/" + leakguardtest.Word + "-notes.md"
	for _, parents := range []int{2, 33, 52, 64, 65} {
		t.Run("a merge of "+strconv.Itoa(parents)+" parents", func(t *testing.T) {
			named := "the runner of parent " + strconv.Itoa(min(17, parents)) + " answers at " + host
			repo, base, every, destination, octopus := octopusRepo(t, parents, named)
			for _, tc := range []struct {
				name string
				head string
				// want is the whole report, and nil where the push passes.
				want []string
			}{
				{
					name: "the resolution adds a line to the file every parent changes",
					head: octopus(every+"the resolution answers at "+host+"\n", nil),
					want: []string{leakguardtest.ReportLine("shared.md", class, host, parents+2, "the resolution answers at "+host)},
				},
				{
					name: "the host is one parent's line and the merge adds none",
					head: octopus(every, nil),
				},
				{
					name: "the resolution adds a file",
					head: octopus(every, map[string]string{"resolution.md": "the runner answers at " + host + "\n"}),
					want: []string{leakguardtest.ReportLine("resolution.md", class, host, 1, "the runner answers at "+host)},
				},
				{
					name: "the resolution adds a file whose path a rule refuses",
					head: octopus(every, map[string]string{notes: "a line of ordinary prose\n"}),
					want: []string{
						notes + ": " + leakguardtest.WordPathClass + ": matched the path",
						leakguardtest.ReportLine(notes, leakguardtest.WordClass, "/"+leakguardtest.Word+"-", 1, notes),
					},
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public)
					err := guard.Push(bound(t), mainPush(repo, base, tc.head, "origin", destination))
					wantReport(t, err, tc.want...)
				})
			}
		})
	}
}

// octopusRepo is the fixture of TestAnOctopusMergeIsReadFromItsFiles. Its base, which the
// destination holds at main, has one file, shared.md, which is "the shared file". On that base
// stand the merge's parents, as many as parents counts: parent i adds the line "a line of parent
// i" to shared.md, except parent min(17, parents), whose line is named. The destination is a bare
// repository the push is made to by its path (destinationAt). It holds every parent at a branch of
// its own, so a merge of them is the whole of what a push of it adds. octopusRepo answers the
// repository, the base, every, the destination's path and octopus. every is shared.md holding every
// parent's line in the parents' order, which each merge's shared file starts from. octopus writes a
// merge of every parent, in their order, whose shared.md is shared and which adds the files added,
// each path to its content, at paths no parent has, a directory a path names made where it is not
// there. It first removes each file the call before it added, so a merge adds its own call's files
// alone. It fails the test unless the merge has parents parents and a push of it adds the merge
// alone, so the test that made the fixture calls it, never a subtest of that test. Each commit but
// the base is written with commit-tree over the working tree's tree, so each file is the fixture's
// own and no merge strategy resolves the heads.
func octopusRepo(t *testing.T, parents int, named string) (repo, base, every, destination string, octopus func(shared string, added map[string]string) string) {
	t.Helper()
	home, root := t.TempDir(), t.TempDir()
	repo = filepath.Join(root, "repo")
	fixture := fixturegit.Isolated(t, home)
	fixture.Run(root, fixturegit.InitWorkTree(repo, "main")...)
	write := func(name, content string) {
		t.Helper()
		path := filepath.Join(repo, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// tree is the tree of the working tree as it stands, which a commit-tree is made over.
	tree := func() string {
		t.Helper()
		fixture.Run(repo, "git", "add", "-A")
		return fixture.Run(repo, "git", "write-tree")
	}
	const first = "the shared file\n"
	base = commitFiles(t, fixture, repo, map[string]string{"shared.md": first}, "the commit the destination holds")
	every = first
	merged := make([]string, 0, 2*parents)
	held := []string{base + ":refs/heads/main"}
	for i := 1; i <= parents; i++ {
		n := strconv.Itoa(i)
		line := "a line of parent " + n
		if i == min(17, parents) {
			line = named
		}
		write("shared.md", first+line+"\n")
		parent := fixture.Run(repo, "git", "commit-tree", tree(), "-p", base, "-m", "parent "+n)
		every += line + "\n"
		merged = append(merged, "-p", parent)
		held = append(held, parent+":refs/heads/parent-"+n)
	}
	destination = destinationAt(t, fixture, repo, held...)
	// previous is each path the call of octopus before this one added, which this one removes.
	var previous []string
	octopus = func(shared string, added map[string]string) string {
		t.Helper()
		write("shared.md", shared)
		for _, name := range previous {
			if err := os.RemoveAll(filepath.Join(repo, name)); err != nil {
				t.Fatal(err)
			}
		}
		previous = previous[:0]
		for name, content := range added {
			write(name, content)
			previous = append(previous, name)
		}
		head := fixture.Run(repo, append([]string{"git", "commit-tree", tree(), "-m", "the merge"}, merged...)...)
		if listed := fixture.Run(repo, "git", "rev-list", "--parents", "-n", "1", head); len(strings.Fields(listed)) != parents+1 {
			t.Fatalf("the fixture's merge is %q, want a commit of %d parents", listed, parents)
		}
		if adds := pushAdds(t, fixture, repo, head, destination); !slices.Equal(adds, []string{head}) {
			t.Fatalf("a push of the fixture's merge adds %q, want the merge %s alone", adds, head)
		}
		return head
	}
	return repo, base, every, destination, octopus
}

// A merge reads its files bounded, as a commit of one parent does
// (TestACommitsFileAboveTheBoundRefusesThePush). A text file above the bound refuses the push as a
// setup failure that names the file and its size, whether it is the merge's own or a parent's at a
// path the merge changes: a file passed over, or read in part, would pass its lines unread. A
// binary file adds no line, whatever its size, and a text file at the bound is read. A file whose
// first 8000 bytes hold no zero byte is text by its own content, so a -diff in .gitattributes
// leaves its lines read. A parent's file with a zero byte is binary or text as git's own diff
// decides. Where a diff attribute makes it text, it holds its lines, so a line the merge's file
// shares with it is the parent's and not the merge's own. With no diff attribute the same file is
// binary and holds no line, so that line is the merge's own. The bound here is 64 bytes.
func TestAMergesFileAboveTheBoundRefusesThePush(t *testing.T) {
	big := strings.Repeat("a line of ordinary prose\n", 4)
	const named = "the runner answers at " + leakguardtest.RulesHost + "\n"
	const line = "at " + leakguardtest.RulesHost
	atBound := line + strings.Repeat(" ", 63-len(line)) + "\n"
	const failed = "LEAK CHECK SETUP ERROR: the push to origin: what the push adds could not be read: "
	const over = "'s file big.md is 100 bytes, more than the 64 bytes a merge's file is read up to"
	for _, tc := range []struct {
		name string
		// held is written by the base, side by the side branch's commit, and added by the merge.
		held, side, added map[string]string
		// failure is the setup failure for the merge, nil where there is none.
		failure func(merge string) string
		// want is the report, and nil where the push passes or fails.
		want []string
	}{
		{
			name:    "the merge's own text file above the bound",
			added:   map[string]string{"big.md": big},
			failure: func(merge string) string { return failed + "merge " + short(merge) + over },
		},
		{
			name:    "a parent's text file above the bound, at a path the merge changes",
			side:    map[string]string{"big.md": big},
			added:   map[string]string{"big.md": "a line of the resolution\n"},
			failure: func(merge string) string { return failed + "a parent of merge " + short(merge) + over },
		},
		{
			name:  "a binary file above the bound",
			added: map[string]string{"big.bin": "\x00" + big + named},
		},
		{
			name:  "a text file at the bound",
			added: map[string]string{"edge.md": atBound},
			want:  []string{"edge.md: " + leakguardtest.RulesHostClass},
		},
		{
			name:  "a file with no zero byte that .gitattributes marks -diff",
			added: map[string]string{".gitattributes": "secret.md -diff\n", "secret.md": named},
			want:  []string{"secret.md: " + leakguardtest.RulesHostClass},
		},
		{
			// The merge's file is 57 bytes and the parent's 59, each within the bound.
			name:  "a parent's file with a zero byte that a diff attribute makes text",
			held:  map[string]string{".gitattributes": "notes.lock diff\n"},
			side:  map[string]string{"notes.lock": "\x00side\n" + named},
			added: map[string]string{"notes.lock": named + "own\n"},
		},
		{
			name:  "a parent's file with a zero byte and no diff attribute",
			side:  map[string]string{"notes.lock": "\x00side\n" + named},
			added: map[string]string{"notes.lock": named + "own\n"},
			want:  []string{"notes.lock: " + leakguardtest.RulesHostClass},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo, base, head, destination := mergePushOf(t, tc.held, tc.side, tc.added)
			guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public)
			guard.blobBound = 64
			err := guard.Push(bound(t), mainPush(repo, base, head, "origin", destination))
			if tc.failure != nil {
				if got, want := setupFailure(t, err).Error(), tc.failure(head); got != want {
					t.Errorf("the setup failure is %q, want %q", got, want)
				}
				return
			}
			wantReport(t, err, tc.want...)
		})
	}
}

// mergePushOf is a push of a merge of two parents, in the shape of TestAMergesOwnResolutionIsRead.
// The base writes README.md and the files held. The side branch's one commit, on the base, writes
// side.md and the files side, and main's one commit, on the base, writes main.md. The merge, head,
// merges side into main, cleanly, and then writes the files added, each path to its content, which
// are what the merge adds of its own. The destination holds the base at main and the side commit at
// side, so a push of head adds main's commit and the merge alone, and a file the side commit writes
// is read only as a parent's file of the merge. mergePushOf answers the repository, the base, the
// merge and the destination's path (destinationAt). It fails the test unless the merge has two
// parents and a push of it adds those two commits alone.
func mergePushOf(t *testing.T, held, side, added map[string]string) (repo, base, head, destination string) {
	t.Helper()
	home, root := t.TempDir(), t.TempDir()
	repo = filepath.Join(root, "repo")
	fixture := fixturegit.Isolated(t, home)
	fixture.Run(root, fixturegit.InitWorkTree(repo, "main")...)
	files := map[string]string{"README.md": "one\n"}
	maps.Copy(files, held)
	base = commitFiles(t, fixture, repo, files, "the commit the destination holds")
	fixture.Run(repo, "git", "checkout", "--quiet", "-b", "side")
	files = map[string]string{"side.md": "a line of the side branch\n"}
	maps.Copy(files, side)
	sideCommit := commitFiles(t, fixture, repo, files, "the side commit")
	fixture.Run(repo, "git", "checkout", "--quiet", "main")
	mainCommit := commitFiles(t, fixture, repo, map[string]string{"main.md": "a line of the main branch\n"}, "the main commit")
	fixture.Run(repo, "git", "merge", "--quiet", "--no-ff", "--no-commit", "side")
	head = commitFiles(t, fixture, repo, added, "the merge")
	if parents := fixture.Run(repo, "git", "rev-list", "--parents", "-n", "1", head); len(strings.Fields(parents)) != 3 {
		t.Fatalf("the fixture's head is %q, want a commit of two parents", parents)
	}
	destination = destinationAt(t, fixture, repo, base+":refs/heads/main", sideCommit+":refs/heads/side")
	if adds := pushAdds(t, fixture, repo, head, destination); !slices.Equal(adds, []string{head, mainCommit}) {
		t.Fatalf("a push of the fixture's merge adds %q, want the merge %s and main's commit %s alone", adds, head, mainCommit)
	}
	return repo, base, head, destination
}

// pushAdds is the commits a push of head to destination adds, as git rev-list lists them, a child
// before its parent: those head reaches and no branch or tag the destination advertises reaches,
// which are what the guard reads the destination to hold (Guard.destinationTips). ls-remote's
// answer is read as the guard reads it (advertisedIDs).
func pushAdds(t *testing.T, fixture fixturegit.Runner, repo, head, destination string) []string {
	t.Helper()
	advertised, _ := advertisedIDs(fixture.Run(repo, "git", "ls-remote", "--heads", "--tags", destination))
	argv := append([]string{"git", "rev-list", head, "--not"}, advertised...)
	return strings.Fields(fixture.Run(repo, argv...))
}

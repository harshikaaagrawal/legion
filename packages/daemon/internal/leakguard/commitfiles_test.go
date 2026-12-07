package leakguard

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/fixturegit"
	"github.com/sjawhar/legion/daemon/internal/leakguard/leakguardtest"
)

// pushOf is a repository whose base the destination holds on its main, the base writing the
// files held, and head, the commit the push adds, on that base, which makes edit's change to the
// working tree, where edit is not nil, and then writes the files added, each path to its content.
// head has the one parent, base: a merge's fixtures are mergefiles_test.go's (mergePushOf,
// octopusRepo). It answers too the URL the push is made to, the destination's path
// (destinationAt).
func pushOf(t *testing.T, held, added map[string]string, edit func(t *testing.T, repo string)) (repo, base, head, destination string) {
	t.Helper()
	home, root := t.TempDir(), t.TempDir()
	repo = filepath.Join(root, "repo")
	fixture := fixturegit.Isolated(t, home)
	fixture.Run(root, fixturegit.InitWorkTree(repo, "main")...)
	noAutoMaintenance(fixture, "git", repo)
	files := map[string]string{"README.md": "one\n"}
	maps.Copy(files, held)
	base = commitFiles(t, fixture, repo, files, "the commit the destination holds")
	if edit != nil {
		edit(t, repo)
	}
	head = commitFiles(t, fixture, repo, added, "the commit the push adds")
	return repo, base, head, destinationAt(t, fixture, repo, base+":refs/heads/main")
}

// A file is binary by its own content, a zero byte in its first 8000 bytes, and by git's own diff,
// which then decides from its attributes and drivers (diff_filespec_is_binary). -diff, binary and
// the rest of .gitattributes, the pushed commit's own included, change nothing for a file with no
// zero byte, where git's own diff would write "Binary files ... differ" for it. A binary file adds
// no line, and a line added to one adds none. Each file with a zero byte is binary or text as
// git's diff decides that file: diff set, a driver whose diff.<name>.binary is false, and the
// default driver's diff.default.binary false, for no attribute or a driver no diff.<name> key
// defines, make it text; a driver the config defines (binary true or auto, or any other key),
// python and -diff leave it binary. The parent's file is decided so too, on its own: where only
// it is binary, every line of the commit's text file is added, though git's patch of the commit
// shows "Binary files ... differ", and a line the commit keeps of a text parent's file adds none.
// The glob and icase pathspec settings a hook can inherit change no answer.
func TestAFileIsBinaryByItsOwnContentAlone(t *testing.T) {
	const named = "the runner answers at " + leakguardtest.RulesHost + "\n"
	refused := []string{"notes.lock: " + leakguardtest.RulesHostClass}
	for _, tc := range []struct {
		name        string
		held, added map[string]string
		// config is the repository's own config the case sets, each key to its value, with git
		// config <key> <value> in the pushed repository after pushOf; nil for none.
		config map[string]string
		// numstatBound, where it is not 0, stands in for the guard's bound of path bytes a numstat
		// call takes.
		numstatBound int
		// env is what the guard's environment holds beyond the test's own, as a hook's
		// environment does, passed to guardWith as its extra entries.
		env []string
		// want is the report, and nil where the push passes.
		want []string
	}{
		{
			name:  "a file the commit's .gitattributes marks -diff",
			added: map[string]string{".gitattributes": "notes.lock -diff\n", "notes.lock": named},
			want:  refused,
		},
		{
			name:  "a file the commit's .gitattributes marks binary",
			added: map[string]string{".gitattributes": "notes.lock binary\n", "notes.lock": named},
			want:  refused,
		},
		{
			name:  "a file with a zero byte, in a commit of one parent",
			added: map[string]string{"notes.lock": "\x00\n" + named},
		},
		{
			name:  "a line added to a file whose zero byte the commit does not add",
			held:  map[string]string{"notes.lock": "\x00\n"},
			added: map[string]string{"notes.lock": "\x00\n" + named},
		},
		// The parent's file holds a zero byte and a line naming the host, and the destination's
		// .gitattributes sets diff on it, so git's diff calls it text: git's patch of such a
		// commit shows the added line alone, so the kept line passes and the added one is refused.
		{
			name:  "a line the commit keeps in a file with a zero byte the parent holds, whose path .gitattributes sets diff on",
			held:  map[string]string{".gitattributes": "notes.lock diff\n", "notes.lock": "\x00\n" + named},
			added: map[string]string{"notes.lock": "\x00\n" + named + "a line of ordinary prose\n"},
		},
		{
			name:  "a line naming the host added to a file with a zero byte the parent holds, whose path .gitattributes sets diff on",
			held:  map[string]string{".gitattributes": "notes.lock diff\n", "notes.lock": "\x00\n" + named},
			added: map[string]string{"notes.lock": "\x00\n" + named + "a second line names " + leakguardtest.RulesHost + "\n"},
			want:  refused,
		},
		// The parent's binary file gives no line to compare with, so every line of the text file is
		// added: each side is decided alone, though git's patch shows "Binary files ... differ".
		{
			name:  "a line the parent's binary file holds too, in the text file that replaces it",
			held:  map[string]string{"notes.lock": "\x00\n" + named},
			added: map[string]string{"notes.lock": named + "a line of ordinary prose\n"},
			want:  refused,
		},
		// A file the destination holds, which .gitattributes marks -diff or binary, is compared
		// with the parent's when the commit changes it, where git's own diff of it would write
		// "Binary files ... differ" and no line: the line the commit adds is read all the same.
		{
			name:  "a line added to a file the destination holds, which .gitattributes marks -diff",
			held:  map[string]string{".gitattributes": "notes.lock -diff\n", "notes.lock": "a line of ordinary prose\n"},
			added: map[string]string{"notes.lock": "a line of ordinary prose\n" + named},
			want:  refused,
		},
		{
			name:  "a line added to a file the destination holds, which .gitattributes marks binary",
			held:  map[string]string{".gitattributes": "notes.lock binary\n", "notes.lock": "a line of ordinary prose\n"},
			added: map[string]string{"notes.lock": "a line of ordinary prose\n" + named},
			want:  refused,
		},
		// git reads a file as binary where a zero byte is in its first 8000 bytes, wherever in
		// them it is (xdiff-interface.c's buffer_is_binary), and as text where the first is past
		// them.
		{
			name:  "a file whose first zero byte is at 300, inside its first 8000 bytes",
			added: map[string]string{"notes.lock": named + strings.Repeat("a", 300-len(named)) + "\x00\n"},
		},
		{
			name:  "a file whose first zero byte is at 8000, past its first 8000 bytes",
			added: map[string]string{"notes.lock": named + strings.Repeat("a", 8000-len(named)) + "\x00\n"},
			want:  refused,
		},
		{
			name:  "a file whose first zero byte is at 300, whose path .gitattributes sets diff on",
			added: map[string]string{".gitattributes": "notes.lock diff\n", "notes.lock": named + strings.Repeat("a", 300-len(named)) + "\x00\n"},
			want:  refused,
		},
		{
			name:  "a file whose first zero byte is at 300, whose path .gitattributes names a diff driver on",
			added: map[string]string{".gitattributes": "notes.lock diff=foo\n", "notes.lock": named + strings.Repeat("a", 300-len(named)) + "\x00\n"},
		},
		{
			name:   "a file whose first zero byte is at 300, whose path .gitattributes names a diff driver on whose diff.foo.binary is false",
			added:  map[string]string{".gitattributes": "notes.lock diff=foo\n", "notes.lock": named + strings.Repeat("a", 300-len(named)) + "\x00\n"},
			config: map[string]string{"diff.foo.binary": "false"},
			want:   refused,
		},
		{
			name:   "a file whose first zero byte is at 300, whose path .gitattributes names a diff driver on whose diff.foo.binary is true",
			added:  map[string]string{".gitattributes": "notes.lock diff=foo\n", "notes.lock": named + strings.Repeat("a", 300-len(named)) + "\x00\n"},
			config: map[string]string{"diff.foo.binary": "true"},
		},
		{
			name:   "a file whose first zero byte is at 300, with no attribute, where diff.default.binary is false",
			added:  map[string]string{"notes.lock": named + strings.Repeat("a", 300-len(named)) + "\x00\n"},
			config: map[string]string{"diff.default.binary": "false"},
			want:   refused,
		},
		{
			name:   "a file whose first zero byte is at 300, whose path .gitattributes names a driver git does not define, where diff.default.binary is false",
			added:  map[string]string{".gitattributes": "notes.lock diff=foo\n", "notes.lock": named + strings.Repeat("a", 300-len(named)) + "\x00\n"},
			config: map[string]string{"diff.default.binary": "false"},
			want:   refused,
		},
		{
			name:   "a file whose first zero byte is at 300, whose path .gitattributes names a diff driver on whose diff.foo.binary is auto",
			added:  map[string]string{".gitattributes": "notes.lock diff=foo\n", "notes.lock": named + strings.Repeat("a", 300-len(named)) + "\x00\n"},
			config: map[string]string{"diff.foo.binary": "auto"},
		},
		{
			name:   "a file whose first zero byte is at 300, whose path .gitattributes names a diff driver on whose diff.foo.binary is auto, where diff.default.binary is false",
			added:  map[string]string{".gitattributes": "notes.lock diff=foo\n", "notes.lock": named + strings.Repeat("a", 300-len(named)) + "\x00\n"},
			config: map[string]string{"diff.foo.binary": "auto", "diff.default.binary": "false"},
		},
		{
			name:   "a file whose first zero byte is at 300, whose path .gitattributes names a diff driver on with only a funcname key, where diff.default.binary is false",
			added:  map[string]string{".gitattributes": "notes.lock diff=foo\n", "notes.lock": named + strings.Repeat("a", 300-len(named)) + "\x00\n"},
			config: map[string]string{"diff.foo.funcname": "^x", "diff.default.binary": "false"},
		},
		{
			name:   "a file whose first zero byte is at 300, whose path .gitattributes names the built-in driver python on, where diff.default.binary is false",
			added:  map[string]string{".gitattributes": "notes.lock diff=python\n", "notes.lock": named + strings.Repeat("a", 300-len(named)) + "\x00\n"},
			config: map[string]string{"diff.default.binary": "false"},
		},
		{
			name:   "a file whose first zero byte is at 300, which .gitattributes marks -diff, where diff.unset.binary is false",
			added:  map[string]string{".gitattributes": "notes.lock -diff\n", "notes.lock": named + strings.Repeat("a", 300-len(named)) + "\x00\n"},
			config: map[string]string{"diff.unset.binary": "false"},
		},
		// One numstat call a path: a.lock, b.lock and d.lock are text under diff, c.bin binary by
		// its content, so a call left out would read c.bin as text, and only d.lock names the host.
		{
			name: "more files with a zero byte than one numstat call takes, the last naming the host",
			added: map[string]string{".gitattributes": "*.lock diff\n", "a.lock": "\x00a\n", "b.lock": "\x00b\n",
				"c.bin": "\x00\n" + named, "d.lock": "\x00\n" + named},
			numstatBound: 1,
			want:         []string{"d.lock: " + leakguardtest.RulesHostClass},
		},
		// A hook inherits the global pathspec settings git --glob-pathspecs push and git
		// --icase-pathspecs push export to it. The guard's numstat call runs with
		// --literal-pathspecs, which git refuses beside a global glob or icase setting, and git's
		// patch of the commit names no pathspec, so neither setting changes what it shows.
		{
			name:  "a file whose first zero byte is at 300, whose path .gitattributes sets diff on, under GIT_GLOB_PATHSPECS=1",
			added: map[string]string{".gitattributes": "notes.lock diff\n", "notes.lock": named + strings.Repeat("a", 300-len(named)) + "\x00\n"},
			env:   []string{"GIT_GLOB_PATHSPECS=1"},
			want:  refused,
		},
		{
			name:  "a file whose first zero byte is at 300, with no attribute, under GIT_GLOB_PATHSPECS=1",
			added: map[string]string{"notes.lock": named + strings.Repeat("a", 300-len(named)) + "\x00\n"},
			env:   []string{"GIT_GLOB_PATHSPECS=1"},
		},
		{
			name:  "a file whose first zero byte is at 300, whose path .gitattributes sets diff on, under GIT_ICASE_PATHSPECS=1",
			added: map[string]string{".gitattributes": "notes.lock diff\n", "notes.lock": named + strings.Repeat("a", 300-len(named)) + "\x00\n"},
			env:   []string{"GIT_ICASE_PATHSPECS=1"},
			want:  refused,
		},
		{
			name:  "a file whose first zero byte is at 300, with no attribute, under GIT_ICASE_PATHSPECS=1",
			added: map[string]string{"notes.lock": named + strings.Repeat("a", 300-len(named)) + "\x00\n"},
			env:   []string{"GIT_ICASE_PATHSPECS=1"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo, base, head, destination := pushOf(t, tc.held, tc.added, nil)
			for _, key := range slices.Sorted(maps.Keys(tc.config)) {
				fixturegit.Isolated(t, t.TempDir()).Run(repo, "git", "config", key, tc.config[key])
			}
			guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public, tc.env...)
			if tc.numstatBound > 0 {
				guard.numstatBound = tc.numstatBound
			}
			wantReport(t, guard.Push(bound(t), mainPush(repo, base, head, "origin", destination)), tc.want...)
		})
	}
}

// blobRecord is the PATH entry of a stand-in git that runs the real git for every call, and keeps
// in the file record the objects each cat-file --batch is asked for, one a line, each kept before
// git reads it, so that the asks of every batch are kept in the order they were made: what of a
// commit the guard reads. Each commit's object comes first, asked by the push's own batch before
// the commit's files are listed, for the headers git show does not format (Guard.commitRecords),
// and the commit's files follow. The cat-file --batch-check that says what the destination holds
// (Guard.advertised) is no batch of objects and is not kept. No batch, no file.
func blobRecord(t *testing.T) (path, record string) {
	t.Helper()
	bin := t.TempDir()
	record = filepath.Join(t.TempDir(), "blobs")
	writeProgram(t, bin, "git", `git=`+shQuote(fixturegit.CompiledGit(t))+` record=`+shQuote(record)+`
case " $* " in
*" cat-file --batch "*)
  while IFS= read -r id; do printf '%s\n' "$id" >>"$record"; printf '%s\n' "$id"; done | "$git" "$@"
  exit ;;
esac
exec "$git" "$@"
`)
	return pathWith(bin), record
}

// asked are the objects record holds (blobRecord), in the order they were asked for, and none
// where no batch was asked for any.
func asked(t *testing.T, record string) []string {
	t.Helper()
	blobs, err := os.ReadFile(record)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	return strings.Fields(string(blobs))
}

// A commit of one parent reads its files bounded. A binary file adds no line, whatever its size,
// whether the commit's file is binary or the parent's file it replaces is. A text file above the
// bound refuses the push as a setup failure that names the file and its size, whether it is the
// commit's own or the parent's file the commit's is compared with: a file passed over, or read in
// part, would pass its lines unread. A rename or a mode change that leaves such a file as the
// parent has it adds no line, and nothing of the file is read: no change of the commit has a blob
// to read, so cat-file is asked for the commit's object alone. A text file at the bound is
// read, a text file that replaces a binary one adds every line it has, and of a commit that
// changes a binary file and a text file, the text file alone adds a line. A file with a zero byte
// that a diff attribute makes text is bounded as any text file is. A text file above the bound
// beside a file held back for git's diff refuses the push with no numstat started. The bound here
// is 64 bytes, and the objects the guard asks for are kept (blobRecord).
func TestACommitsFileAboveTheBoundRefusesThePush(t *testing.T) {
	big := strings.Repeat("a line of ordinary prose\n", 4)
	const named = "the runner answers at " + leakguardtest.RulesHost + "\n"
	const line = "at " + leakguardtest.RulesHost
	atBound := line + strings.Repeat(" ", 63-len(line)) + "\n"
	const failed = "LEAK CHECK SETUP ERROR: the push to origin: what the push adds could not be read: "
	over := func(path string, size int) string {
		return fmt.Sprintf("'s file %s is %d bytes, more than the 64 bytes a commit's file is read up to", path, size)
	}
	ofTheCommit := func(path string, size int) func(commit string) string {
		return func(commit string) string { return failed + "commit " + short(commit) + over(path, size) }
	}
	ofItsParent := func(commit string) string {
		return failed + "the parent of commit " + short(commit) + over("big.md", 100)
	}
	for _, tc := range []struct {
		name        string
		held, added map[string]string
		// edit is the change the commit makes to the working tree beyond added, nil for none.
		edit func(t *testing.T, repo string)
		// failure is the setup failure for the commit, nil where there is none.
		failure func(commit string) string
		// want is the report, and nil where the push passes or fails.
		want []string
		// readsNoFile is whether the guard asks cat-file for no file of the commit, its object alone.
		readsNoFile bool
		// noNumstat is whether a stand-in git, first on PATH in place of blobRecord's, fails
		// every git diff-tree --numstat with a fatal: line and exit 128 and runs the real git for
		// every other call, so that the setup failure shows that no numstat was started.
		noNumstat bool
	}{
		{
			name:  "a binary file above the bound, which the commit changes beside a text file",
			held:  map[string]string{"big.bin": "\x00" + big, "notes.md": "one\n"},
			added: map[string]string{"big.bin": "\x00" + big + named, "notes.md": "one\ntwo\n"},
		},
		{
			name: "a text file above the bound, renamed whole",
			held: map[string]string{"big.md": big + named},
			edit: func(t *testing.T, repo string) {
				if err := os.Rename(filepath.Join(repo, "big.md"), filepath.Join(repo, "moved.md")); err != nil {
					t.Fatal(err)
				}
			},
			readsNoFile: true,
		},
		{
			name: "a text file above the bound whose mode the commit changes",
			held: map[string]string{"big.md": big + named},
			edit: func(t *testing.T, repo string) {
				if err := os.Chmod(filepath.Join(repo, "big.md"), 0o700); err != nil {
					t.Fatal(err)
				}
			},
			readsNoFile: true,
		},
		{
			name:    "a text file above the bound",
			added:   map[string]string{"big.md": big},
			failure: ofTheCommit("big.md", 100),
		},
		{
			name:    "the parent's text file above the bound, which the commit's is compared with",
			held:    map[string]string{"big.md": big},
			added:   map[string]string{"big.md": "a line of the commit\n"},
			failure: ofItsParent,
		},
		{
			name:    "the commit's text file above the bound, which the parent's file it is compared with is not",
			held:    map[string]string{"big.md": "a line of the parent\n"},
			added:   map[string]string{"big.md": big},
			failure: ofTheCommit("big.md", 100),
		},
		{
			name:    "a file with a zero byte above the bound, whose path .gitattributes sets diff on",
			added:   map[string]string{".gitattributes": "big.lock diff\n", "big.lock": "\x00" + big},
			failure: ofTheCommit("big.lock", 101),
		},
		{
			name:      "a text file with no zero byte above the bound, beside a file with one, where numstat fails",
			added:     map[string]string{".gitattributes": "a.lock diff\n", "a.lock": "\x00a line of the commit\n", "big.md": big},
			failure:   ofTheCommit("big.md", 100),
			noNumstat: true,
		},
		{
			name:  "a text file at the bound",
			added: map[string]string{"edge.md": atBound},
			want:  []string{"edge.md: " + leakguardtest.RulesHostClass},
		},
		{
			name:  "a binary file and a text file the commit changes",
			held:  map[string]string{"image.bin": "\x00one\n", "notes.md": "one\n"},
			added: map[string]string{"image.bin": "\x00two\n" + named, "notes.md": "one\n" + named},
			want:  []string{"notes.md: " + leakguardtest.RulesHostClass},
		},
		{
			name:  "a text file in place of a binary one",
			held:  map[string]string{"notes.lock": "\x00one\n"},
			added: map[string]string{"notes.lock": named},
			want:  []string{"notes.lock: " + leakguardtest.RulesHostClass},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo, base, head, destination := pushOf(t, tc.held, tc.added, tc.edit)
			path, record := blobRecord(t)
			if tc.noNumstat {
				bin := t.TempDir()
				writeProgram(t, bin, "git", `case " $* " in
*" --numstat "*) echo 'fatal: the stand-in numstat ran' >&2; exit 128 ;;
esac
exec `+shQuote(fixturegit.CompiledGit(t))+` "$@"
`)
				path = pathWith(bin)
			}
			guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public, path)
			guard.blobBound = 64
			err := guard.Push(bound(t), mainPush(repo, base, head, "origin", destination))
			if read := asked(t, record); tc.readsNoFile && !slices.Equal(read, []string{head}) {
				t.Errorf("the guard asked cat-file for %q, want the commit's object alone, %q", read, head)
			}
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

// A blob cat-file does not answer refuses the push as a setup failure that names the commit and
// the file's path and quotes what cat-file answered: "<id> missing" for the parent's file of a
// commit that adds a line to it, which the repository lacks, and git's own failure, its standard
// error quoted, for a stand-in cat-file that, asked for a blob first, writes a fatal: line and
// exits 128 without answering, as a partial clone's failed fetch does, and runs the real cat-file
// for any other batch, the push's batch of commit objects among them. What cat-file wrote on its
// standard error follows its own failure, named as its: a stand-in that writes an error: line and
// then runs the real cat-file, which answers "<id> missing" for the blob the repository lacks.
func TestABlobCatFileDoesNotAnswerRefusesNamingTheCommitAndThePath(t *testing.T) {
	const named = "the runner answers at " + leakguardtest.RulesHost + "\n"
	const failed = "LEAK CHECK SETUP ERROR: the push to origin: what the push adds could not be read: "
	// read is the setup failure of the push of head onto base, under a guard whose environment
	// holds extra too.
	read := func(t *testing.T, repo, base, head, destination string, extra ...string) string {
		t.Helper()
		guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public, extra...)
		return setupFailure(t, guard.Push(bound(t), mainPush(repo, base, head, "origin", destination))).Error()
	}
	t.Run("the parent's blob, which the repository lacks", func(t *testing.T) {
		repo, base, head, destination := pushOf(t,
			map[string]string{"notes.md": "a line of the parent\n"},
			map[string]string{"notes.md": "a line of the parent\n" + named}, nil)
		lacked := fixturegit.Isolated(t, t.TempDir()).Run(repo, "git", "rev-parse", head+"^:notes.md")
		remove(t, filepath.Join(repo, ".git", "objects", lacked[:2], lacked[2:]))
		want := failed + "the parent of commit " + short(head) + `'s file notes.md could not be read: git cat-file answered "` + lacked + ` missing" for blob ` + lacked
		if got := read(t, repo, base, head, destination); got != want {
			t.Errorf("the setup failure is %q, want %q", got, want)
		}
	})
	t.Run("a cat-file that fails without answering", func(t *testing.T) {
		repo, base, head, destination := pushOf(t, nil, map[string]string{"notes.md": named}, nil)
		bin := t.TempDir()
		git := shQuote(fixturegit.CompiledGit(t))
		writeProgram(t, bin, "git", `case " $* " in
*" cat-file --batch "*)
  IFS= read -r id || exit 0
  if [ "$(`+git+` cat-file -t "$id")" = blob ]; then echo 'fatal: the stand-in cat-file failed' >&2; exit 128; fi
  { printf '%s\n' "$id"; cat; } | exec `+git+` "$@" ;;
esac
exec `+git+` "$@"
`)
		want := failed + "commit " + short(head) + "'s file notes.md could not be read: git cat-file exited 128: fatal: the stand-in cat-file failed"
		if got := read(t, repo, base, head, destination, pathWith(bin)); got != want {
			t.Errorf("the setup failure is %q, want %q", got, want)
		}
	})
	t.Run("a missing blob whose cat-file writes on its standard error", func(t *testing.T) {
		repo, base, head, destination := pushOf(t,
			map[string]string{"notes.md": "a line of the parent\n"},
			map[string]string{"notes.md": "a line of the parent\n" + named}, nil)
		lacked := fixturegit.Isolated(t, t.TempDir()).Run(repo, "git", "rev-parse", head+"^:notes.md")
		remove(t, filepath.Join(repo, ".git", "objects", lacked[:2], lacked[2:]))
		bin := t.TempDir()
		writeProgram(t, bin, "git", `case " $* " in
*" cat-file --batch "*) echo 'error: the stand-in fetch failed' >&2 ;;
esac
exec `+shQuote(fixturegit.CompiledGit(t))+` "$@"
`)
		want := failed + "the parent of commit " + short(head) + `'s file notes.md could not be read: git cat-file answered "` + lacked + ` missing" for blob ` + lacked +
			"\ngit cat-file wrote on its standard error: error: the stand-in fetch failed"
		if got := read(t, repo, base, head, destination, pathWith(bin)); got != want {
			t.Errorf("the setup failure is %q, want %q", got, want)
		}
	})
}

// A git diff-tree --numstat that fails (Guard.binaries), here a stand-in that writes a fatal: line
// and exits 128, refuses the push as a setup failure named by git's command, diff-tree, with its
// standard error quoted.
func TestAFailedNumstatRefusesNamedByGitsCommand(t *testing.T) {
	const named = "the runner answers at " + leakguardtest.RulesHost + "\n"
	const failed = "LEAK CHECK SETUP ERROR: the push to origin: what the push adds could not be read: "
	repo, base, head, destination := pushOf(t, nil,
		map[string]string{".gitattributes": "notes.lock diff\n", "notes.lock": "\x00\n" + named}, nil)
	bin := t.TempDir()
	writeProgram(t, bin, "git", `case " $* " in
*" --numstat "*) echo 'fatal: the stand-in numstat failed' >&2; exit 128 ;;
esac
exec `+shQuote(fixturegit.CompiledGit(t))+` "$@"
`)
	guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public, pathWith(bin))
	want := failed + "git diff-tree --numstat of commit " + short(head) + ": git diff-tree exited 128: fatal: the stand-in numstat failed"
	if got := setupFailure(t, guard.Push(bound(t), mainPush(repo, base, head, "origin", destination))).Error(); got != want {
		t.Errorf("the setup failure is %q, want %q", got, want)
	}
}

// A file no line can be taken from is never asked of cat-file, so git neither writes it nor, in a
// partial clone, fetches it: the parent's file of a commit whose own file is binary. Such a file
// the repository lacks refuses nothing, since no line of it would be read: the commit here is
// pushed from a repository its parent's file has been removed from, and passes. The objects the
// guard asks for are kept (blobRecord), and are the commit's object, asked first, then the
// commit's own file alone.
func TestAFileNoLineCanBeTakenFromIsNotAskedFor(t *testing.T) {
	const named = "the runner answers at " + leakguardtest.RulesHost + "\n"
	repo, base, head, destination := pushOf(t,
		map[string]string{"notes.lock": "a line of the parent\n"},
		map[string]string{"notes.lock": "\x00a line of the parent\n" + named}, nil)
	fixture := fixturegit.Isolated(t, t.TempDir())
	lacked := fixture.Run(repo, "git", "rev-parse", head+"^:notes.lock")
	remove(t, filepath.Join(repo, ".git", "objects", lacked[:2], lacked[2:]))
	if _, err := fixture.Try(repo, "git", "cat-file", "-e", lacked); err == nil {
		t.Fatalf("the repository still has the parent's notes.lock, %s, so this test proves nothing", lacked)
	}
	want := []string{head, fixture.Run(repo, "git", "rev-parse", head+":notes.lock")}
	path, record := blobRecord(t)
	guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public, path)
	if err := guard.Push(bound(t), mainPush(repo, base, head, "origin", destination)); err != nil {
		t.Fatalf("the push = %v, want it passed", err)
	}
	if read := asked(t, record); !slices.Equal(read, want) {
		t.Errorf("the guard asked cat-file for %q, want the commit's object, then its own notes.lock alone, %q", read, want)
	}
}

// A record of a file names the file: a path's record carries the path as its Path, and a line's
// record the path and the line of the commit's file it stands at, counted from 1, as its
// FirstLine. The identities and the message come first, then each file's records in path order,
// the record of its path, where it adds or renames the file, before its lines in the file's order,
// and a blank line is no record. Of a commit that changes a binary file beside a rename, the rename
// alone adds lines, and a submodule adds its path alone: it has no blob of this repository's to
// read a line from.
func TestAFilesRecordsCarryItsPath(t *testing.T) {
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
	tree := func() string {
		t.Helper()
		fixture.Run(repo, "git", "add", "-A")
		return fixture.Run(repo, "git", "write-tree")
	}
	write("README.md", "one\ntwo\nthree\nfour\n")
	base := fixture.Run(repo, "git", "commit-tree", tree(), "-m", "the base")
	write("README.md", "one\nthe second\nthree\nfour\nfive\n")
	write("new.md", "first\n\nthird\n")
	edit := fixture.Run(repo, "git", "commit-tree", tree(), "-p", base, "-m", "an edit")
	// mixed changes a binary file and renames README.md with a line added.
	remove(t, filepath.Join(repo, "new.md"))
	write("README.md", "one\ntwo\nthree\nfour\n")
	write("image.bin", "\x00one\n")
	binaries := fixture.Run(repo, "git", "commit-tree", tree(), "-p", base, "-m", "a binary file")
	write("image.bin", "\x00two\nthree\n")
	if err := os.Rename(filepath.Join(repo, "README.md"), filepath.Join(repo, "NOTES.md")); err != nil {
		t.Fatal(err)
	}
	write("NOTES.md", "one\ntwo\nthree\nfour\nfive\n")
	mixed := fixture.Run(repo, "git", "commit-tree", tree(), "-p", binaries, "-m", "a rename beside a binary file")
	// submodule adds a submodule at vendor/lib, at the base's commit.
	fixture.Run(repo, "git", "read-tree", base)
	fixture.Run(repo, "git", "update-index", "--add", "--cacheinfo", "160000,"+base+",vendor/lib")
	submodule := fixture.Run(repo, "git", "commit-tree", fixture.Run(repo, "git", "write-tree"), "-p", base, "-m", "a submodule")

	// file is the record of a path the commit adds or renames a file to, and line the record of
	// a line it adds to the file at path, which stands at line at of that file.
	file := func(path string) Record { return Record{Label: path, Text: path, Path: path} }
	line := func(path, text string, at int) Record {
		return Record{Label: path, Text: text, Path: path, FirstLine: at}
	}
	guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public)
	for _, tc := range []struct {
		name   string
		commit string
		want   []Record
	}{
		{
			name:   "a commit of one parent",
			commit: edit,
			want: []Record{
				line("README.md", "the second", 2),
				line("README.md", "five", 5),
				file("new.md"),
				line("new.md", "first", 1),
				line("new.md", "third", 3),
			},
		},
		{
			name:   "a commit of one parent that changes a binary file beside a rename",
			commit: mixed,
			want:   []Record{file("NOTES.md"), line("NOTES.md", "five", 5)},
		},
		{
			name:   "a commit of one parent that adds a submodule",
			commit: submodule,
			want:   []Record{file("vendor/lib")},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := bound(t)
			started, err := guard.startGit(ctx, repo, "cat-file", "--batch")
			if err != nil {
				t.Fatal(err)
			}
			batch := &blobBatch{gitBatch: started}
			var records []Record
			err = guard.commitRecords(ctx, repo, tc.commit, batch, func(record Record) error {
				records = append(records, record)
				return nil
			})
			if err := batch.close(err); err != nil {
				t.Fatalf("read the commit: %v", err)
			}
			commit := "commit " + short(tc.commit)
			for i, label := range []string{commit + " author", commit + " committer", commit + " message"} {
				if i >= len(records) || records[i].Label != label {
					t.Fatalf("the records are %+v, want the identities and the message first", records)
				}
			}
			if files := records[3:]; !slices.Equal(files, tc.want) {
				t.Errorf("the records of files are %+v, want %+v", files, tc.want)
			}
		})
	}
}

// A commit's added lines are the lines of each file it changes that the file it is compared with
// does not hold: the parent's file at the same path for a file it modifies, and the file it is
// renamed from for one it renames. A line the commit adds that the parent's file already holds
// elsewhere is no line the destination lacks, and adds no record, whatever line of the file it
// lands at; the same line added to a file whose parent's file does not hold it is read. A rename
// that leaves its file as it is reads nothing, and leaves no other rename unread: a pure rename of
// c to a, beside a rename of a/x to q, where a/x is a file in the directory c's new path names,
// still reads the line q adds. A line of the parent's file longer than the reader's buffer is
// handed over whole: a line split there would leave the commit's same line unmatched, and the push
// would be refused.
func TestACommitsLinesAreReadFromItsBlobs(t *testing.T) {
	const named = "the runner answers at " + leakguardtest.RulesHost + "\n"
	// prose is the file the changed rename moves: enough of it that git still finds the rename
	// once the commit has added named to it, which takes half of the new file to be the old one's.
	const prose = "one line of ordinary prose\ntwo lines of ordinary prose\nthree lines of ordinary prose\n" +
		"four lines of ordinary prose\nfive lines of ordinary prose\n"
	// long is a line longer than the reader's buffer that names a host at its end.
	long := strings.Repeat("a long line of nothing ", 192<<10/23) + leakguardtest.RulesHost
	for _, tc := range []struct {
		name        string
		held, added map[string]string
		// edit is the change the commit makes to the working tree beyond added, nil for none.
		edit func(t *testing.T, repo string)
		// renames are the renames git finds in the commit, each "<from> -> <to>", in the order
		// diff-tree lists them, and nil for a case that rests on none.
		renames []string
		// want is the report, and nil where the push passes.
		want []string
	}{
		{
			name:  "a line the parent's file holds elsewhere",
			held:  map[string]string{"notes.md": named + "a line of ordinary prose\n"},
			added: map[string]string{"notes.md": named + "a line of ordinary prose\n" + named},
		},
		{
			name:  "the same line added to a file whose parent's file does not hold it",
			held:  map[string]string{"notes.md": named, "other.md": "a line of ordinary prose\n"},
			added: map[string]string{"other.md": "a line of ordinary prose\n" + named},
			want:  []string{"other.md: " + leakguardtest.RulesHostClass},
		},
		{
			name: "a pure rename c -> a beside a changed rename a/x -> q",
			held: map[string]string{"c": "a file renamed whole\n", "a/x": prose},
			edit: func(t *testing.T, repo string) {
				at := func(name string) string { return filepath.Join(repo, name) }
				if err := os.Rename(at("a/x"), at("q")); err != nil {
					t.Fatal(err)
				}
				remove(t, at("a"))
				if err := os.Rename(at("c"), at("a")); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(at("q"), []byte(prose+named), 0o600); err != nil {
					t.Fatal(err)
				}
			},
			renames: []string{"c -> a", "a/x -> q"},
			want:    []string{"q: " + leakguardtest.RulesHostClass},
		},
		{
			name:  "a line of the parent's file longer than the reader's buffer",
			held:  map[string]string{"long.md": long + "\n"},
			added: map[string]string{"long.md": long + "\na line of ordinary prose\n"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo, base, head, destination := pushOf(t, tc.held, tc.added, tc.edit)
			if tc.renames != nil {
				listed := fixturegit.Isolated(t, t.TempDir()).Run(repo, "git", "diff-tree", "-r", "-M", "--no-commit-id", "--name-status", head)
				var found []string
				for _, entry := range strings.Split(listed, "\n") {
					if fields := strings.Split(entry, "\t"); len(fields) == 3 && strings.HasPrefix(fields[0], "R") {
						found = append(found, fields[1]+" -> "+fields[2])
					}
				}
				if !slices.Equal(found, tc.renames) {
					t.Fatalf("git finds the renames %q in the commit, want %q, so this case proves nothing of them", found, tc.renames)
				}
			}
			guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public)
			wantReport(t, guard.Push(bound(t), mainPush(repo, base, head, "origin", destination)), tc.want...)
		})
	}
}

// movedFiles is how many files the commit TestACommitThatMovesThousandsOfFilesIsReadForItsLine
// moves: past the some 11,000 from which a read that wrote one pathspec for each moved path could
// not start git, and above the 11,647 files of cybermonklabs/oh-my-pi.
const movedFiles = 12500

// A commit that moves thousands of files whole is read for the line it adds, and nothing of the
// files it moves is read. A commit's lines are read from its blobs, so what the read costs grows
// with the files it changes, and no git's command line grows with the files it moves. The commit
// here moves movedFiles files from one directory to another and adds a line naming a host to a
// text file beside them: it is refused for that line, and cat-file is asked for the commit's
// object first, then for that file's two blobs alone, the commit's and then its parent's. The
// trees are written with plumbing, one blob for every moved file.
func TestACommitThatMovesThousandsOfFilesIsReadForItsLine(t *testing.T) {
	home, root := t.TempDir(), t.TempDir()
	repo := filepath.Join(root, "repo")
	fixture := fixturegit.Isolated(t, home)
	fixture.Run(root, fixturegit.InitWorkTree(repo, "main")...)
	noAutoMaintenance(fixture, "git", repo)
	blob := func(name, content string) string {
		t.Helper()
		file := filepath.Join(root, name)
		if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return fixture.Run(repo, "git", "hash-object", "-w", file)
	}
	moved := blob("moved", "a line of ordinary prose\n")
	notes := blob("notes", "one\n")
	named := blob("named", "one\nthe runner answers at "+leakguardtest.RulesHost+"\n")
	// tree is the tree of movedFiles files under dir, each the one moved blob, and of notes.md as
	// the blob notesAt, written from an index of its own. update-index reads the entries on its
	// standard input, which a shell gives it from a file: the fixture's runner feeds a command
	// nothing.
	tree := func(dir, notesAt string) string {
		t.Helper()
		var entries strings.Builder
		for i := range movedFiles {
			fmt.Fprintf(&entries, "100644 %s\t%s/an-invented-component-%05d.ts\n", moved, dir, i)
		}
		fmt.Fprintf(&entries, "100644 %s\tnotes.md\n", notesAt)
		scratch := t.TempDir()
		listed := filepath.Join(scratch, "entries")
		if err := os.WriteFile(listed, []byte(entries.String()), 0o600); err != nil {
			t.Fatal(err)
		}
		index := fixture.With("GIT_INDEX_FILE=" + filepath.Join(scratch, "index"))
		index.Run(repo, "sh", "-c", `git update-index --index-info <"$1"`, "_", listed)
		return index.Run(repo, "git", "write-tree")
	}
	base := fixture.Run(repo, "git", "commit-tree", tree("packages/an-invented-package/src", notes), "-m", "the commit the destination holds")
	head := fixture.Run(repo, "git", "commit-tree", tree("packages/an-invented-package/lib", named), "-p", base, "-m", "a move of every file")
	destination := destinationAt(t, fixture, repo, base+":refs/heads/main")
	path, record := blobRecord(t)
	guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public, path)
	err := guard.Push(bound(t), mainPush(repo, base, head, "origin", destination))
	wantReport(t, err, "notes.md: "+leakguardtest.RulesHostClass)
	if read, want := asked(t, record), []string{head, named, notes}; !slices.Equal(read, want) {
		t.Errorf("the guard asked cat-file for %d objects, %.80q, want the commit's object, then notes.md's two blobs, the commit's and then its parent's, %q", len(read), read, want)
	}
}

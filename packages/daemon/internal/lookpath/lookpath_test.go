package lookpath

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/sjawhar/envoy/testexec"
)

// On resolves an executable on the PATH it is given, skipping a relative element (as
// exec.LookPath refuses the result it would give), an empty one, a directory sharing the name,
// and a file without an execute bit; among several matches the first element wins; a name on no
// element answers false.
func TestOnReadsThePATHItIsGiven(t *testing.T) {
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "tool"), []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bin, "notes"), []byte("text"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(bin, "dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	workdir := t.TempDir()
	t.Chdir(workdir)
	if err := os.MkdirAll(filepath.Join(workdir, "relative", "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workdir, "relative", "bin", "tool"), []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	searchPath := "relative/bin:" + bin
	if got, ok := On(searchPath, "tool"); !ok || got != filepath.Join(bin, "tool") {
		t.Errorf("On(tool) = %q, %t, want %s", got, ok, filepath.Join(bin, "tool"))
	}
	for _, name := range []string{"notes", "dir", "sh"} {
		if got, ok := On(searchPath, name); ok {
			t.Errorf("On(%s) = %q, want none: not an executable on the given PATH", name, got)
		}
	}
	if _, ok := On("", "tool"); ok {
		t.Error("On found tool on an empty PATH")
	}
	if got, ok := On("relative/bin", "tool"); ok {
		t.Errorf("On(relative/bin) = %q, %t, want none: a relative PATH element alone is skipped even though it resolves", got, ok)
	}
	absBin := filepath.Join(workdir, "relative", "bin")
	if got, ok := On(absBin, "tool"); !ok || got != filepath.Join(absBin, "tool") {
		t.Errorf("On(%s) = %q, %t, want %s", absBin, got, ok, filepath.Join(absBin, "tool"))
	}
}

// Among two elements both carrying the name, the first wins.
func TestOnPrefersTheFirstMatchingElement(t *testing.T) {
	first, second := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(first, "tool"), []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(second, "tool"), []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	searchPath := first + string(filepath.ListSeparator) + second
	if got, ok := On(searchPath, "tool"); !ok || got != filepath.Join(first, "tool") {
		t.Errorf("On(tool) = %q, %t, want the first element's %s", got, ok, filepath.Join(first, "tool"))
	}
}

// Others lists every executable of the name in PATH order with its entry's index, leaving out
// every entry that is the directory own, a symbolic link to it included, and answers own's first
// index. An empty entry, a file with no execute bit and a directory of the name are left out, and a
// relative entry is kept.
func TestOthersListsEveryExecutableOutsideOneDirectory(t *testing.T) {
	own, first, second, plain := t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()
	for _, dir := range []string{own, first, second} {
		if err := os.WriteFile(filepath.Join(dir, "tool"), []byte("#!/bin/sh\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(plain, "tool"), []byte("text"), 0o644); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(t.TempDir(), "own-link")
	if err := os.Symlink(own, alias); err != nil {
		t.Fatal(err)
	}
	workdir := t.TempDir()
	t.Chdir(workdir)
	if err := os.MkdirAll(filepath.Join(workdir, "rel"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workdir, "rel", "tool"), []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	found, ownAt := Others(first+"::"+alias+":"+plain+":"+own+":rel:"+second, "tool", own)
	var got []string
	for _, f := range found {
		got = append(got, strconv.Itoa(f.Index)+" "+f.Path)
	}
	want := []string{"0 " + first + "/tool", "5 rel/tool", "6 " + second + "/tool"}
	if !slices.Equal(got, want) || ownAt != 2 {
		t.Errorf("Others = %q, own at %d; want %q, own at 2", got, ownAt, want)
	}
	if _, ownAt := Others(first, "tool", own); ownAt != -1 {
		t.Errorf("Others of a PATH without own answers own at %d, want -1", ownAt)
	}
}

// Kind reads a `#!` script, an ELF program, a file that is neither, and a file shorter than either
// mark, and refuses a file it cannot open.
func TestKindReadsTheFirstBytes(t *testing.T) {
	dir := t.TempDir()
	for _, tc := range []struct {
		name, head       string
		script, compiled bool
	}{
		{"script", "#!/bin/sh\n", true, false},
		{"elf", "\x7fELF\x02\x01\x01", false, true},
		{"mach-o", "\xcf\xfa\xed\xfe\x07", false, true},
		{"plain", "exec git \"$@\"\n", false, false},
		{"short", "#", false, false},
		{"empty", "", false, false},
	} {
		path := filepath.Join(dir, tc.name)
		if err := os.WriteFile(path, []byte(tc.head), 0o755); err != nil {
			t.Fatal(err)
		}
		script, compiled, err := Kind(path)
		if err != nil || script != tc.script || compiled != tc.compiled {
			t.Errorf("Kind(%s) = %t, %t, %v; want %t, %t", tc.name, script, compiled, err, tc.script, tc.compiled)
		}
	}
	if _, _, err := Kind(filepath.Join(dir, "missing")); err == nil {
		t.Error("Kind of a missing file answered no error")
	}
}

// ompWrapper is the installed OMP wrapper, which execs omp.real beside it. It is marked by its
// first bytes: the `#!/bin/sh` line and then the `# agent-session omp wrapper:` line.
const ompWrapper = `#!/bin/sh
# agent-session omp wrapper: installed entry point
real="$(dirname -- "$(readlink -f -- "$0")")/omp.real"
exec "$real" "$@"
`

// An OMP entry this process cannot read is refused with the permission error, and no executable.
func TestResolveSessionAgentReportsAnUnreadableOMPEntry(t *testing.T) {
	entry := filepath.Join(t.TempDir(), "omp")
	if err := testexec.WriteFile(entry, []byte(ompWrapper), 0o111); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(entry)
	if err == nil {
		f.Close()
		t.Skip("this process can read files without read permission")
	}
	if !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("setting up an unreadable entry: %v", err)
	}
	if path, err := ResolveSessionAgent(entry); path != "" || !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("ResolveSessionAgent = (%q, %v); want a permission error and no executable", path, err)
	}
}

// A marked wrapper whose omp.real is missing, a symlink, group-writable or not executable, or a
// world-writable wrapper, is refused, and no executable.
func TestResolveSessionAgentRejectsAnUnsafeOMPWrapperInstallation(t *testing.T) {
	for _, tc := range []struct {
		name        string
		entryMode   fs.FileMode
		backingMode fs.FileMode
		backingLink bool
	}{
		{name: "missing backing file", entryMode: 0o755},
		{name: "symlink backing file", entryMode: 0o755, backingMode: 0o755, backingLink: true},
		{name: "group-writable backing file", entryMode: 0o755, backingMode: 0o775},
		{name: "nonexecutable backing file", entryMode: 0o755, backingMode: 0o644},
		{name: "world-writable entry", entryMode: 0o757, backingMode: 0o755},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entry := filepath.Join(t.TempDir(), "omp")
			if err := testexec.WriteFile(entry, []byte(ompWrapper), tc.entryMode); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(entry, tc.entryMode); err != nil {
				t.Fatal(err)
			}
			backing := entry + ".real"
			if tc.backingMode != 0 {
				file := backing
				if tc.backingLink {
					file += ".target"
				}
				if err := testexec.WriteFile(file, nil, tc.backingMode); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(file, tc.backingMode); err != nil {
					t.Fatal(err)
				}
				if tc.backingLink {
					if err := os.Symlink(file, backing); err != nil {
						t.Fatal(err)
					}
				}
			}
			if path, err := ResolveSessionAgent(entry); path != "" || err == nil {
				t.Fatalf("ResolveSessionAgent = (%q, %v); want a refusal and no executable", path, err)
			}
		})
	}
}

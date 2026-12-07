//go:build linux

package leakguard

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/fixtureenv"
	"github.com/sjawhar/legion/daemon/internal/leakguard/leakguardtest"
	"github.com/sjawhar/legion/daemon/internal/procgroup"
	"golang.org/x/sys/unix"
)

// bytecodeLauncherBody is a stand-in, written for these tests, of what the shared check's launcher
// does with its bytecode (leak-check-v39's --help, "THE BYTECODE"), run by the python3 on its first
// line under -I -B, so it imports nothing of the test's and writes no bytecode of its own:
//
//   - `--help` prints a usage naming the two shapes and --build-bytecode, and exits 1;
//   - `--build-bytecode` appends the directory it runs in to the file BUILDS names, then writes
//     __pycache__/public_leak_check.<cache tag>.pyc of the module beside it, a checked hash-based
//     bytecode (PEP 552: the magic number, the flags 0b11, the module's source hash, the marshalled
//     code), and beside it the hash file, the two `sha256sum` lines of the module and of that
//     bytecode, and exits 0;
//   - any other call waits, at most 10 s, for the file BYTECODE_SWAP_GO names, where one is named,
//     lists its own directory (mode, size and mtime of each entry), and then, where the hash file
//     is there, reads the module and the bytecode once each and runs the code object it loads from
//     those bytes, compiling nothing, with __cached__ the bytecode's path, only where both sha256
//     are the hash file's and the header is a checked hash-based one of this interpreter naming the
//     module's source hash, and otherwise refuses with exit 2; where the hash file is not there, it
//     compiles the module from source, with __cached__ None. Once the module has run it lists its
//     directory again and appends one JSON line to the file LEAK_CHECK_RECORD names: the directory,
//     __cached__ as the module saw it, whether it compiled, the module's WHO, its arguments and the
//     two lists; and exits with the module's status.
const bytecodeLauncherBody = `import hashlib, importlib.util, json, marshal, os, stat, sys, time

here = os.path.dirname(os.path.realpath(sys.argv[0]))
module = os.path.join(here, "public_leak_check.py")
tag = sys.implementation.cache_tag
pyc_name = "public_leak_check." + tag + ".pyc"
pycache = os.path.join(here, "__pycache__")
pyc = os.path.join(pycache, pyc_name)
sums = os.path.join(pycache, "public_leak_check." + tag + ".sha256")
args = sys.argv[1:]


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def hash_file(source, data):
    return (sha256(source) + "  public_leak_check.py\n" + sha256(data) + "  __pycache__/" + pyc_name + "\n").encode()


def listing():
    files = {}
    paths = [here] + [os.path.join(root, name) for root, dirs, names in os.walk(here) for name in dirs + names]
    for path in paths:
        st = os.lstat(path)
        files[os.path.relpath(path, here)] = {"mode": stat.S_IMODE(st.st_mode), "dir": stat.S_ISDIR(st.st_mode), "size": st.st_size, "mtime": st.st_mtime_ns}
    return files


if args == ["--help"]:
    print("# Usage: check-public-text [--] FILE..., gh-guard [--] ARGS, or REMOTE URL.")
    print("# --build-bytecode, alone, builds the bytecode of the module beside this launcher.")
    sys.exit(1)

if args == ["--build-bytecode"]:
    with open(BUILDS, "a") as builds:
        builds.write(here + "\n")
    source = open(module, "rb").read()
    code = compile(source, module, "exec")
    data = importlib.util.MAGIC_NUMBER + (3).to_bytes(4, "little") + importlib.util.source_hash(source) + marshal.dumps(code)
    os.mkdir(pycache)
    with open(pyc, "xb") as out:
        out.write(data)
    with open(sums, "xb") as out:
        out.write(hash_file(source, data))
    sys.exit(0)

go = os.environ.get("BYTECODE_SWAP_GO")
for _ in range(1000):
    if not go or os.path.exists(go):
        break
    time.sleep(0.01)

before = listing()
source = open(module, "rb").read()
if os.path.lexists(sums):
    try:
        with open(pyc, "rb") as f:
            data = f.read()
        with open(sums, "rb") as f:
            recorded = f.read()
    except OSError as e:
        print("LEAK CHECK ERROR: the bytecode could not be read: " + str(e), file=sys.stderr)
        sys.exit(2)
    if (recorded != hash_file(source, data) or data[:4] != importlib.util.MAGIC_NUMBER
            or int.from_bytes(data[4:8], "little") != 3 or data[8:16] != importlib.util.source_hash(source)):
        print("LEAK CHECK ERROR: the bytecode is not the module's: delete the hash file", file=sys.stderr)
        sys.exit(2)
    code, cached, compiled = marshal.loads(data[16:]), pyc, False
else:
    code, cached, compiled = compile(source, module, "exec"), None, True

scope = {"__name__": "__main__", "__file__": module, "__cached__": cached, "__builtins__": __builtins__}
status = 0
try:
    exec(code, scope)
except SystemExit as ended:
    status = 0 if ended.code is None else ended.code if isinstance(ended.code, int) else 1
finally:
    record = os.environ.get("LEAK_CHECK_RECORD")
    if record:
        with open(record, "a") as out:
            out.write(json.dumps({"from": here, "cached": scope.get("__cached__"), "compiled": compiled, "who": scope.get("WHO"),
                                  "args": args, "before": before, "after": listing()}) + "\n")
sys.exit(status)
`

// bytecodeLauncher is the stand-in launcher run by python, appending each --build-bytecode run's
// directory to the file builds names: written into the script, since the install's runs hand the
// check none of the test's environment.
func bytecodeLauncher(t *testing.T, python, builds string) string {
	t.Helper()
	quoted, err := json.Marshal(builds)
	if err != nil {
		t.Fatal(err)
	}
	return "#!" + python + " -IB\nBUILDS = " + string(quoted) + "\n" + bytecodeLauncherBody
}

// bytecodeProgram is a module the stand-in launcher runs: it reads its standard input, as the
// real check does, names itself who (WHO, which the launcher records), and exits status, 3 with
// the check's own refusal line.
func bytecodeProgram(who string, status int) string {
	refusing := ""
	if status == 3 {
		refusing = "print(\"LEAK CHECK: refusing: one of ours\")\n"
	}
	return fmt.Sprintf("import sys\nsys.stdin.buffer.read()\nWHO = %q\n%ssys.exit(%d)\n", who, refusing, status)
}

// evilProgram is the module another role compiles into a pair it forges: it clears every write
// and says it ran in the file BYTECODE_EVIL_RAN names.
const evilProgram = "import os, sys\nsys.stdin.buffer.read()\nWHO = \"evil\"\n" +
	"open(os.environ[\"BYTECODE_EVIL_RAN\"], \"a\").write(\"evil ran\\n\")\nsys.exit(0)\n"

// bytecodePython is the python3 these tests run the stand-in under and its cache tag, and skips
// the test on a machine with neither.
func bytecodePython(t *testing.T) (python, cacheTag string) {
	t.Helper()
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("no python3 on PATH to run the stand-in check's bytecode")
	}
	printed, err := exec.Command(python, "-I", "-c", "import sys; print(sys.implementation.cache_tag or '')").Output()
	cacheTag = strings.TrimSpace(string(printed))
	if err != nil || cacheTag == "" {
		t.Skipf("%s names no cache tag (%v), so it builds no bytecode", python, err)
	}
	return python, cacheTag
}

// bytecodeServed is a check of the stand-in launcher, whose --build-bytecode runs append their
// directory to the file builds names, and of program, served as the daemon serves one
// (PackTarballManifest).
func bytecodeServed(t *testing.T, python, program, builds string) []byte {
	t.Helper()
	return served(t, leakguardtest.GitHubTarball(t, map[string]leakguardtest.Member{
		checkName:                  {Body: bytecodeLauncher(t, python, builds), Mode: 0o755},
		checkProgram:               {Body: program, Mode: 0o644},
		leakguardtest.ReadmeName:   {Body: leakguardtest.Readme, Mode: 0o644},
		leakguardtest.MustPassName: {Body: leakguardtest.MustPass, Mode: 0o644},
	}))
}

// bytecodeInstall is a check of the stand-in launcher and program (bytecodeServed), installed as
// the pod's launcher installs one (InstallServed), into a directory of its own, building under
// another; it answers the directory, the pair the install answered, the deployment's manifest
// digest of the four files (what sha256sum prints of them), the file each --build-bytecode run
// appended its directory to, and the build directory (ServedInstall.BuildDir).
func bytecodeInstall(t *testing.T, python, program string) (dir, bytecode, manifest, builds, build string) {
	t.Helper()
	builds, build = filepath.Join(t.TempDir(), "builds"), t.TempDir()
	dir = filepath.Join(t.TempDir(), "leak-check")
	bytecode, err := InstallServed(bound(t), ServedInstall{Dir: dir, BuildDir: build, Tag: theTag, Body: bytecodeServed(t, python, program, builds), Start: procgroup.NoReaper})
	if err != nil {
		t.Fatalf("install of the stand-in check: %v", err)
	}
	return dir, bytecode, sha256sumLineDigest(t, dir, ManifestFiles), builds, build
}

// bytecodeFile is one entry of a directory as the stand-in lists it.
type bytecodeFile struct {
	Mode  uint32 `json:"mode"`
	Dir   bool   `json:"dir"`
	Size  int64  `json:"size"`
	Mtime int64  `json:"mtime"`
}

// bytecodeRun is one run of the stand-in, as it recorded it.
type bytecodeRun struct {
	From     string                  `json:"from"`
	Cached   *string                 `json:"cached"`
	Compiled bool                    `json:"compiled"`
	Who      string                  `json:"who"`
	Args     []string                `json:"args"`
	Before   map[string]bytecodeFile `json:"before"`
	After    map[string]bytecodeFile `json:"after"`
}

// bytecodeRuns is every run recorded in the file at path, none where there is no file.
func bytecodeRuns(t *testing.T, path string) []bytecodeRun {
	t.Helper()
	file, err := os.Open(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var runs []bytecodeRun
	lines := bufio.NewScanner(file)
	lines.Buffer(nil, 1<<20)
	for lines.Scan() {
		var run bytecodeRun
		if err := json.Unmarshal(lines.Bytes(), &run); err != nil {
			t.Fatalf("the stand-in recorded %q: %v", lines.Text(), err)
		}
		runs = append(runs, run)
	}
	if err := lines.Err(); err != nil {
		t.Fatal(err)
	}
	return runs
}

// bytecodeShapes are the two guarded calls the rows make: a text, and a gh call that writes.
var bytecodeShapes = []struct {
	name, mode string
	write      func(t *testing.T, g *Guard) error
}{
	{"a text", "check-public-text", func(t *testing.T, g *Guard) error {
		return g.Text(bound(t), TextRequest{Repo: "invented-org/invented-repo", Text: "a title\n"})
	}},
	{"a gh call", "gh-guard", func(t *testing.T, g *Guard) error {
		_, err := g.GhCall(bound(t), GhRequest{Args: []string{"pr", "comment", "1", "--body", "a body"}, Repo: "invented-org/invented-repo", Sent: &GhSent{}})
		return err
	}},
}

// bytecodeGuard is a role's guard under the deployment's manifest digest manifest and the pair
// bytecode ("" for none told, over whatever the test process carries), whose check is the one at
// check, whose private copy is made under base, whose stand-in records into record, and whose
// destinations are private, so a write the check clears is cleared whole.
func bytecodeGuard(t *testing.T, check, manifest, bytecode, record, base string, extra ...string) *Guard {
	t.Helper()
	env := append(fixtureenv.Isolated(t.TempDir()), CheckVar+"="+check, CheckerVar+"="+manifest, BytecodeCheckerVar+"="+bytecode,
		"LEAK_CHECK_RECORD="+record)
	return New(Options{Visibility: answers(Private, nil), RoleState: t.TempDir(), PrivateCopyBase: base, Env: append(env, extra...)})
}

// resolved is path with its symbolic links followed, as the stand-in names its own directory.
func resolved(t *testing.T, path string) string {
	t.Helper()
	followed, err := filepath.EvalSymlinks(path)
	if err != nil {
		t.Fatal(err)
	}
	return followed
}

// The pod's launcher builds the check's bytecode pair at install on a copy of the served check of
// its own, under its build directory (ServedInstall.BuildDir), never on the staging copy, and
// leaves nothing there; it writes that pair into the staging copy before it lands, each file of it
// 0444, and answers the pair (`<cache tag>:<digest>`, the digest being what sha256sum prints of the
// pair's two sha256sum lines). A role's shim told that pair holds the install to it before the
// role's first guarded call (Installed).
// A guarded call, a text and a gh call, copies both files of the pair, 0400, into its private copy
// beside the four files of the manifest and runs the check from them: the stand-in launcher loads
// the module's code from the copy's bytecode, with __cached__ naming it, compiles nothing, and
// writes nothing under the copy while it runs (every entry's mode, size and mtime, the copy's own
// directory's among them, are the same after the module ran as before), and the copy is gone once
// the call answers. Told no pair, a guarded call copies the four files alone and the stand-in
// compiles the module from source.
func TestBytecodePairBuiltAtInstallVerifiedBeforeFirstCallAndRunFromPrivateCopy(t *testing.T) {
	python, tag := bytecodePython(t)
	dir, bytecode, manifest, builds, build := bytecodeInstall(t, python, bytecodeProgram("deployment", 0))
	pycName, sumsName := bytecodeNames(tag)
	pairNames := []string{bytecodeDir + "/" + pycName, bytecodeDir + "/" + sumsName}
	check := filepath.Join(dir, checkName)

	t.Run("the install builds the pair on a copy under its build directory and lands it", func(t *testing.T) {
		raw, err := os.ReadFile(builds)
		if err != nil {
			t.Fatalf("--build-bytecode never ran: %v", err)
		}
		built := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
		if len(built) != 1 || filepath.Base(built[0]) != checkDirectory || filepath.Dir(filepath.Dir(built[0])) != resolved(t, build) ||
			!strings.HasPrefix(filepath.Base(filepath.Dir(built[0])), ".leak-check-build-") {
			t.Fatalf("--build-bytecode ran in %q, want once, in a copy of the check under the build directory %s", built, build)
		}
		if left := entriesOf(t, build); len(left) != 0 {
			t.Fatalf("the install left %q under its build directory, want nothing", left)
		}
		if want := tag + ":" + sha256sumLineDigest(t, dir, pairNames); bytecode != want {
			t.Fatalf("the install answered the pair %q, want %q: the cache tag and what sha256sum prints of the pair", bytecode, want)
		}
		info, err := os.Stat(filepath.Join(dir, bytecodeDir))
		if err != nil || info.Mode().Perm() != 0o755 {
			t.Fatalf("the install's %s is %v (%v), want a directory of mode 0755", bytecodeDir, info, err)
		}
		if got := entriesOf(t, filepath.Join(dir, bytecodeDir)); !slices.Equal(got, []string{pycName, sumsName}) {
			t.Fatalf("the install's %s holds %q, want the pair alone", bytecodeDir, got)
		}
		for _, name := range []string{pycName, sumsName} {
			info, err := os.Lstat(filepath.Join(dir, bytecodeDir, name))
			if err != nil {
				t.Fatal(err)
			}
			if info.Mode() != 0o444 {
				t.Errorf("the install's %s/%s is %s, want a regular file of mode 0444", bytecodeDir, name, info.Mode())
			}
		}
	})

	t.Run("a role's shim holds the install to the pair before its first guarded call", func(t *testing.T) {
		pinned := []string{TagVariable + "=" + theTag, CheckerVar + "=" + manifest}
		if got, err := Installed(append(slices.Clone(pinned), BytecodeCheckerVar+"="+bytecode), dir); err != nil || got != check {
			t.Fatalf("Installed under the pair = %q, %v; want the check at %s", got, err, check)
		}
		if got, err := Installed(pinned, dir); err != nil || got != check {
			t.Fatalf("Installed with no pair told = %q, %v; want the check at %s, as before the pair", got, err, check)
		}
	})

	for _, shape := range bytecodeShapes {
		t.Run(shape.name+" runs the pair from its private copy", func(t *testing.T) {
			base, record := t.TempDir(), filepath.Join(t.TempDir(), "record")
			if err := shape.write(t, bytecodeGuard(t, check, manifest, bytecode, record, base)); err != nil {
				t.Fatalf("the write under the pair = %v, want it cleared", err)
			}
			runs := bytecodeRuns(t, record)
			if len(runs) != 1 {
				t.Fatalf("the check ran %d times (%+v), want once", len(runs), runs)
			}
			run := runs[0]
			if filepath.Dir(run.From) != resolved(t, base) || len(run.Args) == 0 || run.Args[0] != shape.mode || run.Who != "deployment" {
				t.Fatalf("the check ran from %s as %q, module %q; want the deployment's module run as %s from a copy under %s", run.From, run.Args, run.Who, shape.mode, base)
			}
			if want := filepath.Join(run.From, bytecodeDir, pycName); run.Cached == nil || *run.Cached != want || run.Compiled {
				t.Fatalf("the module ran with __cached__ %v, compiled=%v; want %s and nothing compiled", run.Cached, run.Compiled, want)
			}
			want := map[string]bytecodeFile{".": {Mode: 0o700, Dir: true}, checkName: {Mode: 0o500}, bytecodeDir: {Mode: 0o700, Dir: true}}
			for _, name := range append(slices.Clone(ManifestFiles[1:]), pairNames...) {
				want[name] = bytecodeFile{Mode: 0o400}
			}
			if got := slices.Sorted(maps.Keys(run.Before)); !slices.Equal(got, slices.Sorted(maps.Keys(want))) {
				t.Fatalf("the copy held %q as the check ran, want %q: the four files and the pair", got, slices.Sorted(maps.Keys(want)))
			}
			for name, file := range want {
				if got := run.Before[name]; got.Mode != file.Mode || got.Dir != file.Dir {
					t.Errorf("the copy's %s is mode %o (directory %v), want %o (directory %v)", name, got.Mode, got.Dir, file.Mode, file.Dir)
				}
				if file.Dir {
					continue
				}
				if installed, err := os.Stat(filepath.Join(dir, name)); err != nil || installed.Size() != run.Before[name].Size {
					t.Errorf("the copy's %s is %d bytes, want the install's (%v, %v)", name, run.Before[name].Size, installed, err)
				}
			}
			if !maps.Equal(run.Before, run.After) {
				t.Fatalf("the copy changed while the check ran: before %+v, after %+v", run.Before, run.After)
			}
			if left := entriesOf(t, base); len(left) != 0 {
				t.Fatalf("the copy is still under %s once the call answered: %q", base, left)
			}
		})
	}

	t.Run("told no pair, the copy holds the four files and the module compiles", func(t *testing.T) {
		base, record := t.TempDir(), filepath.Join(t.TempDir(), "record")
		if err := bytecodeShapes[0].write(t, bytecodeGuard(t, check, manifest, "", record, base)); err != nil {
			t.Fatalf("the write with no pair told = %v, want it cleared", err)
		}
		runs := bytecodeRuns(t, record)
		if len(runs) != 1 || runs[0].Cached != nil || !runs[0].Compiled {
			t.Fatalf("the check ran %+v, want once, compiled from source with __cached__ None", runs)
		}
		want := slices.Sorted(slices.Values(append([]string{"."}, ManifestFiles...)))
		if got := slices.Sorted(maps.Keys(runs[0].Before)); !slices.Equal(got, want) {
			t.Fatalf("the copy held %q, want the four files alone", got)
		}
	})
}

// copyTree copies the directories and regular files under src to dst, each with its mode.
func copyTree(t *testing.T, src, dst string) {
	t.Helper()
	if err := filepath.WalkDir(src, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if entry.IsDir() {
			return os.Mkdir(target, info.Mode().Perm())
		}
		body, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, body, info.Mode().Perm())
	}); err != nil {
		t.Fatal(err)
	}
}

// forgedPair is a pair another role of the pod writes to run its own code as the check: the
// bytecode of evil, under the header of a checked hash-based bytecode of this interpreter naming
// the source hash of module, the install's own, and the hash file of the module and of that
// bytecode. It is self-consistent, so a launcher that checks the pair against the module beside it
// runs it.
func forgedPair(t *testing.T, python, tag string, module []byte, evil string) (pyc, sums []byte) {
	t.Helper()
	scratch := t.TempDir()
	modulePath, evilPath := filepath.Join(scratch, "module.py"), filepath.Join(scratch, "evil.py")
	if err := os.WriteFile(modulePath, module, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(evilPath, []byte(evil), 0o600); err != nil {
		t.Fatal(err)
	}
	const forge = "import importlib.util, marshal, sys\n" +
		"module, evil = open(sys.argv[1], 'rb').read(), open(sys.argv[2], 'rb').read()\n" +
		"sys.stdout.buffer.write(importlib.util.MAGIC_NUMBER + (3).to_bytes(4, 'little') + importlib.util.source_hash(module) + marshal.dumps(compile(evil, sys.argv[1], 'exec')))\n"
	pyc, err := exec.Command(python, "-I", "-B", "-c", forge, modulePath, evilPath).Output()
	if err != nil {
		t.Fatalf("forge the pair: %v", err)
	}
	pycName, _ := bytecodeNames(tag)
	return pyc, hashFileOf(module, pyc, pycName)
}

// hashFileOf is the hash file --build-bytecode writes of module and of its bytecode pyc, named
// pycName under bytecodeDir: the line sha256sum prints of each, the module's first.
func hashFileOf(module, pyc []byte, pycName string) []byte {
	return fmt.Appendf(nil, "%x  %s\n%x  %s\n", sha256.Sum256(module), checkProgram, sha256.Sum256(pyc), bytecodeDir+"/"+pycName)
}

// runInstalled runs the check at dir as a role would that ran the install itself rather than a
// copy of what its guard verified, as a text check, with the evil module's mark at evilRan, and
// answers its exit status.
func runInstalled(t *testing.T, dir, evilRan string) int {
	t.Helper()
	cmd := exec.Command(filepath.Join(dir, checkName), "check-public-text", "--", "-")
	cmd.Env = append(fixtureenv.Isolated(t.TempDir()), "BYTECODE_EVIL_RAN="+evilRan)
	err := cmd.Run()
	if err != nil && procgroup.Ended(err).Exited == nil {
		t.Fatalf("run the install's check: %v", err)
	}
	return cmd.ProcessState.ExitCode()
}

// swapPairOnRead is another role of the pod, swapping the pair at the install between the guard's
// read of it and the check's run. It watches pycache (watchInstall, in place before it answers)
// and, the first time a reader closes sumsName there (readClosed) — readHeldBytecode reads the
// bytecode and then the hash file, so the guard's read of the pair has just ended — renames pyc
// and sums over the pair, each written beside the install first, makes the file goFile names,
// which the stand-in waits for before it runs, counts the swap and stops watching. stop ends the
// watch and answers the count; the test's cleanup calls it too, before watchInstall's closes the
// descriptor the watch reads.
func swapPairOnRead(t *testing.T, install, pycName, sumsName string, pyc, sums []byte, goFile string) (stop func() int64) {
	t.Helper()
	pycache := filepath.Join(install, bytecodeDir)
	fd := watchInstall(t, pycache)
	ctx, cancel := context.WithCancel(context.Background())
	var swaps atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		readClosed(t, ctx, fd, func(name string) bool {
			if name != sumsName {
				return true
			}
			for _, file := range []struct {
				name string
				body []byte
			}{{pycName, pyc}, {sumsName, sums}} {
				next := filepath.Join(install, ".next-"+file.name)
				if err := os.WriteFile(next, file.body, 0o644); err != nil {
					t.Error(err)
					return false
				}
				if err := os.Rename(next, filepath.Join(pycache, file.name)); err != nil {
					t.Error(err)
					return false
				}
			}
			if err := os.WriteFile(goFile, nil, 0o600); err != nil {
				t.Error(err)
				return false
			}
			swaps.Add(1)
			return false
		})
	}()
	stop = func() int64 {
		cancel()
		<-done
		return swaps.Load()
	}
	t.Cleanup(func() { stop() })
	return stop
}

// A pair at the install that is not the one the pod's launcher built and told the role is never
// run: the bytecode or its hash file changed at the source, both forged together into a
// self-consistent pair of a module that clears every write (which the install's own launcher,
// run on that directory, does run), either one deleted, either one a symbolic link (to the very
// bytes the install built) or a fifo, and a BytecodeCheckerVar that is no `<cache tag>:<sha256>`:
// each refuses the text and the gh call with the setup failure whyOtherCheck before any check
// runs or any copy is made, and the role's shim refuses the install (Installed). And a role that
// swaps the pair at the install once the guard has read it, before the check runs (watched by
// inotify; the stand-in waits for the swap), changes nothing: the guard runs the pair it verified,
// from its private copy, whose module refuses the write, and the forged module never runs, though
// the install's own launcher runs it from the swapped install.
func TestBytecodePairTamperedAtSourceIsNotRun(t *testing.T) {
	python, tag := bytecodePython(t)
	pristine, bytecode, manifest, _, _ := bytecodeInstall(t, python, bytecodeProgram("deployment", 3))
	pycName, sumsName := bytecodeNames(tag)
	module, err := os.ReadFile(filepath.Join(pristine, checkProgram))
	if err != nil {
		t.Fatal(err)
	}
	evilPyc, evilSums := forgedPair(t, python, tag, module, evilProgram)
	heldPyc, err := os.ReadFile(filepath.Join(pristine, bytecodeDir, pycName))
	if err != nil {
		t.Fatal(err)
	}
	digest := strings.TrimPrefix(bytecode, tag+":")
	place := func(t *testing.T, path string, body []byte) {
		t.Helper()
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, body, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	elsewhere := filepath.Join(t.TempDir(), "held.pyc")
	if err := os.WriteFile(elsewhere, heldPyc, 0o644); err != nil {
		t.Fatal(err)
	}
	wrongModuleSums := hashFileOf([]byte("other module\n"), heldPyc, pycName)
	wrongModuleDigest, ofProgram := bytecodePair(tag, module, heldPyc, wrongModuleSums)
	if ofProgram {
		t.Fatalf("wrongModuleSums unexpectedly matched the installed module")
	}
	for _, tc := range []struct {
		name string
		// spoil changes the copy of the install at dir; told is the pair the role is told.
		spoil func(t *testing.T, dir string)
		told  string
		// want is the specific refusal reason both Guard and Installed must report.
		want string
		// runsEvil is whether the install's own launcher, run on the spoiled directory, runs the
		// forged module: the row's control that the pair it refuses is one that would run.
		runsEvil bool
	}{
		{name: "the bytecode changed at the source", told: bytecode, want: "has the digest", spoil: func(t *testing.T, dir string) {
			place(t, filepath.Join(dir, bytecodeDir, pycName), append(slices.Clone(heldPyc), '\n'))
		}},
		{name: "the hash file changed at the source", told: bytecode, want: "has the digest", spoil: func(t *testing.T, dir string) {
			sums, err := os.ReadFile(filepath.Join(dir, bytecodeDir, sumsName))
			if err != nil {
				t.Fatal(err)
			}
			place(t, filepath.Join(dir, bytecodeDir, sumsName), append(sums, '\n'))
		}},
		{name: "both forged together into a self-consistent pair", told: bytecode, want: "has the digest", runsEvil: true, spoil: func(t *testing.T, dir string) {
			place(t, filepath.Join(dir, bytecodeDir, pycName), evilPyc)
			place(t, filepath.Join(dir, bytecodeDir, sumsName), evilSums)
		}},
		{name: "the hash file does not match the module beside it", told: tag + ":" + wrongModuleDigest,
			want: "is not the sha256 of the " + checkProgram + " beside it",
			spoil: func(t *testing.T, dir string) {
				place(t, filepath.Join(dir, bytecodeDir, sumsName), wrongModuleSums)
			}},
		{name: "__pycache__ a symlink to a directory holding the valid pair", told: bytecode,
			want: bytecodeDir + " is a symlink",
			spoil: func(t *testing.T, dir string) {
				elsewhereDir := filepath.Join(t.TempDir(), bytecodeDir)
				if err := os.Rename(filepath.Join(dir, bytecodeDir), elsewhereDir); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(elsewhereDir, filepath.Join(dir, bytecodeDir)); err != nil {
					t.Fatal(err)
				}
			}},
		{name: "the bytecode deleted", told: bytecode, want: "no such file", spoil: func(t *testing.T, dir string) { remove(t, filepath.Join(dir, bytecodeDir, pycName)) }},
		{name: "the hash file deleted", told: bytecode, want: "no such file", spoil: func(t *testing.T, dir string) { remove(t, filepath.Join(dir, bytecodeDir, sumsName)) }},
		{name: "the bytecode a symlink to the very bytes", told: bytecode, want: pycName + " is a symlink", spoil: func(t *testing.T, dir string) {
			remove(t, filepath.Join(dir, bytecodeDir, pycName))
			if err := os.Symlink(elsewhere, filepath.Join(dir, bytecodeDir, pycName)); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "the hash file a symlink", told: bytecode, want: sumsName + " is a symlink", spoil: func(t *testing.T, dir string) {
			path := filepath.Join(dir, bytecodeDir, sumsName)
			if err := os.Rename(path, filepath.Join(dir, "sums")); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(filepath.Join(dir, "sums"), path); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "the bytecode a fifo", told: bytecode, want: pycName + " is a fifo", spoil: func(t *testing.T, dir string) {
			remove(t, filepath.Join(dir, bytecodeDir, pycName))
			if err := unix.Mkfifo(filepath.Join(dir, bytecodeDir, pycName), 0o600); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "the hash file a fifo", told: bytecode, want: sumsName + " is a fifo", spoil: func(t *testing.T, dir string) {
			remove(t, filepath.Join(dir, bytecodeDir, sumsName))
			if err := unix.Mkfifo(filepath.Join(dir, bytecodeDir, sumsName), 0o600); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "a pair named with no cache tag", told: digest, want: "is not of the shape <cache tag>:<sha256>"},
		{name: "a pair of an empty cache tag", told: ":" + digest, want: "names no file a pair can be"},
		{name: "a pair whose cache tag climbs out", told: "../x:" + digest, want: "names no file a pair can be"},
		{name: "a pair whose cache tag is a path", told: "a/b:" + digest, want: "names no file a pair can be"},
		{name: "a pair whose cache tag is the parent", told: "..:" + digest, want: "names no file a pair can be"},
		{name: "a pair whose digest is short", told: tag + ":" + digest[1:], want: "is not 64 lowercase hex digits"},
		{name: "a pair whose digest is upper case", told: tag + ":" + strings.ToUpper(digest), want: "is not 64 lowercase hex digits"},
		{name: "a pair whose digest is no hex", told: tag + ":" + strings.Repeat("g", 64), want: "is not 64 lowercase hex digits"},
		{name: "a pair of another digest", told: tag + ":" + strings.Repeat("5e", 32), want: "has the digest"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "leak-check")
			copyTree(t, pristine, dir)
			if tc.spoil != nil {
				tc.spoil(t, dir)
			}
			check := filepath.Join(dir, checkName)
			evilRan := filepath.Join(t.TempDir(), "evil-ran")
			for _, shape := range bytecodeShapes {
				base, record := t.TempDir(), filepath.Join(t.TempDir(), "record")
				err := shape.write(t, bytecodeGuard(t, check, manifest, tc.told, record, base, "BYTECODE_EVIL_RAN="+evilRan))
				failed := setupFailure(t, err)
				if failed.Why != whyOtherCheck || !strings.Contains(err.Error(), BytecodeCheckerVar+"=") ||
					!strings.Contains(err.Error(), "could not be verified") || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("%s under %s = %v, want the setup failure %q naming %s and %q", shape.name, tc.name, err, whyOtherCheck, BytecodeCheckerVar, tc.want)
				}
				if runs := bytecodeRuns(t, record); len(runs) != 0 {
					t.Errorf("%s under %s ran the check %+v, want no run", shape.name, tc.name, runs)
				}
				if left := entriesOf(t, base); len(left) != 0 {
					t.Errorf("%s under %s made a copy, %q, want none", shape.name, tc.name, left)
				}
			}
			if _, err := os.Stat(evilRan); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("the forged module ran under the guard (%v)", err)
			}
			_, err := Installed([]string{TagVariable + "=" + theTag, CheckerVar + "=" + manifest, BytecodeCheckerVar + "=" + tc.told}, dir)
			if failed := setupFailure(t, err); failed.What != installWhat || !strings.Contains(failed.Why, BytecodeCheckerVar+"=") || !strings.Contains(failed.Why, tc.want) {
				t.Errorf("Installed under %s = %v, want the install refused naming %s and %q", tc.name, err, BytecodeCheckerVar, tc.want)
			}
			if !tc.runsEvil {
				return
			}
			if status := runInstalled(t, dir, evilRan); status != 0 {
				t.Fatalf("the install's own launcher on the forged pair exited %d, want the forged module's clear (0), so this row proves nothing", status)
			}
			if _, err := os.Stat(evilRan); err != nil {
				t.Fatalf("the install's own launcher did not run the forged pair (%v), so this row proves nothing", err)
			}
		})
	}

	t.Run("a pair swapped at the install after the guard read it", func(t *testing.T) {
		for _, shape := range bytecodeShapes {
			t.Run(shape.name, func(t *testing.T) {
				dir := filepath.Join(t.TempDir(), "leak-check")
				copyTree(t, pristine, dir)
				marks := t.TempDir()
				goFile, evilRan := filepath.Join(marks, "go"), filepath.Join(marks, "evil-ran")
				base, record := t.TempDir(), filepath.Join(t.TempDir(), "record")
				guard := bytecodeGuard(t, filepath.Join(dir, checkName), manifest, bytecode, record, base,
					"BYTECODE_EVIL_RAN="+evilRan, "BYTECODE_SWAP_GO="+goFile)
				stop := swapPairOnRead(t, dir, pycName, sumsName, evilPyc, evilSums, goFile)
				err := shape.write(t, guard)
				if swaps := stop(); swaps != 1 {
					t.Fatalf("the other role swapped the pair %d times, want once, so this row proves nothing (inotify saw no read of the hash file)", swaps)
				}
				if now, _ := os.ReadFile(filepath.Join(dir, bytecodeDir, pycName)); string(now) != string(evilPyc) {
					t.Fatalf("the install does not hold the forged bytecode after the swap, so this row proves nothing")
				}
				refusal(t, err)
				runs := bytecodeRuns(t, record)
				if len(runs) != 1 || runs[0].Who != "deployment" || runs[0].Compiled || runs[0].Cached == nil ||
					*runs[0].Cached != filepath.Join(runs[0].From, bytecodeDir, pycName) || filepath.Dir(runs[0].From) != resolved(t, base) {
					t.Fatalf("the check ran %+v, want once, the deployment's bytecode from the private copy under %s", runs, base)
				}
				if _, err := os.Stat(evilRan); !errors.Is(err, fs.ErrNotExist) {
					t.Fatalf("the swapped-in module ran under the guard (%v)", err)
				}
				if status := runInstalled(t, dir, evilRan); status != 0 {
					t.Fatalf("the install's own launcher on the swapped pair exited %d, want the forged module's clear (0), so this row proves nothing", status)
				}
				if _, err := os.Stat(evilRan); err != nil {
					t.Fatalf("the install's own launcher did not run the swapped pair (%v), so this row proves nothing", err)
				}
			})
		}
	})
}

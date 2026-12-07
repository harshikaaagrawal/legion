//go:build linux

package leakguard

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/leakguard/leakguardtest"
	"github.com/sjawhar/legion/daemon/internal/procgroup"
)

// buildBytecodeLauncher is a stand-in launcher whose --help names both shapes and --build-bytecode
// and whose --build-bytecode runs buildBody with $here set to the launcher's own directory.
func buildBytecodeLauncher(buildBody string) string {
	const help = "# Usage: check-public-text FILE..., --commits REV..., --tree DIR, gh-guard ARGS, or REMOTE URL.\n# --build-bytecode builds the bytecode.\n"
	return "#!/bin/sh\n" +
		"here=\"$(dirname \"$0\")\"\n" +
		"if [ \"$1\" = --help ]; then\n" +
		"  printf '%s' " + shQuote(help) + "\n" +
		"  exit 1\n" +
		"fi\n" +
		"if [ \"$1\" = --build-bytecode ]; then\n" +
		buildBody + "\n" +
		"fi\n" +
		"exit 0\n"
}

// TestBytecodePairInstallPaths covers buildServedBytecode's paths: a --build-bytecode run that
// leaves no __pycache__ lands the install without a pair; one that exits non-zero, leaves anything
// but a directory at __pycache__, or leaves one holding anything but one pair of the module beside
// it fails the install and leaves the directory as it was, into an empty place and over an install
// (refusedInstallLeavesTheDirectoryAsItWas); and ServedInstall.Start starts both the --help run
// and the --build-bytecode run, each on the install's own copy under ServedInstall.BuildDir. No
// install leaves anything under its build directory.
func TestBytecodePairInstallPaths(t *testing.T) {
	const cacheTag = "cpython-313"
	pycName, sumsName := bytecodeNames(cacheTag)
	pycBytes := []byte("synthetic checked hash-based bytecode\n")
	program := []byte(leakguardtest.Program)
	sumsBytes := hashFileOf(program, pycBytes, pycName)
	wantDigest, ofProgram := bytecodePair(cacheTag, program, pycBytes, sumsBytes)
	if !ofProgram {
		t.Fatalf("valid test pair failed bytecodePair check")
	}

	fixtures := t.TempDir()
	validDir := filepath.Join(fixtures, "valid-pycache")
	if err := os.Mkdir(validDir, 0o755); err != nil {
		t.Fatal(err)
	}
	validPyc := filepath.Join(validDir, pycName)
	validSums := filepath.Join(validDir, sumsName)
	if err := os.WriteFile(validPyc, pycBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(validSums, sumsBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	badSums := filepath.Join(fixtures, "bad.sha256")
	if err := os.WriteFile(badSums, hashFileOf([]byte("another module\n"), pycBytes, pycName), 0o644); err != nil {
		t.Fatal(err)
	}

	// The shell a row's --build-bytecode runs to make __pycache__, and to put into it, as name, a
	// copy of the file at from or a symbolic link to it.
	const mkdir = `mkdir "$here/__pycache__"; `
	copyIn := func(from, name string) string {
		return "cp " + shQuote(from) + ` "$here/__pycache__/` + name + `"; `
	}
	linkIn := func(from, name string) string {
		return "ln -s " + shQuote(from) + ` "$here/__pycache__/` + name + `"; `
	}
	validPair := mkdir + copyIn(validPyc, pycName) + copyIn(validSums, sumsName)

	t.Run("missing __pycache__ after exit 0 lands the install without a pair", func(t *testing.T) {
		dir, build := filepath.Join(t.TempDir(), "leak-check"), t.TempDir()
		body := served(t, wholeCheck(t, buildBytecodeLauncher("exit 0")))
		got, err := InstallServed(bound(t), ServedInstall{Dir: dir, BuildDir: build, Tag: theTag, Body: body, Start: procgroup.NoReaper})
		if err != nil || got != "" {
			t.Fatalf("InstallServed = %q, %v; want empty pair and nil error", got, err)
		}
		if _, err := os.Lstat(filepath.Join(dir, bytecodeDir)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("installed dir has %s (%v), want none", bytecodeDir, err)
		}
		if gotTag := recordedTag(t, dir); gotTag != theTag+"\n" {
			t.Errorf("recorded tag = %q, want %q", gotTag, theTag+"\n")
		}
		if left := entriesOf(t, build); len(left) != 0 {
			t.Errorf("the install left %q under its build directory, want nothing", left)
		}
	})

	for _, tc := range []struct {
		name, buildBody, want string
	}{
		{
			name:      "non-zero exit from --build-bytecode",
			buildBody: `echo 'bytecode compiler failed' >&2; exit 42`,
			want:      "--build-bytecode exited 42: bytecode compiler failed",
		},
		{
			name:      "regular file at __pycache__",
			buildBody: `printf 'not a dir' > "$here/__pycache__"; exit 0`,
			want:      "is no directory",
		},
		{
			name:      "fifo at __pycache__",
			buildBody: `mkfifo "$here/__pycache__"; exit 0`,
			want:      "is no directory",
		},
		{
			name:      "symlink at __pycache__ pointing at a real directory with a valid pair",
			buildBody: `ln -s ` + shQuote(validDir) + ` "$here/__pycache__"; exit 0`,
			want:      "is a symlink",
		},
		{
			name:      "empty __pycache__",
			buildBody: mkdir + `exit 0`,
			want:      "built no one bytecode pair",
		},
		{
			name:      "only one file in __pycache__",
			buildBody: mkdir + copyIn(validSums, sumsName) + `exit 0`,
			want:      "built no one bytecode pair",
		},
		{
			name:      "three files in __pycache__",
			buildBody: validPair + `touch "$here/__pycache__/extra"; exit 0`,
			want:      "built no one bytecode pair",
		},
		{
			name:      "symlink at bytecode file",
			buildBody: mkdir + linkIn(validPyc, pycName) + copyIn(validSums, sumsName) + `exit 0`,
			want:      pycName + " is a symlink",
		},
		{
			name:      "subdirectory at bytecode file",
			buildBody: `mkdir -p "$here/__pycache__/` + pycName + `"; ` + copyIn(validSums, sumsName) + `exit 0`,
			want:      pycName + " is a directory",
		},
		{
			name:      "symlink at hash file",
			buildBody: mkdir + copyIn(validPyc, pycName) + linkIn(validSums, sumsName) + `exit 0`,
			want:      sumsName + " is a symlink",
		},
		{
			name:      "invalid cache tag with dot-dot",
			buildBody: mkdir + `touch "$here/__pycache__/public_leak_check...bad.pyc" "$here/__pycache__/public_leak_check...bad.sha256"; exit 0`,
			want:      "built no one bytecode pair",
		},
		{
			name:      "invalid cache tag with disallowed character",
			buildBody: mkdir + `touch "$here/__pycache__/public_leak_check.bad@tag.pyc" "$here/__pycache__/public_leak_check.bad@tag.sha256"; exit 0`,
			want:      "built no one bytecode pair",
		},
		{
			name:      "mismatched hash file for the built module",
			buildBody: mkdir + copyIn(validPyc, pycName) + copyIn(badSums, sumsName) + `exit 0`,
			want:      "is not the sha256 of the " + checkProgram + " beside it",
		},
	} {
		refusedInstallLeavesTheDirectoryAsItWas(t, tc.name, served(t, wholeCheck(t, buildBytecodeLauncher(tc.buildBody))), tc.want, strings.Contains)
	}

	t.Run("ServedInstall.Start wraps both --help and --build-bytecode", func(t *testing.T) {
		validBody := served(t, wholeCheck(t, buildBytecodeLauncher(validPair+`exit 0`)))
		t.Run("records both calls in order", func(t *testing.T) {
			dir, build := filepath.Join(t.TempDir(), "leak-check"), t.TempDir()
			var seen []*exec.Cmd
			var doneStates []*os.ProcessState
			start := func(cmd *exec.Cmd) (func(), error) {
				seen = append(seen, cmd)
				return func() { doneStates = append(doneStates, cmd.ProcessState) }, cmd.Start()
			}
			got, err := InstallServed(bound(t), ServedInstall{Dir: dir, BuildDir: build, Tag: theTag, Body: validBody, Start: start})
			if err != nil {
				t.Fatalf("InstallServed = %v", err)
			}
			if want := cacheTag + ":" + wantDigest; got != want {
				t.Fatalf("InstallServed pair = %q, want %q", got, want)
			}
			if len(seen) != 2 || !slices.Equal(seen[0].Args[1:], []string{"--help"}) || !slices.Equal(seen[1].Args[1:], []string{"--build-bytecode"}) {
				t.Fatalf("starter saw %q, want --help then --build-bytecode", seen)
			}
			for _, run := range seen {
				if !within(run.Path, build) || !within(run.Dir, build) {
					t.Fatalf("%s ran %s in %s, want both under the build directory %s", run.Args[1], run.Path, run.Dir, build)
				}
			}
			if len(doneStates) != 2 || doneStates[0] == nil || doneStates[0].ExitCode() != 1 || doneStates[1] == nil || doneStates[1].ExitCode() != 0 {
				t.Errorf("done callbacks saw %v, want exit 1 for --help and exit 0 for --build-bytecode", doneStates)
			}
		})
		t.Run("a starter refusal on --build-bytecode fails the install", func(t *testing.T) {
			dir, build := filepath.Join(t.TempDir(), "leak-check"), t.TempDir()
			calls := 0
			refused := errors.New("starter refused --build-bytecode")
			start := func(cmd *exec.Cmd) (func(), error) {
				calls++
				if calls == 2 {
					return nil, refused
				}
				return func() {}, cmd.Start()
			}
			got, err := InstallServed(bound(t), ServedInstall{Dir: dir, BuildDir: build, Tag: theTag, Body: validBody, Start: start})
			if !errors.Is(err, refused) || got != "" {
				t.Fatalf("InstallServed = %q, %v; want error wrapping %v", got, err, refused)
			}
			if calls != 2 {
				t.Errorf("starter called %d times, want 2 (--help then --build-bytecode)", calls)
			}
			if _, err := os.Lstat(dir); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("refused install left %s (%v)", dir, err)
			}
			if left := leftovers(t, dir); len(left) != 0 {
				t.Errorf("refused install left %v beside %s", left, dir)
			}
			if left := entriesOf(t, build); len(left) != 0 {
				t.Errorf("refused install left %q under its build directory", left)
			}
		})
	})
}

// within is whether path is root or a path under it, by text.
func within(path, root string) bool {
	rel, err := filepath.Rel(root, path)
	return err == nil && filepath.IsLocal(rel)
}

// Another role of the pod writes a forged pair into the install's staging copy as the check starts
// building its bytecode, and again once the build has exited, before the install reads what it
// built: a checked hash-based bytecode of this interpreter naming the real module's
// source hash, of a module that clears every write, and the hash file of the module and of it, so
// bytecodePair holds it to be of the module and the check's own launcher runs it. It is never the
// pair the launcher tells: the install builds on a copy of its own under ServedInstall.BuildDir,
// and writes the bytes it built over whatever the staging holds. So the install answers the
// build's pair and lands it byte for byte, a role's shim holds the install to it (Installed), and
// a guarded call runs it, never the forged module.
func TestBytecodePairForgedIntoTheStagingDuringTheBuildIsNotTheToldPair(t *testing.T) {
	python, tag := bytecodePython(t)
	pycName, sumsName := bytecodeNames(tag)
	program := bytecodeProgram("deployment", 0)
	evilPyc, evilSums := forgedPair(t, python, tag, []byte(program), evilProgram)
	forgedDigest, ofProgram := bytecodePair(tag, []byte(program), evilPyc, evilSums)
	if !ofProgram {
		t.Fatal("bytecodePair holds the forged pair to be of no module, so it is a malformed file and not a forgery")
	}
	parent, build := t.TempDir(), t.TempDir()
	dir := filepath.Join(parent, "leak-check")
	// The other role's writes, made as the --build-bytecode run starts and again once its wait has
	// read its exit, before the install reads what the run built, and the pair that run built, read
	// at that same moment.
	var buildRuns []*exec.Cmd
	var builtPyc, builtSums []byte
	var builtErr, forgedErr error
	forge := func(staging string) error {
		pycache := filepath.Join(staging, bytecodeDir)
		if err := os.MkdirAll(pycache, 0o755); err != nil {
			return err
		}
		for name, body := range map[string][]byte{pycName: evilPyc, sumsName: evilSums} {
			path := filepath.Join(pycache, name)
			if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
			if err := os.WriteFile(path, body, 0o644); err != nil {
				return err
			}
		}
		return nil
	}
	start := func(cmd *exec.Cmd) (func(), error) {
		if !slices.Contains(cmd.Args[1:], "--build-bytecode") {
			return func() {}, cmd.Start()
		}
		buildRuns = append(buildRuns, cmd)
		staging, err := stagingCopy(parent)
		if err != nil {
			return nil, err
		}
		if err := forge(staging); err != nil {
			return nil, err
		}
		return func() {
			builtPyc, builtSums, builtErr = builtPair(cmd, tag)
			forgedErr = forge(staging)
		}, cmd.Start()
	}
	told, err := InstallServed(bound(t), ServedInstall{Dir: dir, BuildDir: build, Tag: theTag, Body: bytecodeServed(t, python, program, filepath.Join(t.TempDir(), "builds")), Start: start})
	if err != nil || len(buildRuns) != 1 || builtErr != nil || forgedErr != nil {
		t.Fatalf("install = %q, %v, after %d build runs (the build's pair read: %v; the forgery after the run: %v); want the install to land over the forged pair", told, err, len(buildRuns), builtErr, forgedErr)
	}
	manifest, check := sha256sumLineDigest(t, dir, ManifestFiles), filepath.Join(dir, checkName)

	t.Run("the pair told and landed is the build's, not the forged one", func(t *testing.T) {
		if told == tag+":"+forgedDigest {
			t.Fatalf("the install told the forged pair %q", told)
		}
		pyc, err := os.ReadFile(filepath.Join(dir, bytecodeDir, pycName))
		if err != nil {
			t.Fatal(err)
		}
		sums, err := os.ReadFile(filepath.Join(dir, bytecodeDir, sumsName))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(pyc, builtPyc) || !bytes.Equal(sums, builtSums) || bytes.Equal(pyc, evilPyc) || bytes.Equal(sums, evilSums) {
			t.Fatalf("the install landed a pair other than the one the build made, or the forged one")
		}
		if digest, ofProgram := bytecodePair(tag, []byte(program), pyc, sums); told != tag+":"+digest || !ofProgram {
			t.Fatalf("the install told %q, want the landed pair %s:%s, of the module (%v)", told, tag, digest, ofProgram)
		}
		if got := entriesOf(t, filepath.Join(dir, bytecodeDir)); !slices.Equal(got, []string{pycName, sumsName}) {
			t.Fatalf("the install's %s holds %q, want the pair alone", bytecodeDir, got)
		}
		env := []string{TagVariable + "=" + theTag, CheckerVar + "=" + manifest, BytecodeCheckerVar + "=" + told}
		if got, err := Installed(env, dir); err != nil || got != check {
			t.Fatalf("Installed under the told pair = %q, %v; want the check at %s", got, err, check)
		}
	})

	t.Run("a guarded call under the told pair runs the build's pair", func(t *testing.T) {
		evilRan := filepath.Join(t.TempDir(), "evil-ran")
		for _, shape := range bytecodeShapes {
			base, record := t.TempDir(), filepath.Join(t.TempDir(), "record")
			if err := shape.write(t, bytecodeGuard(t, check, manifest, told, record, base, "BYTECODE_EVIL_RAN="+evilRan)); err != nil {
				t.Fatalf("%s under the told pair = %v, want it cleared", shape.name, err)
			}
			if runs := bytecodeRuns(t, record); len(runs) != 1 || runs[0].Who != "deployment" || runs[0].Compiled || runs[0].Cached == nil {
				t.Fatalf("%s ran the check %+v, want once, the deployment's module from its bytecode", shape.name, runs)
			}
		}
		if _, err := os.Stat(evilRan); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("the forged module ran under the guard (%v)", err)
		}
	})
}

// Another role of the pod renames a launcher of its own over the staging copy's
// public-leak-check.sh when the install asks to start its first run of the check, before --help
// runs: a script that leaves a mark, prints a usage naming both shapes and --build-bytecode, and
// exits 1. The install runs nothing from the staging copy, so that launcher never runs, and the
// install answers the pair its own copy built, read beside the --build-bytecode run's launcher,
// and lands it byte for byte. The swapped launcher lands with it, and a role's shim under the
// served check's manifest digest refuses that install. TestBytecodePairInstallPaths holds both
// runs to the install's own copy under ServedInstall.BuildDir.
func TestBytecodePairStagedLauncherSwappedBeforeTheRunsNeverRuns(t *testing.T) {
	python, tag := bytecodePython(t)
	pycName, sumsName := bytecodeNames(tag)
	program := bytecodeProgram("deployment", 0)
	body := bytecodeServed(t, python, program, filepath.Join(t.TempDir(), "builds"))
	members := membersOf(t, body)
	manifest, err := Manifest(func(name string) ([]byte, error) {
		member, ok := members[name]
		if !ok {
			return nil, fs.ErrNotExist
		}
		return []byte(member.body), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	parent, build := t.TempDir(), t.TempDir()
	dir, mark := filepath.Join(parent, "leak-check"), filepath.Join(t.TempDir(), "swapped-ran")
	swapped := "#!/bin/sh\n: >" + shQuote(mark) + "\n" +
		"echo '# Usage: check-public-text FILE..., gh-guard ARGS, or REMOTE URL. --build-bytecode builds the bytecode.'\n" +
		"exit 1\n"
	// The other role's swap, made when the install asks to start its first run, and the pair the
	// --build-bytecode run built, read once its wait has read its exit.
	var runs []*exec.Cmd
	var builtPyc, builtSums []byte
	var swapErr, builtErr error
	start := func(cmd *exec.Cmd) (func(), error) {
		runs = append(runs, cmd)
		if len(runs) == 1 {
			if swapErr = swapStagedLauncher(parent, swapped); swapErr != nil {
				return nil, swapErr
			}
		}
		if !slices.Contains(cmd.Args[1:], "--build-bytecode") {
			return func() {}, cmd.Start()
		}
		return func() {
			builtPyc, builtSums, builtErr = builtPair(cmd, tag)
		}, cmd.Start()
	}
	told, err := InstallServed(bound(t), ServedInstall{Dir: dir, BuildDir: build, Tag: theTag, Body: body, Start: start})
	if err != nil || swapErr != nil || builtErr != nil {
		t.Fatalf("install = %q, %v (the swap: %v; the build's pair read: %v); want the install to land", told, err, swapErr, builtErr)
	}
	if _, err := os.Lstat(mark); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the launcher another role swapped into the staging copy ran (%v)", err)
	}
	digest, ofProgram := bytecodePair(tag, []byte(program), builtPyc, builtSums)
	if !ofProgram || told != tag+":"+digest {
		t.Fatalf("the install told %q, want the pair its own copy built, %s:%s (of the module: %v)", told, tag, digest, ofProgram)
	}
	for name, built := range map[string][]byte{pycName: builtPyc, sumsName: builtSums} {
		if landed, err := os.ReadFile(filepath.Join(dir, bytecodeDir, name)); err != nil || !bytes.Equal(landed, built) {
			t.Fatalf("the install's %s/%s is not the pair its own copy built (%v)", bytecodeDir, name, err)
		}
	}
	if launcher, err := os.ReadFile(filepath.Join(dir, checkName)); err != nil || string(launcher) != swapped {
		t.Fatalf("the install's %s is not the swapped launcher (%v), so the refusal below proves nothing", checkName, err)
	}
	landed := sha256sumLineDigest(t, dir, ManifestFiles)
	if landed == manifest {
		t.Fatalf("the install with the swapped launcher has the served check's manifest digest %s", manifest)
	}
	_, err = Installed([]string{TagVariable + "=" + theTag, CheckerVar + "=" + manifest, BytecodeCheckerVar + "=" + told}, dir)
	if failed := setupFailure(t, err); failed.What != installWhat || !strings.Contains(failed.Why, "has the manifest digest "+landed) {
		t.Fatalf("Installed under the served check's manifest digest = %v, want the install refused for the swapped launcher's digest %s", err, landed)
	}
}

// stagingCopy is the path of the one staging copy beside the install under parent, as another role
// of the pod finds it, or an error naming what it found instead.
func stagingCopy(parent string) (string, error) {
	staging, err := filepath.Glob(filepath.Join(parent, ".leak-check-install-*"))
	if err != nil || len(staging) != 1 {
		return "", fmt.Errorf("the other role found the staging copies %q (%v), want one", staging, err)
	}
	return staging[0], nil
}

// builtPair is the bytecode and hash file of tag that a --build-bytecode run of cmd built beside
// cmd.Path, or the error of the first read that failed.
func builtPair(cmd *exec.Cmd, tag string) (pyc, sums []byte, err error) {
	pycName, sumsName := bytecodeNames(tag)
	pycache := filepath.Join(filepath.Dir(cmd.Path), bytecodeDir)
	pyc, err = os.ReadFile(filepath.Join(pycache, pycName))
	if err == nil {
		sums, err = os.ReadFile(filepath.Join(pycache, sumsName))
	}
	return pyc, sums, err
}

// swapStagedLauncher is another role of the pod renaming launcher over the launcher of the one
// staging copy beside the install under parent.
func swapStagedLauncher(parent, launcher string) error {
	staging, err := stagingCopy(parent)
	if err != nil {
		return err
	}
	written := filepath.Join(parent, "swapped-launcher")
	if err := os.WriteFile(written, []byte(launcher), 0o755); err != nil {
		return err
	}
	return os.Rename(written, filepath.Join(staging, checkName))
}

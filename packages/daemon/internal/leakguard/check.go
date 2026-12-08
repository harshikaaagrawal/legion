package leakguard

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/sjawhar/envoy/programfile"

	"github.com/sjawhar/legion/daemon/internal/lookpath"
	"github.com/sjawhar/legion/daemon/internal/procgroup"
	"github.com/sjawhar/legion/daemon/internal/rolefile"
)

// The exit statuses the shared public leak check documents. Anything else is a setup failure: a
// status this package does not know is a check it does not understand, and a write it has not
// cleared.
//
// The first three are exported because they are the vocabulary a command that stands in for the
// check exits with as well — `legion leak-check`, which a pre-push hook runs — and a second copy
// of the three numbers is one an edit here would silently part from. StatusWantsStdin stays
// unexported: it is a step of the gh shape's own handshake (Guard.askAgain), never a status this
// package answers a caller with. `legion leak-check` also exits StatusSetupFailure for a
// destination GitHub answers 404 for (a *NotFound), a write it has not cleared either.
const (
	StatusClean        = 0 // the write is clean
	StatusSetupFailure = 2 // a check could not run or finish, or a 404 for the destination
	StatusRefused      = 3 // the write names something private
	checkWantsStdin    = 4 // the gh call reads standard input; buffer it and ask again
)

// WhyNoCheck is the setup failure of a call that found no shared check at all. It is exported
// so that a caller that resolves the machine's check itself, and finds none, refuses the call
// with the same words before the guard is handed any check.
const WhyNoCheck = "the shared public leak check could not be found"

// whyOtherCheck is the setup failure of a call whose check is found and is not the deployment's
// (CheckerVar): its manifest digest (Manifest) is another one, or cannot be read.
const whyOtherCheck = "the shared public leak check found is not the one the deployment names"

// CheckVar is the environment variable that names the shared check, the first place Resolve
// looks. It is exported because the daemon tells a pane the check it resolved under this name
// (runtime/tmux's panePairs), the Kubernetes runtime tells every role's container the copy the
// pod's launcher installed under it (runtime/sandbox's mainEnvironment, which owns the name
// against an operator's own value), the shim names that install under it for everything it
// starts where the environment names none (internal/shim's spawnOnce, through Installed), and a
// second copy of the string in any of them is one an edit here would silently part from.
const CheckVar = "PUBLIC_LEAK_CHECK"

// checkName is the shared check's file name, which is how it is found on PATH.
const checkName = "public-leak-check.sh"

// pointerFile is the path of the file that names the check, under the configuration home: the
// last place Resolve looks.
const pointerFile = "public-leak-check/path"

// Resolve is the shared public leak check's path, found the way the check itself says to find
// it: CheckVar, then public-leak-check.sh on PATH, then the pointer file under the
// configuration home, whose content is the path of the script. The guard's own Check option
// stands in front of all three: a caller that resolves the check itself hands it there, and a
// test hands the guard a stand-in. Where none of the three names a check at all — CheckVar unset,
// nothing of the check's name on any PATH entry, and no pointer file — the error is a noneNamed,
// which sharedCheck reads apart from a broken setup (brokenCheck): a check that is named and is
// no executable file, a file of the check's name on PATH that is no executable, and a pointer file
// that cannot be read or names nothing.
//
// A file of the check's name on PATH that does not run hides nothing behind it: the pointer file
// is still read, and a check it names is the answer. For a dangling link or a directory there,
// that is the check's own pre-push hook's order too, since its `command -v` finds nothing. For a
// file with no execute bit, the hook's `command -v` finds it and the hook refuses, where the guard
// runs the pointer's check: each either runs a check or refuses. The unusable PATH file is the
// answer only where nothing else names a check.
//
// Every call resolves again, and no answer is kept. The check is published often, and a guard
// that resolved one copy at start would keep running it: a text the current check refuses would
// pass, which is the one failure this package exists to prevent.
func (g *Guard) Resolve() (string, error) {
	if g.opts.Check != "" {
		return found(g.opts.Check, "the guard's own Check option")
	}
	env := g.base()
	if named := value(env, CheckVar); named != "" {
		return found(named, CheckVar)
	}
	searchPath := value(env, "PATH")
	if onPath, ok := lookpath.On(searchPath, checkName); ok {
		return onPath, nil
	}
	nothingElse := func(none error) error {
		if there := unusableOnPath(searchPath); there != "" {
			return brokenCheck{path: there, error: fmt.Errorf("%s names none, %s on PATH is no executable file, and no pointer file names a check", CheckVar, shownText(there))}
		}
		return noneNamed{none}
	}
	config := value(env, "XDG_CONFIG_HOME")
	if config == "" {
		if home := value(env, "HOME"); home != "" {
			config = filepath.Join(home, ".config")
		}
	}
	if config == "" {
		return "", nothingElse(errors.New(CheckVar + " names none, " + checkName + " is on no PATH entry, and there is no configuration home to read a pointer file from"))
	}
	pointer := filepath.Join(config, pointerFile)
	content, err := os.ReadFile(pointer)
	if err != nil {
		err = fmt.Errorf("%s names none, %s is on no PATH entry, and the pointer file %s could not be read: %w", CheckVar, checkName, shownText(pointer), withoutPath(err))
		if _, statErr := os.Lstat(pointer); errors.Is(statErr, fs.ErrNotExist) {
			return "", nothingElse(err)
		}
		return "", brokenCheck{path: pointer, error: err}
	}
	named := strings.TrimSpace(string(content))
	if named == "" {
		return "", brokenCheck{path: pointer, error: fmt.Errorf("the pointer file %s names no check", shownText(pointer))}
	}
	return found(named, "the pointer file "+shownText(pointer))
}

// unusableOnPath is the first file of the check's name on an entry of searchPath that lookpath.On
// passed over — a dangling link, a file with no execute bit, a directory — or "" where no entry
// holds anything of that name. lookpath.On reads the entries it searches, absolute and non-empty,
// so this reads the same ones. Such a file is somebody's install of the check that does not run,
// which is a broken setup and not a check named nowhere.
func unusableOnPath(searchPath string) string {
	for _, dir := range filepath.SplitList(searchPath) {
		if dir == "" || !filepath.IsAbs(dir) {
			continue
		}
		candidate := filepath.Join(dir, checkName)
		if _, err := os.Lstat(candidate); err == nil {
			return candidate
		}
	}
	return ""
}

// noneNamed is Resolve's answer where no place it looks names a check at all, as against a broken
// setup (brokenCheck), which is broken whatever the deployment runs.
type noneNamed struct{ error }

func (n noneNamed) Unwrap() error { return n.error }

// NoneNamed is whether err, an answer of Resolve, is that no place names a check at all: the one
// answer under which a deployment that names no checker runs a write with no shared check
// (sharedCheck). The tmux runtime reads it to say nothing at a launch where that is so.
func NoneNamed(err error) bool {
	var none noneNamed
	return errors.As(err, &none)
}

// brokenCheck is Resolve's answer where something names or holds a check that does not run: the
// path a variable, an option or a pointer file names is not there or is no executable file
// (found), a file of the check's name on PATH is no executable and nothing else names a check
// (unusableOnPath), or the pointer file cannot be read or names nothing. path is that path, or the
// pointer file's. Each refuses every write the guard runs over, whatever the deployment runs; a
// push through the pre-push hook that can only write to a local path is cleared before Resolve is
// asked (Guard.StaysLocal), and an in-process Guard.Push still asks it.
type brokenCheck struct {
	path string
	error
}

func (b brokenCheck) Unwrap() error { return b.error }

// BrokenAt is the path err, an answer of Resolve, names where the setup is broken (brokenCheck).
// The tmux runtime tells a pane that path as CheckVar, so the pane's `legion gh` refuses its
// writes as the daemon's own guard would, though the pane cannot read the place that named it: the
// path is not there, or it is no executable file (found), and either refuses every write the
// pane's guard runs over. A pane's git and jj run no leak guard at all (docs/deployment.md).
func BrokenAt(err error) (string, bool) {
	var broken brokenCheck
	if errors.As(err, &broken) {
		return broken.path, true
	}
	return "", false
}

// sharedRun is the shared check one write runs, as sharedCheck answers it. path is what the write's
// shape runs: the launcher of the private copy under a deployment's manifest digest, the check
// Resolve found under none, and "" where no shared check runs. program is the
// public_leak_check.py the digest covered, nil under no digest. dir is the private copy's
// directory, "" where there is none.
type sharedRun struct {
	path    string
	program []byte
	dir     string
}

// remove removes the private copy, where there is one. Every entry point defers it as soon as
// sharedCheck answers, so the copy goes whatever the check answered: cleared, refused, a setup
// failure, or a run the caller's bound stopped. A copy a killed process leaves stays where it was
// made (privateCopy): in the role's own private directory, which the role's launcher clears before
// it starts the role's next generation (internal/launcher's writeFiles), under /tmp where that
// directory is not there, or under the caller's Options.PrivateCopyBase. The copy's own user can
// write each of those, so removal follows no link and waits on no fifo (rolefile.RemoveTree).
func (r sharedRun) remove() {
	if r.dir != "" {
		_ = rolefile.RemoveTree(r.dir)
	}
}

// sharedCheck is the shared check a write of what runs (Resolve), or a sharedRun with no path and
// no error where none is named and the environment names no deployment checker (CheckerVar): a
// deployment that runs no shared leak check of its own (Setting.Configured) refuses no write for
// the check's absence, and the write gets the rest of the guard, the visibility read and the
// private-name pass. Under a deployment that names one, and wherever a check is named but cannot
// be resolved, the answer is the setup failure WhyNoCheck, which refuses the write.
//
// Under a deployment's manifest digest the check found must be that check too: the manifest digest
// of its four files (readHeldCheck: the launcher script, the program, the must-pass lines and the
// README beside it) must be CheckerVar, or the answer is the setup failure whyOtherCheck, naming
// both digests. The write then runs those very bytes, written into a copy only this role can reach
// (privateCopy, under the role's private directory, /tmp where that is not there, or the caller's
// Options.PrivateCopyBase), and never the directory they were read from: a pod's install is on
// the issue's scratch, which every role of the pod can write, since they all run as one user, so
// a file replaced there between the read and the run would otherwise be the check that judges the
// write. So a role runs every write the guard runs over under the one check its deployment named,
// whatever PUBLIC_LEAK_CHECK, PATH or the pointer file found, and a launcher script edited beside
// an unchanged program is another check. A push through the pre-push hook that can only write to a
// local path runs no check: the hook clears it first (Guard.StaysLocal); an in-process Guard.Push
// still runs the check.
//
// Where the role is told the pair its pod's install built (BytecodeCheckerVar), the check found
// must hold that pair too, built from the program the manifest digest just held
// (readHeldBytecode), or the answer is the setup failure whyOtherCheck. The pair's bytes, as that
// one read took them, go into the private copy beside the four files, so the check loads its code
// from them and compiles no source, and a pair another role of the pod wrote or changed after the
// read is never the one that runs.
//
// With no digest told there is nothing to hold the check to, and the write runs the check where
// Resolve found it, as it did before the deployment's setting existed: a tmux pane's check in its
// operator's own home, or a pod of a deployment that names none.
func (g *Guard) sharedCheck(what string) (sharedRun, error) {
	base := g.base()
	checker := value(base, CheckerVar)
	check, err := g.Resolve()
	if err != nil {
		if NoneNamed(err) && checker == "" {
			return sharedRun{}, nil
		}
		return sharedRun{}, &SetupFailure{What: what, Why: WhyNoCheck, Err: err}
	}
	if checker == "" {
		return sharedRun{path: check}, nil
	}
	held, err := readHeldCheck(check)
	switch {
	case err != nil:
		return sharedRun{}, &SetupFailure{What: what, Why: whyOtherCheck,
			Err: fmt.Errorf("%s=%s, and the manifest of the check at %s could not be read: %w", CheckerVar, checker, shownText(check), err)}
	case !strings.EqualFold(held.digest, checker):
		return sharedRun{}, &SetupFailure{What: what, Why: whyOtherCheck,
			Err: fmt.Errorf("%s=%s, and the check at %s has the manifest digest %s", CheckerVar, checker, shownText(check), held.digest)}
	}
	if bytecode := value(base, BytecodeCheckerVar); bytecode != "" {
		pair, err := readHeldBytecode(held.dir, bytecode, held.files[checkProgram])
		if err != nil {
			return sharedRun{}, &SetupFailure{What: what, Why: whyOtherCheck,
				Err: fmt.Errorf("%s=%s, and the bytecode pair of the check at %s could not be verified: %w", BytecodeCheckerVar, shownText(bytecode), shownText(check), err)}
		}
		held.bytecode = pair
	}
	dir, err := held.privateCopy(g.privateBase, g.privateFallback)
	if err != nil {
		return sharedRun{}, &SetupFailure{What: what, Why: "the shared public leak check could not be copied where only this role can reach it",
			Err: fmt.Errorf("the check at %s, of the manifest digest %s=%s: %w", shownText(check), CheckerVar, checker, err)}
	}
	return sharedRun{path: filepath.Join(dir, checkName), program: held.files[checkProgram], dir: dir}, nil
}

// PrivateCopyBase is where a guard under a deployment's digest makes the copy of the check it runs
// (privateCopy): in an issue pod, a role's own memory-backed private directory, which
// `legion launcher role-init` binds back at this path inside that role's own mount namespace alone
// (internal/launcher's FixedRoot and RolePrivateDir), so no other role of the pod reaches it,
// though every role runs as one user; the controller's pod mounts its one role's there. It is
// spelled here because internal/launcher imports this package, and internal/launcher's layout test
// holds it to the layout's names.
const PrivateCopyBase = "/var/run/legion/private"

// RoleStateBase is where a guard keeps a repository's private or internal visibility answer for
// privateVisibilityBound (keepVisibility): in an issue pod, the role's own memory-backed state
// directory, which `legion launcher role-init` binds back at this path inside that role's own
// mount namespace alone (internal/launcher's FixedRoot and RoleStateDir), so no other role of the
// pod reaches it, though every role runs as one user; the controller's pod mounts its one role's
// there. It lasts the pod's life and is not cleared per generation. It is spelled here because
// internal/launcher imports this package, and internal/launcher's layout test holds it to the
// layout's names.
const RoleStateBase = "/var/run/legion/state"

// privateCopyFallback is where the copy is made where PrivateCopyBase does not exist: /tmp itself,
// which role-init also gives each role of an issue pod as a directory of its own. Neither TMPDIR
// nor XDG_STATE_HOME is read for it: a pod tells its roles a TMPDIR and a state home on the issue's
// scratch (internal/runtime/sandbox's roleEnvironment), which every role writes, and which is where
// the install itself is. On a machine with neither directory of a pod — a tmux pane's — /tmp is
// shared, and the copy's 0700 directory keeps out every other user, though not another process of
// the same one.
const privateCopyFallback = "/tmp"

// copyBase is the directory the private copy is made under: base where a directory is there, and
// fallback only where nothing is at base at all. Anything else at base, or a base that cannot be
// read, is an error: a role whose private directory is broken makes no copy where other roles may
// reach it.
func copyBase(base, fallback string) (string, error) {
	info, err := os.Stat(base)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return fallback, nil
	case err != nil:
		return "", err
	case !info.IsDir():
		return "", fmt.Errorf("%s is no directory (%s)", base, info.Mode())
	}
	return base, nil
}

// privateCopy writes the four files h holds into a new directory under copyBase's answer of base
// and fallback, and answers that directory, with the bytecode pair h holds, where it holds one,
// under the copy's own bytecodeDir. The directory is made 0700 (os.MkdirTemp), and so is the
// bytecodeDir, and each file is created anew (programfile.Write): the launcher, which the guard
// runs, 0500, and every other file, which it only reads, 0400. A failure removes what it made as
// sharedRun.remove removes the copy, following no link and waiting on no fifo (rolefile.RemoveTree).
func (h heldCheck) privateCopy(base, fallback string) (string, error) {
	under, err := copyBase(base, fallback)
	if err != nil {
		return "", err
	}
	dir, err := os.MkdirTemp(under, "leak-check-")
	if err != nil {
		return "", err
	}
	// The guard runs this copy's launcher, so programfile.Write writes each file, of mode exactly.
	// os.O_EXCL and syscall.O_NOFOLLOW: nothing already at the path, a link included, is opened or
	// written through.
	write := func(rel string, mode os.FileMode, body []byte) error {
		if err := programfile.Write(filepath.Join(dir, rel), os.O_EXCL|syscall.O_NOFOLLOW, mode, bytes.NewReader(body)); err != nil {
			_ = rolefile.RemoveTree(dir)
			return fmt.Errorf("%s: %w", rel, err)
		}
		return nil
	}
	for _, name := range ManifestFiles {
		mode := os.FileMode(0o400)
		if name == checkName {
			mode = 0o500
		}
		if err := write(name, mode, h.files[name]); err != nil {
			return "", err
		}
	}
	if h.bytecode != nil {
		// The pair the guard read beside the four files, where the check's launcher finds it beside
		// the module (bytecodeDir), each file read-only: the check loads its code from these bytes
		// and compiles nothing, and writes nothing under the copy.
		if err := os.Mkdir(filepath.Join(dir, bytecodeDir), 0o700); err != nil {
			_ = rolefile.RemoveTree(dir)
			return "", err
		}
		pycName, sumsName := bytecodeNames(h.bytecode.cacheTag)
		for _, file := range []struct {
			name string
			body []byte
		}{{pycName, h.bytecode.pyc}, {sumsName, h.bytecode.sums}} {
			if err := write(bytecodeDir+"/"+file.name, 0o400, file.body); err != nil {
				return "", err
			}
		}
	}
	return dir, nil
}

// found is path, once it is absolute and an executable regular file is there: a name taken from a
// variable, an option or a pointer file is somebody's word for where the check is. A relative one
// names no one file: the guard would read it against its own working directory, a bare name is
// looked up on PATH when it is run, and a push runs it in the repository's directory, so the file
// the digest held need not be the file that runs. It is refused, as is a stale one, or one that
// names a directory or a file with no execute bit, each reported as the broken setup it is rather
// than as a child process that would not start; and every shape refuses it alike, a push the
// guard checks included, which runs the check through bash and would otherwise run a file the
// others cannot (a push through the pre-push hook that can only write to a local path is cleared
// before, Guard.StaysLocal; an in-process Guard.Push still gets here).
// The report names the path as shownText shows it, and once: the error under it is what went wrong
// alone (withoutPath).
func found(path, source string) (string, error) {
	if !filepath.IsAbs(path) {
		return "", brokenCheck{path: path, error: fmt.Errorf("%s names %s, which is no absolute path", source, shownText(path))}
	}
	info, err := os.Stat(path)
	switch {
	case err != nil:
		return "", brokenCheck{path: path, error: fmt.Errorf("%s names %s, which is not there: %w", source, shownText(path), withoutPath(err))}
	case !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0:
		return "", brokenCheck{path: path, error: fmt.Errorf("%s names %s, which is no executable file (%s)", source, shownText(path), info.Mode())}
	}
	return path, nil
}

// promptsNothing is the part of a child's environment that makes a credential prompt fail closed.
// The shared check runs git against the destination remote, and a git that cannot find a
// credential asks for one: on a pod there is no terminal to ask, and the check would stall until
// its bound ran out instead of answering. GIT_TERMINAL_PROMPT=0 refuses git's own prompt, and the
// two askpass programs point at one that exits without an answer, which both git and ssh read as
// "no credential". SSH_ASKPASS_REQUIRE=force is what makes ssh use its askpass where it has a
// terminal of its own.
func promptsNothing(noAnswer string) []string {
	return []string{
		"GIT_TERMINAL_PROMPT=0",
		"GIT_ASKPASS=" + noAnswer,
		"SSH_ASKPASS=" + noAnswer,
		"SSH_ASKPASS_REQUIRE=force",
	}
}

// noAnswer is the askpass program a child is pointed at: `false`, resolved on the base
// environment's PATH, and /bin/false where that PATH holds none. Either way it is a program that
// answers no credential; a path that names nothing at all fails the child's credential read too,
// which is the same closed door.
func noAnswer(env []string) string {
	if path, ok := lookpath.On(value(env, "PATH"), "false"); ok {
		return path
	}
	return "/bin/false"
}

// modeArgv is the argv of a call of the shared check at path in one of its modes: `<path> <mode>
// -- <args>`, and `<path> <mode>` alone for no args. From leak-check-v33 the check refuses, with
// exit 2, a call of exactly two arguments whose first is a mode word, since that is how a pre-push
// hook calls it, with a remote's name and its URL; a mode call writes `--` right after the mode
// word, which the check takes out, and only that one (its README.md, "Modes"). So a mode with one
// argument needs the `--`, `<mode> --` with none is a call of two arguments too, and the check
// hands the mode args exactly, a `--` of their own among them.
func modeArgv(path, mode string, args ...string) []string {
	if len(args) == 0 {
		return []string{path, mode}
	}
	return slices.Concat([]string{path, mode, "--"}, args)
}

// child is one process this package runs: the shared check in one of its shapes, a read of a
// repository's visibility (gh's REST read; where that is refused for a rate limit, gh's GraphQL
// read and git's ls-remote; where gh failed on its connection, gh's token answer, curl's REST read
// and git's ls-remote; and where `legion gh` refuses it for an owner the project does not serve,
// git's ls-remote), a read of what a push's destination holds, or a git command a push's records
// are read with.
type child struct {
	// argv is the command and its arguments, argv[0] naming the program.
	argv []string
	// dir is the directory the child runs in, empty for this process's own.
	dir string
	// env is what the child's environment carries beyond the guard's own (Guard.env).
	env []string
	// environ, where it is not nil, is the child's whole environment, in place of the one
	// Guard.env builds from the base: the environment of a gh read that Options.GhRead answered,
	// which was built from Guard.env already (Guard.ghReadChild). env and inherit are then not
	// read.
	environ []string
	// inherit, where it is not nil, makes from the base environment Guard.command reads for this
	// child which of that base's entries the child keeps, each read as its name and its value,
	// which Guard.env splits once. It is made from the whole base because what one entry may keep
	// can depend on another, as ALL_PROXY does on what HTTPS_PROXY names (TokenChildKeeps). The
	// guard's own names and env go on top either way. Nil keeps the whole base. The anonymous
	// Git reads for visibility and the fork parent (anonymousGit) use lsRemoteInherits. The curl
	// read (Guard.CurlGet) uses TokenChildKeeps. The destination read (Guard.advertised) uses
	// heldReadInherits for its transport policy and its GIT_DIR and GIT_CONFIG* exclusions.
	// The read of the push's configuration (Guard.pushConfiguration) keeps all of the base but
	// GIT_CONFIG (withoutConfigFile). The read of git's own exec path (Guard.ownExecPath) keeps all
	// of the base but GIT_EXEC_PATH (withoutExecPath).
	inherit func(base []string) func(name, value string) bool
	// stdin is the child's standard input, nil for none.
	stdin io.Reader
	// files are the child's descriptors from 3 up, as exec.Cmd.ExtraFiles takes them.
	files []*os.File
	// stderr, where it is not nil, takes the child's standard error apart from the standard
	// output run answers, so that what a read parses is the child's answer alone and a program's
	// own diagnostics (GH_DEBUG, GIT_TRACE) cannot change it: the REST and GraphQL visibility
	// reads read gh's answer alone (Guard.ghVisibility, Guard.graphQLVisibility), the read through
	// curl curl's answer alone (Guard.CurlGet), the token read quotes gh's error without its output
	// (Guard.ghToken), a git read of a push's records quotes git's error without the push's content
	// (Guard.git), the read of git's own exec path reads git's answer alone (Guard.ownExecPath),
	// and the read of what a push's destination holds reads git's list of its refs, and git's
	// answer of which of them the clone holds, alone (Guard.advertised). Nil answers the two
	// together.
	stderr io.Writer
	// stdout, where it is not nil, takes the child's standard output as the child writes it, and
	// run answers what is left: the standard error, unless stderr takes that too. A reader that
	// takes a blob at a time as git writes it holds one blob, not all of them (blobBatch).
	stdout io.Writer
	// output, where it is not nil, is the reader of what a gh read that Options.GhRead answered
	// prints (GhReadChild.Output, Guard.ghReadChild): run hands it the writer of the child's
	// standard error, and the child writes to the writer it answers in that one's place.
	output func(stderr io.Writer) (io.Writer, func(status int))
}

// program is where name is, read from the base environment's PATH rather than from this
// process's: the environment a guard is given decides which bash, git and gh its children are,
// and exec resolves a bare name against the parent's own PATH instead. A name that is already a
// path, and one that PATH holds nothing of, is left as it is. The lookup is made for every
// child: a program that appeared on PATH since the last one is the program this child must run.
func program(base []string, name string) string {
	if strings.ContainsRune(name, filepath.Separator) {
		return name
	}
	if path, ok := lookpath.On(value(base, "PATH"), name); ok {
		return path
	}
	return name
}

// run runs c under ctx and answers its exit status and everything it printed, out and err
// together unless c.stderr takes err or c.stdout takes out. The error is a child that could not
// be run at all: one that did not start, one the end of ctx stopped, which is a *stoppedError, or
// one a signal ended, which has no status. A status is an answer, and no status is not.
//
// Where c.output is set, the child writes through the writer it answers for the writer of its
// standard error: both streams, as one writer, where run reads them together, so exec still copies
// them through one pipe and one goroutine writes printed; its standard error alone where c.stderr
// or c.stdout takes a stream. The end c.output answers is called once the child has run, whatever
// it answered, with the status the child ran to (procgroup.ExitStatus), and before printed is read.
func (g *Guard) run(ctx context.Context, c child) (int, string, error) {
	cmd, killed := g.command(ctx, c)
	var printed bytes.Buffer
	cmd.Stdout, cmd.Stderr = &printed, &printed
	if c.stderr != nil {
		cmd.Stderr = c.stderr
	}
	if c.stdout != nil {
		cmd.Stdout = c.stdout
	}
	end := func(int) {}
	if c.output != nil {
		var through io.Writer
		through, end = c.output(cmd.Stderr)
		if c.stderr == nil && c.stdout == nil {
			cmd.Stdout = through
		}
		cmd.Stderr = through
	}
	started := time.Now()
	err := procgroup.Err(cmd.Run())
	end(procgroup.ExitStatus(cmd.ProcessState))
	switch {
	case killed():
		return 0, printed.String(), stopped(ctx, c, started)
	case err != nil:
		return 0, printed.String(), err
	}
	return cmd.ProcessState.ExitCode(), printed.String(), nil
}

// command is c as a command under ctx, not yet started, in a process group of its own, and the
// killed answer of procgroup.Configure for it: whether the end of ctx stopped it. Its standard
// output and error are the caller's to set.
func (g *Guard) command(ctx context.Context, c child) (*exec.Cmd, func() bool) {
	// One read of the base environment for the child, which the program lookup, the child's
	// inherit predicate and the child's own environment are all built from.
	base := g.base()
	cmd := exec.CommandContext(ctx, program(base, c.argv[0]), c.argv[1:]...)
	cmd.Dir = c.dir
	cmd.Env = c.environ
	if cmd.Env == nil {
		cmd.Env = g.env(base, c.inherit, c.env...)
	}
	cmd.Stdin = c.stdin
	cmd.ExtraFiles = c.files
	// procgroup before any other SysProcAttr field, as its doc requires: it replaces the whole
	// struct. It also makes the bound reach a helper the child started, which for the shared
	// check is the git it runs against the remote.
	killed := procgroup.Configure(cmd)
	cmd.WaitDelay = g.exitDelay()
	return cmd, killed
}

// exitDelay is how long a child's output is waited for once the child has exited: exec's
// WaitDelay, procgroup.WaitDelay where no test set Guard.waitDelay.
func (g *Guard) exitDelay() time.Duration {
	if g.waitDelay > 0 {
		return g.waitDelay
	}
	return procgroup.WaitDelay
}

// stopped is the *stoppedError of c, started at started, which the end of ctx stopped.
func stopped(ctx context.Context, c child, started time.Time) *stoppedError {
	stop := &stoppedError{
		program:   filepath.Base(c.argv[0]),
		ran:       time.Since(started),
		cancelled: errors.Is(ctx.Err(), context.Canceled),
	}
	if deadline, ok := ctx.Deadline(); ok {
		stop.bound = deadline.Sub(started)
	}
	return stop
}

// stoppedError is a child that the end of the caller's context stopped before it exited: its
// bound ran out, or the caller cancelled it. It carries how long the child ran and how long its
// bound gave it, because "it did not finish" alone does not tell a person reading the line
// whether the child was given too little time or hung.
type stoppedError struct {
	// program is the program argv[0] names, without its directory: bash, gh or git.
	program string
	// ran is how long the child ran before the stop.
	ran time.Duration
	// bound is how long the context's deadline gave the child from its start, and zero where the
	// context has no deadline.
	bound time.Duration
	// cancelled is whether a cancel stopped the child rather than its deadline.
	cancelled bool
}

func (s *stoppedError) Error() string {
	return s.said(s.program)
}

// said is the stop as one sentence about name, in whole seconds: what ran, for how long, and the
// bound or the cancel that stopped it. It is the one place the wording lives, so the error of a
// child and the setup failure of the shared check say the same thing. A context with no deadline
// can end only by a cancel, so it is said as one.
func (s *stoppedError) said(name string) string {
	if s.cancelled || s.bound == 0 {
		return fmt.Sprintf("%s ran %d s and was stopped by a cancel", name, wholeSeconds(s.ran))
	}
	return fmt.Sprintf("%s ran %d s and was stopped by its bound of %d s", name, wholeSeconds(s.ran), wholeSeconds(s.bound))
}

// wholeSeconds is d rounded to the nearest second, as a count of seconds.
func wholeSeconds(d time.Duration) int64 {
	return int64(d.Round(time.Second) / time.Second)
}

// shared runs one shape of the shared check and reads its status: clean passes, 3 refuses with
// the check's own report, and anything else is a setup failure naming the status. It is the one
// place the check's statuses are read, so a shape that meets an undocumented one refuses the
// write rather than reading it as a pass.
func (g *Guard) shared(ctx context.Context, what string, c child) error {
	status, printed, err := g.run(ctx, c)
	if err != nil {
		return sharedNotRun(what, err, printed)
	}
	return readStatus(what, status, printed)
}

// sharedNotRun is the setup failure of a shape of the shared check that run answered no status
// for. A check the caller's context stopped is said in the failure's own sentence, which names
// the check, the time it ran and its bound, with nothing beneath it: the stop's own error would
// say the same again, with the program's file name for its subject. Any other error stays
// beneath the sentence that the check could not be run, with what the check printed before a
// signal ended it (procgroup.Said).
func sharedNotRun(what string, err error, printed string) error {
	var stopped *stoppedError
	if errors.As(err, &stopped) {
		return &SetupFailure{What: what, Why: stopped.said("the shared public leak check")}
	}
	return &SetupFailure{What: what, Why: "the shared public leak check could not be run", Err: procgroup.Said(err, printed)}
}

// readStatus is what a status of the shared check means, for a shape that has no further status
// of its own: nil for a clean one, a refusal for 3, and a setup failure for everything else.
func readStatus(what string, status int, printed string) error {
	switch status {
	case StatusClean:
		return nil
	case StatusRefused:
		return &Refusal{What: what, By: bySharedCheck, Lines: reportLines(printed)}
	case StatusSetupFailure:
		return &SetupFailure{What: what, Why: "the shared public leak check could not finish (exit 2)", Err: printedError(printed)}
	default:
		return &SetupFailure{
			What: what,
			Why:  fmt.Sprintf("the shared public leak check exited %d, which it does not document", status),
			Err:  printedError(printed),
		}
	}
}

// reportLines is what the shared check printed, as the lines of a refusal's report. The check's
// own account of what it refused is the only one there is — this package has not read the write
// itself at that point — so it is carried as the check wrote it, blank lines dropped.
func reportLines(printed string) []string {
	var lines []string
	for line := range strings.Lines(printed) {
		if trimmed := strings.TrimRight(line, "\r\n"); strings.TrimSpace(trimmed) != "" {
			lines = append(lines, trimmed)
		}
	}
	return lines
}

// printedError is what the check printed, as the error under a setup failure, and nil where it
// printed nothing.
func printedError(printed string) error {
	if trimmed := strings.TrimSpace(printed); trimmed != "" {
		return errors.New(trimmed)
	}
	return nil
}

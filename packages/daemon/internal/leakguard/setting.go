package leakguard

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/rolefile"
	"golang.org/x/sys/unix"
)

// Setting is the deployment's shared public leak check as its operator names it: the daemon's
// `leak_check` block in legion.yaml, or RepositoryVar and ManifestVar in the daemon's environment
// (internal/config). Legion holds no name of it: the deployment supplies both values, and a
// turnkey install runs with neither.
//
// Repository is the repository the check is published from by tag, whose `leak-check` directory
// the daemon reads at a pod's pin and pushes to the pod's launcher (Source). ManifestSHA256 is
// that check's manifest digest (ManifestFiles, Manifest): one digest over every file the check
// runs from, which the runtime tells every role it starts under CheckerVar, and which a role's
// shim (Installed) and guard (Guard.sharedCheck) hold the check they find to.
//
// Both are set, or neither, which the loader holds the setting to. The zero Setting is a
// deployment that runs no shared leak check of its own: the daemon reads and pushes none, a role
// pod starts without it, and the guard refuses no write for its absence (Guard.sharedCheck).
type Setting struct {
	Repository     ghrepo.Repository
	ManifestSHA256 string
}

// Configured is whether the deployment names a shared leak check at all.
func (s Setting) Configured() bool { return !s.Repository.IsZero() }

// RepositoryVar is the daemon's environment fallback for Setting.Repository, which the file's
// `leak_check.repository` overrides.
const RepositoryVar = "LEGION_LEAK_CHECK_REPOSITORY"

// ManifestVar is the daemon's environment fallback for Setting.ManifestSHA256, the check's
// manifest digest (Manifest), which the file's `leak_check.manifest_sha256` overrides. It is the
// daemon's own and told to no role: a role is told the digest under CheckerVar, a name the
// daemon's configuration never reads, so a configuration loaded in a role — `legion config check`
// in a pod reads the process environment — never meets one half of the daemon's setting without
// the other.
const ManifestVar = "LEGION_LEAK_CHECK_MANIFEST_SHA256"

// CheckerVar is the name the runtime tells every role it starts the deployment's manifest digest
// (Setting.ManifestSHA256) under (runtime/sandbox's mainEnvironment, runtime/tmux's panePairs). In
// a role's environment it names the one check the role may write under: a role's shim reads the
// pod's install only under it and starts no agent unless the install's manifest digest is it
// (Installed), and the guard refuses a write for want of a check, or under a check whose manifest
// digest is anything else, only under it (Guard.sharedCheck). It does not decide `legion gh`'s
// checked-only reads, which only the resolved check's program does (GhRequest.ProvenCheck). It is
// exported because each of those reads it, and a second copy of the string in any of them is one
// an edit here would silently part from.
const CheckerVar = "LEGION_LEAK_CHECKER_MANIFEST_SHA256"

// BytecodeCheckerVar is the name the pod's launcher tells every role it starts the bytecode pair
// its install built under (internal/launcher's bytecodeCheckerEnv): `<cache tag>:<digest>`, the
// cache tag of the interpreter the install ran (`sys.implementation.cache_tag`, such as
// cpython-313) and the digest of the pair (bytecodePair). The launcher tells it only beside
// CheckerVar, and only where the install built a pair: a check whose --help names no
// --build-bytecode, and an interpreter that builds none, leave it untold, and the check then runs
// from its module's source. In a role's environment it names the one pair the
// role may run: a role's shim starts no agent unless the install holds that pair, built from the
// install's own module (Installed), and the guard refuses a write whose check holds any other, and
// copies the pair it read beside the four files it runs (Guard.sharedCheck, privateCopy), so the
// check loads its code from that copy and compiles nothing. No runtime sets it: the pod's launcher
// does, over whatever a start carried. Both runtimes refuse it in an operator's environment and as
// a provider key (runtime/sandbox's and runtime/tmux's launcherOwned), the tmux runtime refuses it
// in a launch spec too, and under Kubernetes the pod's launcher replaces any value a launch spec
// carries. It is exported for the same reason CheckerVar is.
const BytecodeCheckerVar = "LEGION_LEAK_CHECKER_BYTECODE_SHA256"

// configured is whether env names the deployment's manifest digest (CheckerVar): the role runs
// under a deployment that runs a shared leak check.
func configured(env []string) bool { return value(env, CheckerVar) != "" }

// ManifestFiles are the files the check's manifest digest covers, in the order it hashes them: the
// set the check's own install procedure installs into a home and records a sha256 of each of
// (`home_files` in its INSTALL.md). They are every file the guard runs or the check reads when it
// runs — the launcher script, which execs the program; the program; and the must-pass lines its
// self-test reads — and its README, which the procedure installs beside them.
var ManifestFiles = []string{checkName, checkProgram, "README.md", "must-pass-lines.txt"}

// Manifest is the manifest digest of the files read answers for ManifestFiles: for each file, in
// that order, the line `sha256sum` prints of it — its sha256 in lowercase hex, two spaces, its
// name, a newline — and the sha256, in lowercase hex, of those lines together. It is what
// `(cd <dir> && sha256sum public-leak-check.sh public_leak_check.py README.md must-pass-lines.txt)
// | sha256sum` prints of a directory holding the check, so an operator computes the setting's value
// with that one line. A file read cannot answer is an error naming it.
func Manifest(read func(name string) ([]byte, error)) (string, error) {
	return manifestFromSHA256(func(name string) ([sha256.Size]byte, error) {
		body, err := read(name)
		if err != nil {
			return [sha256.Size]byte{}, err
		}
		return sha256.Sum256(body), nil
	})
}

// manifestFromSHA256 writes the sha256sum line of each named digest in ManifestFiles' order and
// hashes those lines together. It keeps Manifest and the streamed digest of a served tarball on
// the same formula without retaining a second copy of its files.
func manifestFromSHA256(read func(name string) ([sha256.Size]byte, error)) (string, error) {
	var lines strings.Builder
	for _, name := range ManifestFiles {
		sum, err := read(name)
		if err != nil {
			return "", fmt.Errorf("%s: %w", name, err)
		}
		lines.WriteString(sha256sumLine(sum, name))
	}
	digest := sha256.Sum256([]byte(lines.String()))
	return hex.EncodeToString(digest[:]), nil
}

// manifestFileLimit bounds each read of a file the manifest covers: the program, the largest, is
// about 300 KB, and a file past the bound is refused rather than read whole.
const manifestFileLimit = 8 << 20

// runningCheckDir is the directory of the check that runs at check: check with its symbolic links
// followed, whose name must be the launcher's (checkName), since the manifest covers the launcher
// by that name and the launcher finds its program beside itself (readlink -f). A check named as a
// file of another name — a PUBLIC_LEAK_CHECK or pointer naming `other.sh`, or a
// public-leak-check.sh linked to `pass.sh` beside copies of the real files — names a file no
// manifest holds, and is refused.
func runningCheckDir(check string) (string, error) {
	followed, err := filepath.EvalSymlinks(check)
	if err != nil {
		return "", err
	}
	if filepath.Base(followed) != checkName {
		return "", fmt.Errorf("%s runs %s, which is not the %s its manifest covers", check, followed, checkName)
	}
	return filepath.Dir(followed), nil
}

// readManifestFile reads the file name of the check in dir as a file a role can write is read
// (rolefile.Read): no symbolic link followed, no fifo waited on, and bounded by
// manifestFileLimit. A link there would hash a file outside the directory, and a fifo or a link to
// /dev/zero would hold every role start and every guarded write of the pod.
func readManifestFile(dir, name string) ([]byte, error) {
	return rolefile.Read(filepath.Join(dir, name), manifestFileLimit)
}

// heldCheck is a check as one read of its four files took them (readHeldCheck): each file's bytes
// by its name, their manifest digest, and the directory they were read from. A guard under a
// deployment's digest runs these bytes and no others (Guard.sharedCheck, privateCopy), and
// `legion gh`'s checked-only read hashes its program from them (provenCheck), so nothing written
// to the install after the read reaches the write it was read for. bytecode is the pair the guard
// read beside them under BytecodeCheckerVar, nil where the role is told none.
type heldCheck struct {
	files    map[string][]byte
	digest   string
	dir      string
	bytecode *heldBytecode
}

// heldBytecode is a bytecode pair as one read took it: the cache tag it is built for, the
// bytecode, and its hash file. A role's read (readHeldBytecode) holds it to the digest the role is
// told (BytecodeCheckerVar) and to the module beside it; the install's read of what its build made
// (buildServedBytecode) holds it to the module, and its digest is the one every role is then told.
type heldBytecode struct {
	cacheTag  string
	pyc, sums []byte
}

// bytecodeDir is the directory of the check the pair lives in, beside the module: Python's own
// __pycache__, where the check's --build-bytecode writes it and its launcher reads it.
const bytecodeDir = "__pycache__"

// bytecodeStem is what each name of a pair under bytecodeDir begins with: the module's name and a
// dot, public_leak_check., which the cache tag and the file's suffix follow (bytecodeNames).
var bytecodeStem = strings.TrimSuffix(checkProgram, ".py") + "."

// bytecodeNames are the names, under bytecodeDir, of the pair built for the cache tag tag: the
// bytecode, public_leak_check.<tag>.pyc, and its hash file, public_leak_check.<tag>.sha256.
func bytecodeNames(tag string) (pyc, sums string) {
	stem := bytecodeStem + tag
	return stem + ".pyc", stem + ".sha256"
}

// validCacheTag is whether tag can be a cache tag a pair is named by: ASCII letters, digits, dots,
// dashes and underscores, and neither `.` nor `..` nor anything holding `..`, so the names it
// makes (bytecodeNames) stay files of bytecodeDir.
func validCacheTag(tag string) bool {
	if tag == "" || tag == "." || strings.Contains(tag, "..") {
		return false
	}
	for _, r := range tag {
		switch {
		case 'a' <= r && r <= 'z', 'A' <= r && r <= 'Z', '0' <= r && r <= '9', r == '.', r == '-', r == '_':
		default:
			return false
		}
	}
	return true
}

// parseBytecodeSpec reads a value of BytecodeCheckerVar, `<cache tag>:<digest>`, into the cache
// tag (validCacheTag) and the digest, 64 lowercase hex digits; anything else is an error naming
// what is wrong with it.
func parseBytecodeSpec(spec string) (tag, digest string, err error) {
	tag, digest, found := strings.Cut(spec, ":")
	switch {
	case !found:
		return "", "", errors.New("it is not of the shape <cache tag>:<sha256>")
	case !validCacheTag(tag):
		return "", "", fmt.Errorf("its cache tag %q names no file a pair can be", tag)
	case len(digest) != 2*sha256.Size || strings.Trim(digest, "0123456789abcdef") != "":
		return "", "", fmt.Errorf("its digest is not %d lowercase hex digits", 2*sha256.Size)
	}
	return tag, digest, nil
}

func sha256sumLine(sum [sha256.Size]byte, name string) string {
	return hex.EncodeToString(sum[:]) + "  " + name + "\n"
}

// bytecodePair is what a pair built for the cache tag tag (BytecodeCheckerVar's) is, beside the
// module program. digest is the pair's digest: the sha256, in lowercase hex, of the line
// `sha256sum` prints of the bytecode and then of its hash file, each under its path from the
// check's directory, which is what
// `(cd <dir> && sha256sum __pycache__/public_leak_check.<tag>.pyc __pycache__/public_leak_check.<tag>.sha256) | sha256sum`
// prints of a directory holding the pair. ofProgram is whether the hash file is exactly the two
// lines --build-bytecode writes of program and of that bytecode (readHeldBytecode). The bytecode
// is hashed once for both.
func bytecodePair(tag string, program, pyc, sums []byte) (digest string, ofProgram bool) {
	pycName, sumsName := bytecodeNames(tag)
	pycLine := sha256sumLine(sha256.Sum256(pyc), bytecodeDir+"/"+pycName)
	sum := sha256.Sum256([]byte(pycLine + sha256sumLine(sha256.Sum256(sums), bytecodeDir+"/"+sumsName)))
	return hex.EncodeToString(sum[:]), string(sums) == sha256sumLine(sha256.Sum256(program), checkProgram)+pycLine
}

// readBytecodePair reads the bytecode and hash file for tag from dirfd, the bytecodeDir at pycache
// as rolefile.OpenDirectory opened it, each bounded by manifestFileLimit. Both are opened under
// dirfd rather than by path so that a __pycache__ swapped for a symlink, or for a directory of
// another role's pair, once dirfd was opened cannot redirect either open: both files come from the
// one directory OpenDirectory found to be no link.
func readBytecodePair(dirfd int, pycache, tag string) (pyc, sums []byte, err error) {
	pycName, sumsName := bytecodeNames(tag)
	read := func(name string) ([]byte, error) {
		path := filepath.Join(pycache, name)
		file, err := rolefile.OpenRegular(dirfd, name, path, unix.O_RDONLY, 0)
		if err != nil {
			return nil, err
		}
		defer file.Close()
		return rolefile.ReadBounded(file, path, manifestFileLimit)
	}
	pyc, err = read(pycName)
	if err != nil {
		return nil, nil, err
	}
	sums, err = read(sumsName)
	if err != nil {
		return nil, nil, err
	}
	return pyc, sums, nil
}

// readHeldBytecode reads the pair spec names (BytecodeCheckerVar) from the bytecodeDir of the
// check in dir (readBytecodePair) and answers it only where the digest (bytecodePair) of the very
// bytes it read is spec's, and where the hash file is exactly the two lines --build-bytecode writes
// of the module program and of that bytecode: `<sha256 of program>  public_leak_check.py` and
// `<sha256 of the bytecode>  __pycache__/public_leak_check.<tag>.pyc`. So a pair answered is the
// one the install built, and of the module the caller holds, never one built of another module or
// one another role wrote or changed since. Each error says what is wrong, naming the file.
func readHeldBytecode(dir, spec string, program []byte) (*heldBytecode, error) {
	tag, want, err := parseBytecodeSpec(spec)
	if err != nil {
		return nil, err
	}
	pycache := filepath.Join(dir, bytecodeDir)
	dirfd, err := rolefile.OpenDirectory(unix.AT_FDCWD, pycache, pycache)
	if err != nil {
		return nil, err
	}
	defer func() { _ = unix.Close(dirfd) }()
	pyc, sums, err := readBytecodePair(dirfd, pycache, tag)
	if err != nil {
		return nil, err
	}
	digest, ofProgram := bytecodePair(tag, program, pyc, sums)
	if digest != want {
		return nil, fmt.Errorf("the pair at %s has the digest %s", filepath.Join(dir, bytecodeDir), digest)
	}
	if !ofProgram {
		pycName, sumsName := bytecodeNames(tag)
		return nil, fmt.Errorf("%s/%s is not the sha256 of the %s beside it and of %s", bytecodeDir, sumsName, checkProgram, pycName)
	}
	return &heldBytecode{cacheTag: tag, pyc: pyc, sums: sums}, nil
}

// readHeldCheck reads the four files of the check that runs at check, in its directory
// (runningCheckDir), each as readManifestFile reads it, and answers them with the manifest digest
// of the very bytes it holds: the buffers Manifest hashed are the ones kept.
func readHeldCheck(check string) (heldCheck, error) {
	dir, err := runningCheckDir(check)
	if err != nil {
		return heldCheck{}, err
	}
	held := heldCheck{files: make(map[string][]byte, len(ManifestFiles)), dir: dir}
	held.digest, err = Manifest(func(name string) ([]byte, error) {
		body, err := readManifestFile(dir, name)
		held.files[name] = body
		return body, err
	})
	if err != nil {
		return heldCheck{}, err
	}
	return held, nil
}

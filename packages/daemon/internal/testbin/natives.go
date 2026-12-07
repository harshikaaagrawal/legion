package testbin

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/lookpath"
)

// OMPHome puts in home, a fresh HOME a test runs omp under, the native module omp would otherwise
// write there on its first run: one .node file of about 125 MiB at the pin, the variant the CPU
// runs, which omp extracts from its own binary into .omp/natives/<version>-<digest prefix> (the
// version and the first 12 hexadecimal digits of the embedded addons' digest) under any HOME that
// lacks it. Oh My Pi reads that directory from elsewhere only under a variable a test would have to
// set (getNativesDir, @oh-my-pi/pi-natives native/natives-dir.js, in this order): PI_NATIVES_DIR or
// OMP_DOWNLOAD_ROOT, which no pod or pane sets, then $XDG_CACHE_HOME/omp/natives when
// $XDG_CACHE_HOME/omp exists, then natives under OMP_CONFIG_ROOT, which moves its whole config
// root, else under ~/$PI_CONFIG_DIR, which is .omp unless set. The file is instead a hardlink to one
// copy per omp binary under the user's cache directory, or a symlink to it where home is on another
// filesystem than the cache (linkTree), so a case writes none of them and its HOME holds nothing of
// the operator's own ~/.omp. The copy's files are read-only: every test HOME shares their inodes,
// so a write through one link would reach all.
//
// It assumes the test's environment sets none of those variables: a test that sets one reads
// omp's natives where that variable names, and links them there itself.
//
// The plugins' real-binary tests keep the same copy (packages/pi-shared/test/omp-natives.ts): the
// same directory, name, layout, lock, fill and links, so either language fills it for the other. A
// change to one is a change to both.
func OMPHome(t *testing.T, omp, home string) {
	t.Helper()
	cache, err := nativesCache(omp)
	if err != nil {
		t.Fatalf("the natives cache for %s: %v", omp, err)
	}
	if err := linkTree(cache, filepath.Join(home, ".omp", "natives"), os.Link); err != nil {
		t.Fatalf("link %s's natives into %s: %v", omp, home, err)
	}
}

// nativesCaches holds each omp path's one lookup in this process, since naming the cache reads the
// whole binary.
var nativesCaches sync.Map

func nativesCache(omp string) (string, error) {
	lookup, _ := nativesCaches.LoadOrStore(omp, sync.OnceValues(func() (string, error) {
		cache, err := os.UserCacheDir()
		if err != nil {
			return "", err
		}
		return fillNativesCache(filepath.Join(cache, "legion", "test-omp-natives"), omp)
	}))
	return lookup.(func() (string, error))()
}

// fillNativesCache returns the directory under root holding the natives omp extracts, named for the
// binary's content, so another pin or another build of one version gets its own. The first process
// to ask fills it under an exclusive lock on its own lock file, so of the test binaries that ask at
// once (`go test ./...` runs packages together, and checkouts on one machine share the cache) one
// runs omp and the rest wait and find it filled. omp extracts into a staging HOME, and its natives
// directory is renamed into place whole once every file in it is one the binary embeds, at its
// embedded size, so a directory that exists is complete. A staging directory the lock's holder
// finds is a dead filler's, which it removes.
//
// Which natives a binary writes is its own choice: the pin writes only the variant its CPU
// selects, and earlier binaries wrote every variant they embed. So the check reads what was
// extracted rather than demanding each embedded name. What it refuses is a file that is not a
// whole native of this binary: omp writes each native to a `.tmp.<pid>.<uuid>` file and renames it
// only once it is whole, so a failed write leaves nothing (refused as an empty extraction), or a
// leftover temporary file when the cleanup fails too (refused by its name), and anything that is
// not a regular file, or not at its embedded size, is refused as well. Among the fills a failed
// write can leave, one is accepted: a failed write of the selected variant whose fallback variant
// was then written whole. That set loads, so it is a usable cache.
func fillNativesCache(root, omp string) (string, error) {
	digest, embedded, err := readBinary(omp)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return "", err
	}
	cache := filepath.Join(root, digest)
	lock, err := os.OpenFile(cache+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return "", err
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		return "", fmt.Errorf("lock %s: %w", lock.Name(), err)
	}
	defer func() { _ = syscall.Flock(int(lock.Fd()), syscall.LOCK_UN) }()
	if _, err := os.Stat(cache); err == nil {
		return cache, nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return "", err
	}
	stale, err := filepath.Glob(cache + ".fill-*")
	if err != nil {
		return "", err
	}
	for _, dead := range stale {
		if err := os.RemoveAll(dead); err != nil {
			return "", err
		}
	}
	staging, err := os.MkdirTemp(root, digest+".fill-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(staging)
	home := filepath.Join(staging, "home")
	// Any command that loads the natives extracts them; this one reads a setting and calls nothing.
	extract := exec.Command(omp, "config", "get", "compaction.remoteEndpoint", "--json")
	extract.Dir, extract.Env = staging, []string{"HOME=" + home, "PATH=/usr/bin:/bin"}
	if out, err := extract.CombinedOutput(); err != nil {
		return "", fmt.Errorf("%s config get under the fresh HOME %s: %w\n%s", omp, home, err, out)
	}
	natives := filepath.Join(home, ".omp", "natives")
	extracted := map[string]int64{}
	if err := filepath.WalkDir(natives, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		if !entry.Type().IsRegular() {
			return fmt.Errorf("%s is not a regular file", path)
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		extracted[entry.Name()] = info.Size()
		return os.Chmod(path, 0o500)
	}); err != nil {
		return "", fmt.Errorf("the natives %s extracted: %w", omp, err)
	}
	if len(extracted) == 0 {
		return "", fmt.Errorf("%s extracted no native under %s (its write failed), so nothing is cached", omp, natives)
	}
	for _, name := range slices.Sorted(maps.Keys(extracted)) {
		size, ok := embedded[name]
		if !ok {
			return "", fmt.Errorf("%s extracted %s under %s, which it embeds no native of that name for, so nothing is cached", omp, name, natives)
		}
		if size != extracted[name] {
			return "", fmt.Errorf("%s embeds %s at %d bytes, but extracted it at %d under %s, so nothing is cached", omp, name, size, extracted[name], natives)
		}
	}
	if err := os.Rename(natives, cache); err != nil {
		return "", err
	}
	return cache, nil
}

// embeddedNative is one native file omp embeds, as pi-natives' scripts/embed-native.ts writes each
// into the compiled binary: `{ variant: "modern", filename: "pi_natives.linux-x64-modern.node",
// size: 130957512, sha256: "8c537182…", zstdPath: l0 }` at the pin. The scan finds each by its
// marker with bytes.Index, since a regexp over the whole binary takes seconds, and reads no member
// after `size`.
var (
	embeddedMarker = []byte(`filename: "pi_natives.`)
	embeddedNative = regexp.MustCompile(`^filename: "(pi_natives\.[^"/]+)", size: ([0-9]+)`)
)

// readBinary returns the digest that names omp's cache and the native files omp embeds, each with
// its size, which every extracted file must match. A binary that lists none is refused, since then
// no file it extracted could be checked. Both are read from the file that
// lookpath.ResolveSessionAgent, the launcher's rule, returns for path: a marked agent-session
// wrapper (a Legion pod's /opt/omp/bin/omp) is read through its sibling omp.real, while
// fillNativesCache still runs path, which execs omp.real when no session id is set, and any other
// file is read where its symlinks resolve.
func readBinary(path string) (string, map[string]int64, error) {
	read, err := lookpath.ResolveSessionAgent(path)
	if err != nil {
		return "", nil, err
	}
	named := path
	if read != path {
		named = path + " (read at " + read + ")"
	}
	file, err := os.Open(read)
	if err != nil {
		return "", nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return "", nil, err
	}
	data, err := syscall.Mmap(int(file.Fd()), 0, int(info.Size()), syscall.PROT_READ, syscall.MAP_SHARED)
	if err != nil {
		return "", nil, fmt.Errorf("map %s: %w", named, err)
	}
	defer func() { _ = syscall.Munmap(data) }()
	embedded := map[string]int64{}
	for rest := data; ; {
		at := bytes.Index(rest, embeddedMarker)
		if at < 0 {
			break
		}
		match := embeddedNative.FindSubmatch(rest[at:min(len(rest), at+256)])
		rest = rest[at+len(embeddedMarker):]
		if match == nil {
			continue
		}
		name := string(match[1])
		size, err := strconv.ParseInt(string(match[2]), 10, 64)
		if err != nil {
			return "", nil, fmt.Errorf("%s lists %s at size %q: %w", named, name, match[2], err)
		}
		if listed, ok := embedded[name]; ok && listed != size {
			return "", nil, fmt.Errorf("%s lists %s at %d bytes and at %d", named, name, listed, size)
		}
		embedded[name] = size
	}
	if len(embedded) == 0 {
		return "", nil, fmt.Errorf("%s lists no embedded natives (%s), so no file it extracted could be checked", named, embeddedNative)
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:16]), embedded, nil
}

// linkTree makes each directory under source at destination and hardlinks each file into it with
// hardLink, which is os.Link outside this package's tests. A file whose hardlink fails with EXDEV,
// since destination is on another filesystem than source (a TMPDIR on a data disk, the cache under
// $HOME), is a symlink to the cached file instead, so the HOME works wherever the machine puts the
// two. omp stats a native through the link, finds it at its embedded size and loads it, and writes
// none. A symlink costs the HOME no bytes, where a copy would cost each HOME the whole native and a
// second copy on the HOME's filesystem would be one more cache that no hook of `go test` or `bun
// test` can remove. The cached files are read-only, so neither kind of link lets a write reach the
// copy, and omp replaces a native only by renaming a file over it, which replaces the link.
func linkTree(source, destination string, hardLink func(oldname, newname string) error) error {
	source, err := filepath.Abs(source)
	if err != nil {
		return err
	}
	return filepath.WalkDir(source, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(source, path)
		if err != nil {
			return err
		}
		target := filepath.Join(destination, relative)
		if entry.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		err = hardLink(path, target)
		if errors.Is(err, syscall.EXDEV) {
			return os.Symlink(path, target)
		}
		return err
	})
}

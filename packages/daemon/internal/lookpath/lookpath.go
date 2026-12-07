// Package lookpath resolves an executable on a PATH string this process did not necessarily
// start with: a pod's or a daemon child's, not this binary's own. It is exec.LookPath's search
// alone, without exec.LookPath's refusal to run what it found (the daemon never execs the result
// itself in the same step that resolved it) and without its own-process PATH default, since every
// caller here already has the PATH it means to search. It also lists every executable of a name
// on a PATH outside one directory, a wrapper's own (Others), reads what kind of program a file is
// (Kind), and resolves the executable an agent's entry runs after its exec, through the installed
// OMP wrapper to omp.real (ResolveSessionAgent).
package lookpath

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
)

// On resolves name on searchPath, filepath.SplitList's elements in order: the first regular file
// with an execute bit wins. An empty element is skipped, as it is for exec.LookPath, and so is a
// relative one, as exec.LookPath refuses the result it would give. The config and tmux resolvers
// this package replaced accepted a relative element; that is the one change from their behaviour.
func On(searchPath, name string) (string, bool) {
	for _, dir := range filepath.SplitList(searchPath) {
		if dir == "" || !filepath.IsAbs(dir) {
			continue
		}
		candidate := filepath.Join(dir, name)
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() && info.Mode().Perm()&0o111 != 0 {
			return candidate, true
		}
	}
	return "", false
}

// Found is one executable that Others found: the index of its entry in the PATH string, the path to
// it (that entry, a slash and the name), and what os.Stat says of it.
type Found struct {
	Index int
	Path  string
	Info  os.FileInfo
}

// Others lists name on each entry of searchPath where it is a regular file with an execute bit, in
// PATH order, leaving out every entry that is the directory own (os.SameFile, so another spelling
// of own is left out too). It also answers the index of own's first entry, or -1 when own is on no
// entry. An empty entry is skipped. A relative entry is kept, as a shell keeps it, unlike On: the
// git wrappers that call this run the git they find with the PATH they were given. A wrapper's own
// directory is own, so the list is every git that wrapper could hand a command to.
func Others(searchPath, name, own string) (found []Found, ownAt int) {
	ownInfo, ownErr := os.Stat(own)
	ownAt = -1
	for i, entry := range filepath.SplitList(searchPath) {
		if entry == "" {
			continue
		}
		if ownErr == nil {
			if info, err := os.Stat(entry); err == nil && os.SameFile(info, ownInfo) {
				if ownAt < 0 {
					ownAt = i
				}
				continue
			}
		}
		candidate := entry + string(filepath.Separator) + name
		if info, err := os.Stat(candidate); err == nil && info.Mode().IsRegular() && info.Mode().Perm()&0o111 != 0 {
			found = append(found, Found{Index: i, Path: candidate, Info: info})
		}
	}
	return found, ownAt
}

// Kind reads the first bytes of the file at path. script is whether they are `#!`, the mark of a
// script that the kernel runs under the interpreter that line names. compiled is whether they are
// the magic number of a compiled program that the kernel runs itself: ELF, or Mach-O on macOS,
// thin or fat. A file that is neither is one the kernel refuses to run (ENOEXEC), and a shell or
// execvp then runs it with /bin/sh. A file shorter than a mark is not that kind.
func Kind(path string) (script, compiled bool, err error) {
	file, err := os.Open(path)
	if err != nil {
		return false, false, err
	}
	defer file.Close()
	head := make([]byte, 4)
	n, err := io.ReadFull(file, head)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return false, false, err
	}
	head = head[:n]
	switch string(head) {
	case "\x7fELF", "\xfe\xed\xfa\xce", "\xfe\xed\xfa\xcf", "\xce\xfa\xed\xfe", "\xcf\xfa\xed\xfe", "\xca\xfe\xba\xbe":
		compiled = true
	}
	return len(head) >= 2 && string(head[:2]) == "#!", compiled, nil
}

// ResolveSessionAgent returns the executable that an agent started from the entry at path runs
// after its exec: the launcher's session peer check takes it from the start command, not from the
// peer, and expects it in the agent's /proc exe link. The entry's links are resolved first. The
// installed OMP wrapper, a regular file named omp that starts with the wrapper's marker, replaces
// itself with the sibling omp.real, and a symlink resolution alone still names the script, which is
// never the exec'd agent's /proc exe; so for it the answer is omp.real, which must be a regular
// executable of the wrapper's owner, neither file group- or world-writable. Its copy in TypeScript
// is resolveBinary (packages/pi-shared/test/omp-natives.ts): the two decide which file names the
// natives cache that testbin.OMPHome and that file's linkOmpNatives share, so a change to one is a
// change to both.
func ResolveSessionAgent(path string) (string, error) {
	agent, err := filepath.EvalSymlinks(path)
	if err != nil || filepath.Base(agent) != "omp" {
		return agent, err
	}
	wrapper, err := os.Stat(agent)
	if err != nil {
		return "", err
	}
	if !wrapper.Mode().IsRegular() {
		return "", fmt.Errorf("OMP entry %s is not a regular file", agent)
	}
	entry, err := os.Open(agent)
	if err != nil {
		return "", err
	}
	defer entry.Close()
	const marker = "#!/bin/sh\n# agent-session omp wrapper:"
	var header [len(marker)]byte
	if _, err := io.ReadFull(entry, header[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return agent, nil
		}
		return "", err
	}
	if string(header[:]) != marker {
		return agent, nil
	}

	backing := agent + ".real"
	binary, err := os.Lstat(backing)
	if err != nil {
		return "", err
	}
	wrapperStat, wrapperOK := wrapper.Sys().(*syscall.Stat_t)
	binaryStat, binaryOK := binary.Sys().(*syscall.Stat_t)
	if !wrapperOK || !binaryOK || wrapperStat.Uid != binaryStat.Uid ||
		wrapper.Mode().Perm()&0o022 != 0 || binary.Mode().Perm()&0o022 != 0 ||
		!binary.Mode().IsRegular() || binary.Mode().Perm()&0o111 == 0 {
		return "", fmt.Errorf("installed OMP wrapper %s must name a regular executable of the same owner at %s; neither file may be group- or world-writable", agent, backing)
	}
	return backing, nil
}

package leakguard

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// fileLines hands emit the paths and the lines one commit of at most one parent adds, or one tree
// holds (kind, "commit" or "tree"), each line as a record of the file it is added to and of its
// line in that file, read from its blobs: a tree is read as a root commit's files are. The files
// are the entries of diff-tree's raw listing against the parent, a root commit's and a tree's
// against the tree that holds nothing, read one field at a time (eachField), so that a commit that
// renames thousands of files holds one entry at a time:
//
//	git diff-tree -r -M --no-commit-id --raw -z [<empty tree>] <commit>
//
// An entry that adds or renames a file, of whatever mode, hands emit its path first, as a record of
// its own: a path the destination would hold that it does not hold already. A line the commit adds
// is a line of its file, blank ones aside, that the file it is compared with (rawHead) does not
// hold, compared with its line ending off (lineText): a line that file holds the destination holds
// already. Its record carries the commit's path and its line, counted from 1, in the listing's
// order and the file's own, but for the entries held back (below).
//
// The files are read as blobs through one cat-file --batch (blobBatch), which applies no
// attribute. The guard reads no attribute and no config of its own: a file whose first 8000 bytes
// hold a zero byte is binary or text as git's own diff decides (Guard.binaries), and every other
// file is text. A binary file adds no line and holds none, passed over unkept, whatever its size.
// git is asked once the listing is read, for the commit's held files, then for the parent's files
// of the entries still held, each in as many calls as numstatBound makes (fileReader.heldLines):
// the listing holds back each entry, never a blob, whose own file's head holds a zero byte, and
// each whose own file has a line left to compare with a file whose head holds one. Their records
// come last: those held on the commit's file, then on the parent's, each in the listing's order.
//
// A text file, the commit's own or the one it is compared with, is read only where it is at most
// blobBound bytes, and one above that refuses the push: a file passed over, or read in part, would
// pass lines unread. The commit's file is read whole, and the file it is compared with a line at a
// time, passed over once it has shown every line of the commit's, and never asked of cat-file where
// the commit's file has no line to take. A listing of another shape fails the read (rawShape).
// Each failure names the commit or the tree by its kind.
func (g *Guard) fileLines(ctx context.Context, dir, kind, commit string, parents int, emit func(Record) error) error {
	args := []string{"diff-tree", "-r", "-M", "--no-commit-id", "--raw", "-z"}
	// parent is the commit's parent, which has the files the commit's are compared with.
	var parent string
	if parents == 0 {
		// A root commit, which has no parent, and a tree are listed against the tree that holds
		// nothing, so that each file they hold is listed as added.
		args = append(args, emptyTree(commit))
	} else {
		parent = commit + "^"
	}
	files := fileReader{g: g, ctx: ctx, dir: dir, kind: kind, commit: commit, emit: emit}
	// entry is the listing's entry being read, status its letter, and paths how many of its paths
	// are still to come.
	var entry rawEntry
	var status byte
	paths := 0
	_, err := g.gitWith(ctx, dir, func(out io.Reader) error {
		err := eachField(out, 0, func(field []byte) error {
			field, ended := bytes.CutSuffix(field, []byte{0})
			switch {
			case !ended:
				return rawShape(kind, commit)
			case paths == 0:
				var ok bool
				if entry, status, ok = rawHead(string(field), parent); !ok {
					return rawShape(kind, commit)
				}
				paths = 1
				if status == 'R' || status == 'C' {
					paths = 2
				}
				return nil
			case len(field) == 0:
				return rawShape(kind, commit)
			}
			paths--
			// named is whether field is the path a file is added or renamed to.
			named := paths == 0 && (status == 'A' || status == 'R')
			switch {
			case entry.ours == "" && !named:
				return nil
			case paths > 0:
				entry.from = string(field)
				return nil
			}
			entry.path = string(field)
			if named {
				if err := emit(pathRecord(entry.path)); err != nil {
					return err
				}
			}
			if entry.ours == "" {
				return nil
			}
			if entry.from == "" {
				entry.from = entry.path
			}
			return files.read(entry)
		})
		if err == nil && paths > 0 {
			err = rawShape(kind, commit)
		}
		return err
	}, append(args, commit)...)
	return files.end(err)
}

// rawEntry is what Guard.fileLines reads of one entry of diff-tree's raw listing, which -z writes
// as ":<parent's mode> <commit's mode> <parent's object> <commit's object> <status>[<score>]", then
// the path, and for a rename or a copy (status R or C) the path the parent has the file at first;
// and what Guard.mergeLines reads of one path of a merge's files.
type rawEntry struct {
	// ours is the commit's blob lines are read from, and "" where the entry adds no line.
	ours string
	// theirs are the files ours is compared with, each blob once, and none where it is compared
	// with none: a commit's parent's file, or the files a merge's parents have at its path.
	theirs []parentFile
	// path is where the commit has the file, and from where the parent has it: path but for a
	// rename or a copy.
	path, from string
}

// parentFile is a file a commit's file is compared with: its blob, and the parent that has it, in
// whose tree git's own diff decides whether a blob with a zero byte is binary
// (fileReader.heldLines).
type parentFile struct {
	blob, parent string
}

// fileKey is a parent's file as git's answer for it is kept (fileReader.heldLines): by its path and
// its blob, since two parents of a merge can hold two blobs at one path.
type fileKey struct {
	path, blob string
}

// rawHead is the entry whose first field, ahead of its paths, is field, its file compared with
// parent's, and the entry's status letter. ok is false for a field of another shape. Of each file
// the commit has as a blob (blobMode):
//
//   - a modification or a rename that leaves the parent's blob as it is, which changes the file's
//     mode or its path alone, adds no line, and nothing of it is read;
//   - any other modification or rename is compared with the parent's file it changes, where that
//     is a blob;
//   - and an added file, the new side of a change of type, and any other change is compared with
//     no file, so that its every line is added.
//
// A file the commit removes, and a submodule, which holds no line of this repository's, add none.
func rawHead(field, parent string) (entry rawEntry, status byte, ok bool) {
	theirs, ours, status, ok := rawMeta(field)
	switch {
	case ours == "":
	case status != 'M' && status != 'R':
		entry.ours = ours
	case theirs != ours:
		entry.ours = ours
		if theirs != "" {
			entry.theirs = []parentFile{{theirs, parent}}
		}
	}
	return entry, status, ok
}

// rawMeta is the head of an entry of diff-tree's raw listing, field, as the parent's object and
// the commit's, each "" where that side is no blob (blobMode), and the entry's status letter. ok
// is false for a field of another shape.
func rawMeta(field string) (theirs, ours string, status byte, ok bool) {
	meta, ok := strings.CutPrefix(field, ":")
	fields := strings.Fields(meta)
	if !ok || len(fields) != 5 {
		return "", "", 0, false
	}
	theirBlob, theirMode := blobMode(fields[0])
	ourBlob, ourMode := blobMode(fields[1])
	if theirBlob {
		theirs = fields[2]
	}
	if ourBlob {
		ours = fields[3]
	}
	return theirs, ours, fields[4][0], theirMode && ourMode
}

// blobMode is whether mode, a mode of diff-tree's raw listing, is that of a file git holds as a
// blob, which lines are read from: a regular file, or a symbolic link, whose target is its
// content. A gitlink (0o160000) is a submodule's commit, of which this repository holds no line,
// and 000000 is the side of a change that has no file. ok is false where mode is no octal number.
func blobMode(mode string) (blob, ok bool) {
	bits, err := strconv.ParseUint(mode, 8, 32)
	kind := bits & 0o170000
	return kind == 0o100000 || kind == 0o120000, err == nil
}

// rawShape is the failure of a listing of the files of commit, a commit, a tree or a merge (kind),
// that holds an entry of a shape diff-tree does not write: a listing misread would be of other
// files than the commit's.
func rawShape(kind, commit string) error {
	return fmt.Errorf("git diff-tree of %s %s wrote an entry of a shape it does not write", kind, short(commit))
}

// pathRecord is the record of a path the destination would hold that it does not hold already
// (Guard.fileLines, Guard.mergeLines): the path is its label, its text and its Path.
func pathRecord(path string) Record {
	return Record{Label: path, Text: path, Path: path}
}

// fileReader reads the files of one commit, commit, of kind "commit", "tree" or "merge", which a
// failure names it by (Guard.fileLines, Guard.mergeLines), and hands emit their lines. The files
// are read through one cat-file --batch, batch, started at the first file read, and the entries
// held back wait in held, in the order they are read, until the read ends (fileReader.end).
type fileReader struct {
	g            *Guard
	ctx          context.Context
	dir          string
	kind, commit string
	emit         func(Record) error
	batch        *blobBatch
	held         []heldEntry
}

// read hands emit the lines the commit's file of entry adds, or holds entry back
// (fileReader.entryLines). It starts the batch at the first file read, and a batch that does not
// start fails the read with Guard.startGit's answer.
func (r *fileReader) read(entry rawEntry) error {
	if r.batch == nil {
		started, err := r.g.startGit(r.ctx, r.dir, "cat-file", "--batch")
		if err != nil {
			return err
		}
		r.batch = &blobBatch{gitBatch: started}
	}
	on, noted, err := r.entryLines(entry, nil, nil)
	if on != holdNone {
		r.held = append(r.held, heldEntry{entry, on, noted})
	}
	return err
}

// end ends the read, whose failure so far is err: where err is nil, it hands emit the lines of the
// entries held back (fileReader.heldLines), and then it closes the batch, where one started, which
// answers the read's failure (gitBatch.close).
func (r *fileReader) end(err error) error {
	if err == nil && len(r.held) > 0 {
		err = r.heldLines()
	}
	if r.batch != nil {
		err = r.batch.close(err)
	}
	return err
}

// entryLines hands emit the lines the commit's file of entry adds (fileReader.read,
// fileReader.heldLines). ours and theirs are git's answers for the commit's files and the parents'
// (Guard.binaries): true is a binary file, never asked of cat-file, and a nil map is git not yet
// asked, where a file whose head holds a zero byte is passed over unread and noted. The commit's
// own holds the entry back on it, and the parents' noted files hold it back on them, all of them,
// unless the files read hold every line of the commit's. own is the commit's lines no parent's
// file read so far has shown.
func (r *fileReader) entryLines(entry rawEntry, ours map[string]bool, theirs map[fileKey]bool) (hold, []parentFile, error) {
	// unread is the failure of the read of the file at path, the commit's own or, where parent is
	// true, a parent's: err, and where err is nil the file's size, size bytes, above the bound.
	unread := func(parent bool, path string, size int64, err error) error {
		whose := r.kind + " " + short(r.commit) + "'s"
		switch {
		case parent && r.kind == "merge":
			whose = "a parent of " + whose
		case parent:
			whose = "the parent of " + whose
		}
		if err != nil {
			return fmt.Errorf("%s file %s could not be read: %w", whose, shownText(path), err)
		}
		return fmt.Errorf("%s file %s is %d bytes, more than the %d bytes a %s's file is read up to", whose, shownText(path), size, r.g.blobBound, r.kind)
	}
	if ours[entry.path] {
		return holdNone, nil, nil
	}
	file, zero, over, err := r.batch.text(entry.ours, r.g.blobBound, ours != nil)
	switch {
	case err != nil || over > 0:
		return holdNone, nil, unread(false, entry.path, over, err)
	case zero:
		return holdOurs, nil, nil
	}
	// own is nil where the commit's file is compared with no file, or with none but files git
	// calls binary, which hold no line.
	var own map[string]bool
	var noted []parentFile
	for _, their := range entry.theirs {
		if theirs[fileKey{entry.from, their.blob}] {
			continue
		}
		if own == nil {
			own = map[string]bool{}
			for line := range strings.Lines(file) {
				if text := lineText(line); strings.TrimSpace(text) != "" {
					own[text] = true
				}
			}
		}
		if len(own) == 0 {
			break
		}
		zero, over, err := r.batch.eachLine(their.blob, r.g.blobBound, theirs != nil, func(line []byte) bool {
			// The lookup reads the line without a copy of it, which delete makes.
			if own[string(line)] {
				delete(own, string(line))
			}
			return len(own) > 0
		})
		switch {
		case err != nil || over > 0:
			return holdNone, nil, unread(true, entry.from, over, err)
		case zero:
			noted = append(noted, their)
		}
	}
	switch {
	case own != nil && len(own) == 0:
		return holdNone, nil, nil
	case len(noted) > 0:
		return holdTheirs, noted, nil
	}
	at := 0
	for line := range strings.Lines(file) {
		at++
		text := lineText(line)
		if strings.TrimSpace(text) == "" || (own != nil && !own[text]) {
			continue
		}
		if err := r.emit(Record{Label: entry.path, Text: text, Path: entry.path, FirstLine: at}); err != nil {
			return holdNone, nil, err
		}
	}
	return holdNone, nil, nil
}

// hold is the file of an entry whose head holds a zero byte git has not been asked about: none,
// the commit's own, or the parents' files it is compared with (fileReader.entryLines).
type hold int

const (
	holdNone hold = iota
	holdOurs
	holdTheirs
)

// heldEntry is an entry held back, the file that holds it, and where that is the parents' files,
// noted, those of them git is to be asked about (fileReader.entryLines).
type heldEntry struct {
	rawEntry
	on    hold
	noted []parentFile
}

// heldLines hands emit the lines of the entries held back (fileReader.end): first those held on
// the commit's file, in the listing's order, with git's answer for those files, then those held on
// the parents' files, some of them by that read, in the listing's order, with both answers. git is
// asked about the parents' noted files once a parent, in the order the entries first name each, so
// a commit of one parent asks once.
func (r *fileReader) heldLines() error {
	var ours map[string]bool
	var paths []string
	for _, entry := range r.held {
		if entry.on == holdOurs {
			paths = append(paths, entry.path)
		}
	}
	if len(paths) > 0 {
		var err error
		if ours, err = r.g.binaries(r.ctx, r.dir, r.kind, r.commit, emptyTree(r.commit), r.commit, paths); err != nil {
			return err
		}
	}
	// parents are the parents whose files the entries still held name, in the order each is first
	// named, and asked the files of each.
	var parents []string
	asked := map[string][]fileKey{}
	for i := range r.held {
		held := &r.held[i]
		if held.on == holdOurs {
			var err error
			if held.on, held.noted, err = r.entryLines(held.rawEntry, ours, nil); err != nil {
				return err
			}
		}
		for _, file := range held.noted {
			if _, ok := asked[file.parent]; !ok {
				parents = append(parents, file.parent)
			}
			asked[file.parent] = append(asked[file.parent], fileKey{held.from, file.blob})
		}
	}
	if len(parents) == 0 {
		return nil
	}
	theirs := map[fileKey]bool{}
	for _, parent := range parents {
		paths = paths[:0]
		for _, file := range asked[parent] {
			paths = append(paths, file.path)
		}
		binary, err := r.g.binaries(r.ctx, r.dir, r.kind, r.commit, emptyTree(r.commit), parent, paths)
		if err != nil {
			return err
		}
		for _, file := range asked[parent] {
			theirs[file] = binary[file.path]
		}
	}
	for _, entry := range r.held {
		if entry.on == holdTheirs {
			if _, _, err := r.entryLines(entry.rawEntry, ours, theirs); err != nil {
				return err
			}
		}
	}
	return nil
}

// emptyTree is the tree that holds nothing, in the hash commit's id is of (64 hex digits: SHA-256).
func emptyTree(commit string) string {
	if len(commit) == 64 {
		return "6ef19b41225c5369f1c104d45d8d85efa9b057b53b14b4b9b939dd74decc5321"
	}
	return "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
}

// binaries is which of paths git's own diff calls binary in to, commit or its parent, against the
// tree that holds nothing, so that git decides each blob of to on its own, from its content, its
// diff attribute and its driver's config, and reads no blob of another commit, which a partial
// clone can lack. commit is a commit, a tree or a merge (kind), which a failure names it by:
//
//	GIT_GLOB_PATHSPECS=0 GIT_NOGLOB_PATHSPECS=0 GIT_ICASE_PATHSPECS=0 \
//	git -c core.bigFileThreshold=<blobBound> --literal-pathspecs \
//		diff-tree -r -z --numstat --no-renames <from> <to> -- <paths>
//
// Each field, "<added>\t<deleted>\t<path>\0", is cut at its first two tabs, a path can hold one,
// and "-" for both counts is binary. A call takes at most numstatBound bytes of paths. A path git
// calls text, or prints nothing for, is read as text. Another shape, or git's failure, fails.
func (g *Guard) binaries(ctx context.Context, dir, kind, commit, from, to string, paths []string) (map[string]bool, error) {
	// The threshold goes on these calls alone: on any other, git would call a text file above the
	// bound binary from its size, and the guard would skip it. Here each file's head holds a zero
	// byte, so where no driver decides, its size gives the answer its content would, unloaded.
	threshold := "core.bigFileThreshold=" + strconv.FormatInt(g.blobBound, 10)
	// git refuses --literal-pathspecs beside a global glob or icase setting, which a hook inherits;
	// GIT_NOGLOB_PATHSPECS, which git accepts beside it and which changes no answer there, is set
	// to 0 so the call's pathspec settings are its command line's. No other git names a pathspec.
	env := []string{"GIT_GLOB_PATHSPECS=0", "GIT_NOGLOB_PATHSPECS=0", "GIT_ICASE_PATHSPECS=0"}
	binary := map[string]bool{}
	for len(paths) > 0 {
		n, size := 0, 0
		for n < len(paths) && (n == 0 || size+len(paths[n])+1 <= g.numstatBound) {
			size += len(paths[n]) + 1
			n++
		}
		var shape error
		_, err := g.gitFed(ctx, child{dir: dir, env: env}, func(out io.Reader) error {
			return eachField(out, 0, func(field []byte) error {
				added, rest, _ := bytes.Cut(field, []byte{'\t'})
				deleted, path, ok := bytes.Cut(rest, []byte{'\t'})
				path, ended := bytes.CutSuffix(path, []byte{0})
				switch {
				case !ok || !ended || len(path) == 0:
				case string(added) == "-" && string(deleted) == "-":
					binary[string(path)] = true
					return nil
				case counted(added) && counted(deleted):
					return nil
				}
				shape = fmt.Errorf("git diff-tree --numstat of %s %s wrote a field of a shape it does not write", kind, short(commit))
				return shape
			})
		}, append([]string{"-c", threshold, "--literal-pathspecs", "diff-tree", "-r", "-z", "--numstat", "--no-renames", from, to, "--"}, paths[:n]...)...)
		switch {
		case err == nil:
		case shape != nil && errors.Is(err, shape):
			return nil, err
		default:
			return nil, fmt.Errorf("git diff-tree --numstat of %s %s: %w", kind, short(commit), err)
		}
		paths = paths[n:]
	}
	return binary, nil
}

// counted is whether field is a count of lines as numstat writes one: decimal digits.
func counted(field []byte) bool {
	return len(field) > 0 && len(bytes.TrimLeft(field, "0123456789")) == 0
}

// lineText is line with its line ending off: a trailing "\n", then one trailing "\r". It is the
// text a line of a commit's file and a line of the file it is compared with are compared by, and
// the text of the line's record (fileReader.entryLines).
func lineText[T string | []byte](line T) T {
	if n := len(line); n > 0 && line[n-1] == '\n' {
		line = line[:n-1]
	}
	if n := len(line); n > 0 && line[n-1] == '\r' {
		line = line[:n-1]
	}
	return line
}

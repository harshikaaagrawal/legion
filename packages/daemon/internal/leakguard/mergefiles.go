package leakguard

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
)

// mergeLines hands emit the paths and the lines a merge adds of its own, read from its files and
// not from its combined diff (the last paragraph says why). What a merge publishes of its own is
// in the files that differ from every parent's: a file one parent has as it is came with that
// parent, and a parent is either a commit this same push adds, read as records of its own since
// Guard.commits lists every commit the destination does not reach, or a commit the destination
// already holds. A path at which no parent has anything is one the merge adds, and a record of
// its own. A file that differs from every parent's is compared with each parent's file at its path,
// each blob once (fileReader.entryLines): a line one of them holds is text that parent brings,
// wherever the merge puts it, and a line none of them holds is the merge's own. A parent's file
// that is absent or a submodule holds none, and a path the merge has no file at, or a submodule
// at, adds no line. The files are read as a commit's are (Guard.fileLines): one cat-file --batch,
// the same text rule, git's own diff deciding a file with a zero byte against the tree that has
// it, and a text file above blobBound, the merge's or a parent's, refuses the push. The records
// come in the order of the diff against the first parent, as a commit's come in its listing's: a
// path the merge adds hands emit its path just before its lines, but for the entries held back for
// git's answer on a file with a zero byte, whose lines come last (fileReader.heldLines).
//
// The paths are those at which the merge's tree differs from every parent's. One diff-tree reads
// every parent, from a line "<merge> <parent>" each on its standard input, which it reads as the
// merge against that parent alone, where one git a parent would be 95 for the widest of the
// fork's release merges:
//
//	git diff-tree --stdin --always -r --no-renames -z
//
// The diffs are read as git writes them (eachField), and of them the read keeps, until the last
// is read, each path the first lists, with the merge's blob there and each parent's. --always
// writes the merge's id ahead of each parent's diff, an empty one too, so the answer splits into
// one diff a parent in the order they were asked for; without it a parent the merge matches would
// leave no mark, and the next parent's diff would be counted as its. git writes back as it is a
// line that does not start with an object id, and a diff headed by anything but the merge's id, or
// a count of diffs other than the count of parents, fails the read. A second id that names a tree
// git has already loaded, such as the merge's own tree, is answered with the merge's header, an
// empty diff and exit 0, which the read would count as a parent the merge matches; any other id
// that is not a commit stops git with exit 128 (git 2.47.3). No such parent reaches this read:
// git show's %P prints a parent line as it is, a tree's id included, but the merge is one of the
// commits Guard.commits listed, whose git rev-list --parents refuses a commit with a parent that
// is not a commit (exit 128) before any commit's records are read (Guard.pushRecords). Renames are
// off: a file renamed from a parent's path is at a path that parent has no file at, so its lines
// are added unless a parent holds them at that path, which reads more than the least and never
// less.
//
// A merge is not read from its combined diff (git diff-tree -c), which would be its resolution
// but for a defect: combine-diff.c marks the parent a line was lost from as 1<<parent in an int,
// so from 33 parents a mark lands on parent n-32, and at 64 a line only the merge adds is not
// written (git 2.47.3 writes it again at 65 and 66). Merges that wide are pushed: the fork's
// tagged release merges on cybermonklabs/oh-my-pi, v18.18.6-sami.20261117-013345,
// v18.18.6-sami.20261119-162325 and v18.18.6-sami.20261122-091943, have 51, 73 and 95 parents.
func (g *Guard) mergeLines(ctx context.Context, dir, merge string, parents []string, emit func(Record) error) error {
	var asked strings.Builder
	asked.Grow(len(parents) * (2*len(merge) + 2))
	for _, parent := range parents {
		asked.WriteString(merge)
		asked.WriteByte(' ')
		asked.WriteString(parent)
		asked.WriteByte('\n')
	}
	// listedPath is a path the first diff lists: entry, the merge's file there and the parents'
	// files it is compared with; diffs, how many of the diffs read so far list the path, counted
	// only while each one has, since a path one diff leaves out is one the merge has as that
	// parent has it; and added, whether each of them lists it as one the merge adds.
	type listedPath struct {
		entry rawEntry
		diffs int
		added bool
	}
	// listed are the paths the first diff lists, in its order, each at its index.
	index := map[string]int{}
	var listed []listedPath
	diffs := 0
	// theirs, ours and status are the entry whose path comes next, where head is true.
	var theirs, ours string
	var status byte
	head := false
	_, err := g.gitFed(ctx, child{dir: dir, stdin: strings.NewReader(asked.String())}, func(out io.Reader) error {
		return eachField(out, 0, func(field []byte) error {
			field, ended := bytes.CutSuffix(field, []byte{0})
			switch {
			case !ended || len(field) == 0:
				return rawShape("merge", merge)
			case !head && field[0] != ':':
				if string(field) != merge {
					return fmt.Errorf("git diff-tree of merge %s headed a diff with another commit", short(merge))
				}
				diffs++
				return nil
			case !head:
				var ok bool
				if theirs, ours, status, ok = rawMeta(string(field)); !ok || diffs == 0 {
					return rawShape("merge", merge)
				}
				head = true
				return nil
			}
			head = false
			at, seen := index[string(field)]
			switch {
			case !seen && diffs == 1:
				path := string(field)
				at = len(listed)
				index[path] = at
				listed = append(listed, listedPath{entry: rawEntry{ours: ours, path: path, from: path}, added: true})
			case !seen || listed[at].diffs != diffs-1:
				return nil
			}
			kept := &listed[at]
			kept.diffs = diffs
			kept.added = kept.added && status == 'A'
			switch {
			case theirs == "", kept.entry.ours == "":
			case theirs == ours:
				// That parent has the merge's file as it is, and so brings every line of it: the
				// merge's file is read no more, nor compared with another parent's.
				kept.entry.ours = ""
				kept.entry.theirs = nil
			case !slices.ContainsFunc(kept.entry.theirs, func(file parentFile) bool { return file.blob == theirs }):
				// A diff past the last parent's fails the read once it ends.
				kept.entry.theirs = append(kept.entry.theirs, parentFile{theirs, parents[min(diffs, len(parents))-1]})
			}
			return nil
		})
	}, "diff-tree", "--stdin", "--always", "-r", "--no-renames", "-z")
	switch {
	case err != nil:
		return err
	case head:
		return rawShape("merge", merge)
	case diffs != len(parents):
		return fmt.Errorf("git diff-tree of merge %s answered %d diffs for its %d parents", short(merge), diffs, len(parents))
	}
	files := fileReader{g: g, ctx: ctx, dir: dir, kind: "merge", commit: merge, emit: emit}
	for _, kept := range listed {
		if kept.diffs != diffs {
			continue
		}
		if kept.added {
			if err = emit(pathRecord(kept.entry.path)); err != nil {
				break
			}
		}
		if kept.entry.ours == "" {
			continue
		}
		if err = files.read(kept.entry); err != nil {
			break
		}
	}
	return files.end(err)
}

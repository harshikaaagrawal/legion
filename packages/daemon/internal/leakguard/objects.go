package leakguard

import (
	"context"
	"fmt"
	"iter"
	"regexp"
	"slices"
	"strings"
)

// tagRecords hands emit the records of the tag object sha names, where it names one, and of each
// tag that tag is of in turn, until the object a tag is of is no tag: "tag <short> name" for the
// name the tag holds, one for each other header but the object it is of and that object's type,
// which the chain is followed by, labelled by its name where git itself writes it, such as "tag
// <short> tagger" (headerRecord, tagHeaders, objectHeaders), and "tag <short> message". The
// object and the type followed are the first object line and the first type line, which are the
// ones git follows a tag by, and a later line of either is a header like any other. A tag object
// holds its own name, which it publishes as it publishes its message, and a chain's inner tag
// publishes a name no ref need name. A tag in read, one the destination holds or one this push
// read already, is not read, nor is the tag it is of, which the destination holds or this push
// read with it. git is asked the type of sha alone, since a tag's headers name the type of the
// object it is of:
//
//	git cat-file -t <sha>
//	git cat-file tag <sha>
//
// each run in dir and fetching nothing (fetchesNothing), as the reads of what dir has are. It
// answers too the object the chain ends at, sha itself where sha names no tag, and its type, kind,
// which Guard.pushRecords reads where it is a blob or a tree; and neither where that object is in
// read, or the chain ends at a tag in read. An error of emit stops the read and is the answer. A
// tag whose object is no object id fails the read, so git is never handed a revision expression.
func (g *Guard) tagRecords(ctx context.Context, dir, sha string, read map[string]bool, emit func(Record) error) (kind, object string, err error) {
	if read[sha] {
		return "", "", nil
	}
	if kind, err = g.gitFed(ctx, child{dir: dir, env: fetchesNothing}, nil, "cat-file", "-t", sha); err != nil {
		return "", "", err
	}
	kind = strings.TrimSpace(kind)
	for kind == "tag" && !read[sha] {
		read[sha] = true
		out, err := g.gitFed(ctx, child{dir: dir, env: fetchesNothing}, nil, "cat-file", "tag", sha)
		if err != nil {
			return "", "", err
		}
		headers, message, _ := strings.Cut(out, "\n\n")
		label := "tag " + short(sha)
		sha, kind = "", ""
		for name, value := range objectHeaders(headers) {
			var record Record
			switch {
			case name == "object" && sha == "":
				sha = value
				continue
			case name == "type" && kind == "":
				kind = value
				continue
			case name == "tag":
				record = Record{Label: label + " name", Text: value}
			default:
				record = headerRecord(label, name, value, tagHeaders)
			}
			if err := emit(record); err != nil {
				return "", "", err
			}
		}
		if !isObjectID(sha) {
			return "", "", fmt.Errorf("%s names no object id as the object it is of", label)
		}
		if err := emit(Record{Label: label + " message", Text: message}); err != nil {
			return "", "", err
		}
	}
	if read[sha] {
		return "", "", nil
	}
	return kind, sha, nil
}

// blobRecords hands emit the records of a blob a push publishes, which a ref can be at and a tag
// chain can end at with no tree to give it a path: each line of it, blank ones aside, as of a file
// a commit adds, read through the push's batch (Guard.pushRecords) within the bound a commit's
// file is read in (blobBound). Each record is labelled "blob <short>", as a commit's identities and
// message are labelled by the commit, and carries its line, counted from 1, as its FirstLine and no
// Path. A blob whose head holds a zero byte adds no line: no path gives it an attribute, so git's
// own diff would call it binary. A text blob above blobBound refuses the push as a setup failure
// naming it and its size, and the batch reads nothing after it.
func (g *Guard) blobRecords(batch *blobBatch, blob string, emit func(Record) error) error {
	file, zero, over, err := batch.text(blob, g.blobBound, false)
	switch {
	case err != nil:
		return fmt.Errorf("blob %s could not be read: %w", short(blob), err)
	case over > 0:
		return fmt.Errorf("blob %s is %d bytes, more than the %d bytes a blob is read up to", short(blob), over, g.blobBound)
	case zero:
		return nil
	}
	label := "blob " + short(blob)
	at := 0
	for line := range strings.Lines(file) {
		at++
		if text := lineText(line); strings.TrimSpace(text) != "" {
			if err := emit(Record{Label: label, Text: text, FirstLine: at}); err != nil {
				return err
			}
		}
	}
	return nil
}

// treeRecords hands emit the records of a tree a push publishes, which a ref can be at and a tag
// chain can end at: the tree is read as a root commit's files are (Guard.fileLines), each path it
// holds a file or a submodule at, each just before the lines of its file, and each line of each
// text file, blank ones aside, within the bound a commit's file is read in.
func (g *Guard) treeRecords(ctx context.Context, dir, tree string, emit func(Record) error) error {
	return g.fileLines(ctx, dir, "tree", tree, 0, emit)
}

// objectHeaders are the headers of a commit or a tag object, as git cat-file writes them ahead of
// the blank line its message follows: each header's name and value, in the order of headers. A
// header is a line "<name> <value>", or a name alone, whose value is empty, and each line after it
// that starts with a space carries its value on, which is how git writes a value of more than one
// line: a merge's mergetag, which holds the whole tag object the merge is of, or a signature. Such
// a value is its lines joined by newlines, each with that space off.
func objectHeaders(headers string) iter.Seq2[string, string] {
	return func(yield func(name, value string) bool) {
		for rest := headers; rest != ""; {
			header := rest
			_, rest, _ = strings.Cut(rest, "\n")
			for strings.HasPrefix(rest, " ") {
				_, rest, _ = strings.Cut(rest, "\n")
			}
			name, value, _ := strings.Cut(strings.TrimSuffix(header[:len(header)-len(rest)], "\n"), " ")
			if !yield(name, strings.ReplaceAll(value, "\n ", "\n")) {
				return
			}
		}
	}
}

// commitHeaders and tagHeaders are the names of the headers git itself writes in a commit object
// and in a tag object, as git 2.47.3's source writes them: a commit's tree, parent, author,
// committer and encoding (commit.c's standard_header_field), its mergetag (commit.c's
// handle_signed_tag) and its signature (commit.c's gpg_sig_headers), and a tag's object, type, tag
// and tagger (builtin/tag.c's create_tag) and the signature of its other hash, which git writes
// as a commit's (builtin/tag.c's do_sign, through commit.c's add_header_signature).
var (
	commitHeaders = []string{"tree", "parent", "author", "committer", "encoding", "mergetag", "gpgsig", "gpgsig-sha256"}
	tagHeaders    = []string{"object", "type", "tag", "tagger", "gpgsig", "gpgsig-sha256"}
)

// headerRecord is the record of a header, name and value (objectHeaders), of the commit or the tag
// label names ("commit 1a2b3c4"). Its text, which the rules read, is the whole header, its name
// with its value, since the object publishes both and a header can be a name alone. Its label
// names the header where the name is one of own, the names git itself writes, and is "<label>
// header" for any other: such a name is the push's own text, which a label would carry into the
// report though no rule reads a label (RuleSet.scan).
func headerRecord(label, name, value string, own []string) Record {
	text := name + " " + value
	if !slices.Contains(own, name) {
		name = "header"
	}
	return Record{Label: label + " " + name, Text: text}
}

// identityDate is what follows the identity in a commit's author or committer line: the date, as
// seconds since the epoch and a zone (" 1700000000 +0000").
var identityDate = regexp.MustCompile(`^ [0-9]+ [+-][0-9]{4}$`)

// identityLine is whether value, the value of an author or a committer line of a commit's, is
// identity, the name and email git show formats of that line (%an <%ae>, %cn <%ce>), followed by
// its date alone (identityDate): a line the commit's record of that identity holds already, the
// date aside, which names nothing.
func identityLine(value, identity string) bool {
	date, ok := strings.CutPrefix(value, identity)
	return ok && identityDate.MatchString(date)
}

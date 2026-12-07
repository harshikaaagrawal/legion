package leakguard

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/sjawhar/legion/daemon/internal/procgroup"
	"github.com/sjawhar/legion/daemon/internal/redact"
)

// gitPins is the configuration every git this package starts reads last: no hook and no
// file-system monitor runs, whatever the repository's own configuration names; no replacement
// object stands in for a commit, so the records read are the commits the push would send; a path
// is printed as it is, rather than with its non-ASCII bytes escaped, so that what the rules read
// is the path the destination would hold; and git show writes UTF-8, whatever
// i18n.logOutputEncoding — or i18n.commitEncoding, which git show falls back to where
// i18n.logOutputEncoding is unset — the repository's configuration or a `git -c` on the push
// (GIT_CONFIG_PARAMETERS) names, which a command line's -c outranks: in UTF-16 each letter would
// hold a zero byte, and the fields Guard.commitRecords splits git show's answer into at zero bytes
// would be single letters, a merge's parents read as one.
var gitPins = []string{
	"--no-replace-objects",
	"-c", "core.quotePath=false",
	"-c", "core.hooksPath=/dev/null",
	"-c", "core.fsmonitor=false",
	"-c", "i18n.logOutputEncoding=UTF-8",
}

// gitArgv is one git command with the pins in front of it, which is how every git of this
// package is started: a shape written out twice is one a later pin can be added to once.
func gitArgv(args ...string) []string {
	return append(append([]string{"git"}, gitPins...), args...)
}

// Update is one line of what git hands a pre-push hook on standard input: the ref being pushed,
// the commit it is at, the ref it is being pushed to, and the commit the destination holds there.
// A sha of all zeros means the ref is not there: on the local side a deletion, on the remote side
// a ref the push creates.
type Update struct {
	LocalRef  string
	LocalSHA  string
	RemoteRef string
	RemoteSHA string
}

// Line is the update as git writes it to a pre-push hook, which is how the shared check reads it.
func (u Update) Line() string {
	return strings.Join([]string{u.LocalRef, u.LocalSHA, u.RemoteRef, u.RemoteSHA}, " ")
}

// ref is the name the destination would hold, which is the name a push publishes. A deletion
// names only the remote ref; a push of a local ref to no remote ref at all can only report the
// local one.
func (u Update) ref() string {
	if u.RemoteRef != "" {
		return u.RemoteRef
	}
	return u.LocalRef
}

// deletion reports whether this update has no local commit to push.
func (u Update) deletion() bool {
	return u.LocalSHA == "" || zeroSHA(u.LocalSHA)
}

// ParseUpdates reads git's pre-push lines, four fields a line, as a `legion leak-check` standing
// in for a pre-push hook reads them from its own standard input. A line with another field count
// is refused rather than guessed at: a check that misread its input would scan the wrong commits.
func ParseUpdates(r io.Reader) ([]Update, error) {
	var updates []Update
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 4 {
			return nil, fmt.Errorf("a pre-push line holds %d fields, not the four git writes", len(fields))
		}
		updates = append(updates, Update{LocalRef: fields[0], LocalSHA: fields[1], RemoteRef: fields[2], RemoteSHA: fields[3]})
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return updates, nil
}

// PushRequest is one push: the repository it is made from, the remote it is made to, and what it
// would move there.
type PushRequest struct {
	// Dir is the repository the push is made from, which the shared check and the git commands
	// that read the records both run in, and which a URL that is a relative local path is read
	// against (againstDir).
	Dir string
	// Remote is the remote's name, as git hands it to a pre-push hook ("origin"): for a push to a
	// URL rather than to a remote (`git push <url>`), git hands the URL as typed here.
	Remote string
	// URL is the remote's URL, as git hands it to a pre-push hook. The destination repository is
	// read from it (RepoFromURL).
	URL string
	// Updates is what the push would move, one entry per ref.
	Updates []Update
}

// PushName is what a refusal and a setup failure of a push call the write: "the push to origin",
// the remote as git named it to the hook and as shownText shows it, and "the push" where the
// caller has no remote's name. It is exported because a caller that reports a failure of its own
// before the guard runs — `legion leak-check pre-push` reading git's update lines — must name the
// write in the same words the guard would, and two copies of one sentence are two that drift
// apart.
func PushName(remote string) string {
	if remote == "" {
		return "the push"
	}
	return "the push to " + shownText(remote)
}

// Push checks a push before it is made. The shared check runs in its pre-push shape — the update
// lines on its standard input, the repository as its working directory — and then, where a rule is
// named and for a destination GitHub reports public, the deployment's private-name rules read the
// push's records: each ref name; for each annotated tag the destination does not hold, along the
// chain of tags it is of, the tag's name, its tagger, each other header and its message
// (Guard.tagRecords); for each commit neither the destination nor its public fork parent already
// holds, the author, the committer, each other header (a merge's mergetag), the message, each
// added or renamed path, and each added line; and for a blob or a tree a ref or a tag is at, the
// blob's lines or the tree's paths and lines (Guard.blobRecords, Guard.treeRecords). Where no rule
// is named, no visibility is read and no git reads a commit. Under a deployment that runs no
// shared check (sharedCheck) the rules are the whole of it.
//
// What the destination already holds, the commits and the tag objects, blobs and trees at its
// refs, is read from the destination itself, once, where an update is no deletion
// (Guard.advertised), and a read that fails refuses the push as a setup failure naming the URL.
// No ref of the repository's own says what it holds: git moves
// refs/remotes/<remote>/* for a push to whatever URL the remote pushes to at the time, a
// rehearsal's pushurl included, and a ref can be written by hand.
// After that read the guard checks for a public fork parent and counts its advertised history
// as held too. It reports a failed parent read without refusing the push.
//
// The records are scanned one at a time as they are read (pass), so the rule pass never holds the
// push's whole content: a commit's files are read one at a time (Guard.fileLines).
func (g *Guard) Push(ctx context.Context, req PushRequest) error {
	what := PushName(req.Remote)
	check, err := g.sharedCheck(what)
	if err != nil {
		return err
	}
	defer check.remove()
	if check.path != "" {
		var lines strings.Builder
		for _, update := range req.Updates {
			lines.WriteString(update.Line())
			lines.WriteString("\n")
		}
		// bash runs the check rather than the check running itself: that is the shape git's own
		// pre-push hook calls it in, and the one the check documents for a push.
		if err := g.shared(ctx, what, child{
			argv:  []string{"bash", check.path, req.Remote, req.URL},
			dir:   req.Dir,
			stdin: strings.NewReader(lines.String()),
		}); err != nil {
			return err
		}
	}
	rules, err := g.rules(what)
	if err != nil {
		return err
	}
	if rules == nil {
		return nil
	}
	slug := RepoFromURL(req.URL)
	public, err := g.scanThrough(ctx, what, slug)
	if err != nil {
		return err
	}
	if !public {
		return nil
	}
	var not string
	var objects []string
	var parent parentHistory
	if slices.ContainsFunc(req.Updates, func(update Update) bool { return !update.deletion() }) {
		not, objects, err = g.advertised(ctx, req.Dir, req.URL)
		if err != nil {
			return &SetupFailure{What: what, Why: "the destination's refs could not be read", Err: err}
		}
		if slug != "" {
			parent = g.readParent(ctx, req, slug)
			if parent.scratch != "" {
				defer g.removeParentScratch(ctx, req, parent.scratch)
			}
		}
	}
	pass := rules.newPass(ctx)
	if err := g.pushRecords(ctx, req, not, objects, parent, pass.add); err != nil && pass.err == nil {
		return &SetupFailure{What: what, Why: "what the push adds could not be read", Err: err}
	}
	return pass.end(what)
}

// pushRecords hands emit everything a push would publish, as records, update by update: the ref
// name; then the records of each annotated tag along the chain the update's local side is at,
// down to the first tag the destination holds or this push read already (Guard.tagRecords); then,
// where that side or the chain is at a blob or a tree neither holds nor read, the blob's lines
// (Guard.blobRecords) or the tree's paths and lines (Guard.treeRecords), and else, for each commit
// the update would add, one for the author identity, one for the committer identity, one for each
// other header (Guard.commitRecords), one for the message, one for each added or renamed path and
// one for each added line. not is what the destination holds, as rev-list's exclusions, and
// objects the tag objects, blobs and trees it holds at its refs (Guard.advertised). parent is the
// fork parent's read (Guard.readParent). Every update's commits are listed before any record
// reaches emit. If a walk with the parent's exclusions fails, every update is listed again using
// only the destination's exclusions. A commit, a tag, a blob or a tree reached by two of the
// push's refs is read once. A deletion adds nothing, and a push of deletions alone reads nothing
// of the repository. An error of emit stops the read and is the answer. The guard reads no
// attribute and no config of its own: git's own diff decides whether a commit's file with a zero
// byte is binary (Guard.fileLines).
func (g *Guard) pushRecords(ctx context.Context, req PushRequest, not string, objects []string, parent parentHistory, emit func(Record) error) (err error) {
	updates, err := g.pushCommits(ctx, req, not, parent)
	var walk *parentWalkError
	switch {
	case errors.As(err, &walk):
		// One diagnostic describes both failures if the parent read was partial and the walk
		// with the remaining tips also fails. Cleanup can still report a separate failure.
		g.parentWarning(ctx, req, "the push is read as at main", errors.Join(parent.readErr, err))
		updates, err = g.pushCommits(ctx, req, not, parentHistory{})
	case parent.readErr != nil:
		g.parentWarning(ctx, req, parent.consequence, parent.readErr)
	}
	if err != nil {
		return err
	}
	// batch reads the push's commit objects and the blobs its refs are at, one git for the whole
	// push rather than one apiece, started at the first of them (start) and ended once the push is
	// read or has failed.
	var batch *blobBatch
	defer func() {
		if batch != nil {
			err = batch.close(err)
		}
	}()
	start := func() error {
		if batch != nil {
			return nil
		}
		started, err := g.startGit(ctx, req.Dir, "cat-file", "--batch")
		if err != nil {
			return err
		}
		batch = &blobBatch{gitBatch: started}
		return nil
	}
	// read are the commits, the tag objects, the blobs and the trees read already, and objects,
	// which the destination holds and are never read.
	read := make(map[string]bool, len(objects))
	for _, object := range objects {
		read[object] = true
	}
	for i, update := range req.Updates {
		if ref := update.ref(); ref != "" {
			if err := emit(RefRecord(ref)); err != nil {
				return err
			}
		}
		if update.deletion() {
			continue
		}
		kind, object, err := g.tagRecords(ctx, req.Dir, update.LocalSHA, read, emit)
		if err != nil {
			return err
		}
		switch kind {
		case "blob":
			read[object] = true
			if err := start(); err != nil {
				return err
			}
			if err := g.blobRecords(batch, object, emit); err != nil {
				return err
			}
			continue
		case "tree":
			read[object] = true
			if err := g.treeRecords(ctx, req.Dir, object, emit); err != nil {
				return err
			}
			continue
		}
		for _, commit := range updates[i] {
			if read[commit] {
				continue
			}
			read[commit] = true
			if err := start(); err != nil {
				return err
			}
			if err := g.commitRecords(ctx, req.Dir, commit, batch, emit); err != nil {
				return err
			}
		}
	}
	return nil
}

// pushCommits lists each non-deletion update before any records are emitted. The result is
// indexed by update, so each ref still precedes its commits when the rule pass reads them.
func (g *Guard) pushCommits(ctx context.Context, req PushRequest, not string, parent parentHistory) ([][]string, error) {
	updates := make([][]string, len(req.Updates))
	for i, update := range req.Updates {
		if update.deletion() {
			continue
		}
		commits, err := g.commits(ctx, req, not, update, parent)
		if err != nil {
			return nil, err
		}
		updates[i] = commits
	}
	return updates, nil
}

// parentWalkError identifies a failed rev-list with the parent's exclusions so the guard can
// retry the whole push using only the destination's exclusions.
type parentWalkError struct{ err error }

// Error names the command that failed and what it reported.
func (e *parentWalkError) Error() string {
	return "git rev-list with the parent's tips: " + e.err.Error()
}

// Unwrap returns the underlying Git error.
func (e *parentWalkError) Unwrap() error { return e.err }

// pushConfiguration is the configuration of the push in dir as the push reads it: `git config -z
// --list`, with the package's pins (gitArgv), under the guard's environment with no GIT_CONFIG
// (withoutConfigFile), its standard error read apart and quoted where it fails, as Guard.git's
// is. It holds every scope down to the command line's (GIT_CONFIG_PARAMETERS, which `git -c` hands
// the hook, and a GIT_CONFIG_COUNT block). Of the gits a push and the guard run, only `git config`
// reads GIT_CONFIG, as the one file it reads in place of every scope, the command line's too:
// measured with git 2.47.3 on 2026-11-28, `GIT_CONFIG=/dev/null git -c a.b=c config -z --list`
// printed nothing, while under it `git remote get-url --all origin` printed origin's URL and a push
// by origin ran the remote.origin.receivepack the repository's own file set, which wrote to
// another repository. A read under it would see none of the settings the push runs by, which the
// review of cybermonklabs/legion#5914 reproduced through the hook: GIT_CONFIG=/dev/null over a
// remote.origin.receivepack had such a push cleared, and its receive-pack wrote the refused commit
// to another repository. Guard.StaysLocal reads it once (writesOnlyToItsURL), and R1 (e) keeps a
// push under GIT_CONFIG guarded all the same (knownGitNames).
func (g *Guard) pushConfiguration(ctx context.Context, dir string) (string, error) {
	var stderr strings.Builder
	status, out, err := g.run(ctx, child{
		argv:    gitArgv("config", "-z", "--list"),
		dir:     dir,
		inherit: withoutConfigFile,
		stderr:  &stderr,
	})
	if err != nil {
		return "", procgroup.Said(err, gitSaid(stderr.String()))
	}
	if status != 0 {
		return "", gitExited("git config", status, stderr.String())
	}
	return out, nil
}

// configFileVar is the variable `git config` reads the one file it reads from in place of every
// scope, and which no other git reads (Guard.pushConfiguration).
const configFileVar = "GIT_CONFIG"

// withoutConfigFile is the inherit of pushConfiguration's child: every entry of the base but
// GIT_CONFIG, so that `git config` reads every scope the push reads.
func withoutConfigFile([]string) func(name, value string) bool {
	return func(name, _ string) bool { return name != configFileVar }
}

// commits are the commits one update would add to the destination, oldest first: the commits
// the local side has, less the ones the destination holds already. It holds every commit a
// branch or a tag the destination advertises reaches, where the repository has that tip (not,
// Guard.advertised): a commit there is the destination's, so the push does not publish it. Where
// the destination has a commit at the ref and the repository has it too, it also holds that
// commit and everything before it. The advertised tips count for a ref the destination has as
// much as for a new one. Without them, a forward merge (the default branch merged onto an older
// tip of the branch) would read every commit of the default branch since that tip, not only the
// merge and the branch's own commits. A public parent's tips also count as held, including tips
// read from a scratch object store. Revisions are fed to rev-list on stdin, since either
// repository can advertise thousands of refs.
//
// In a shallow repository the walk from a held commit stops at a shallow commit, whose parents the
// repository does not hold, so the destination's commits beneath it read as the push's own: a
// scan of history the destination has published, refused over a commit it already holds. A
// commit of the push with parents the repository does not hold is therefore refused rather than
// read (shallowFloor). Only a rev-list that uses the parent's tips can ask for a fallback walk;
// the shallow-floor check still refuses the push as it would without a parent.
func (g *Guard) commits(ctx context.Context, req PushRequest, not string, update Update, parent parentHistory) ([]string, error) {
	fed := update.LocalSHA + "\n"
	has, err := g.holds(ctx, req.Dir, update.RemoteSHA)
	if err != nil {
		return nil, err
	}
	if has {
		fed += "^" + update.RemoteSHA + "\n"
	}
	// --parents writes each commit's parents after it, as the repository holds them: none for a
	// root commit, and none for a shallow one.
	out, err := g.gitFed(ctx, child{
		dir:   req.Dir,
		env:   parent.env,
		stdin: io.MultiReader(strings.NewReader(fed), strings.NewReader(not), strings.NewReader(parent.not)),
	}, nil, "rev-list", "--reverse", "--parents", "--stdin")
	if err != nil {
		if parent.not != "" {
			return nil, &parentWalkError{err}
		}
		return nil, err
	}
	var commits []string
	for line := range strings.Lines(out) {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		if len(fields) == 1 {
			if err := g.shallowFloor(ctx, req, fields[0]); err != nil {
				return nil, err
			}
		}
		commits = append(commits, fields[0])
	}
	return commits, nil
}

// shallowFloor is an error where commit, which the repository holds no parent of, is a shallow
// commit rather than a root commit: its own object names parents, which a fetch with a depth left
// out. The error names the commit and the fetch that brings its parents in from the push's own
// destination: the remote the push names where the repository has a remote of that name, and
// otherwise the push's URL as the URL rule prints it (redact.URLCredentials), its userinfo
// written as the mark and its query removed. The remotes are read only here, where the push is
// refused.
func (g *Guard) shallowFloor(ctx context.Context, req PushRequest, commit string) error {
	object, err := g.git(ctx, req.Dir, "cat-file", "commit", commit)
	if err != nil {
		return err
	}
	header, _, _ := strings.Cut(object, "\n\n")
	if !strings.HasPrefix(header, "parent ") && !strings.Contains(header, "\nparent ") {
		return nil
	}
	remotes, err := g.git(ctx, req.Dir, "remote")
	if err != nil {
		return err
	}
	from := redact.URLCredentials(req.URL)
	if slices.Contains(strings.Fields(remotes), req.Remote) {
		from = req.Remote
	}
	fetch := strings.TrimSpace("git fetch --unshallow " + from)
	return fmt.Errorf("commit %s is a shallow commit of this repository, which holds none of its parents, so which of the commits beneath it the destination holds cannot be read; `%s` fetches them, and the push can then be made again", short(commit), fetch)
}

// holds is whether the repository has the commit sha names: false for a ref the push creates
// (a sha of all zeros), and false for a remote sha this repository has never fetched, where the
// destination's advertised refs alone say what it holds. It fetches nothing (fetchesNothing): in
// a partial clone a commit the clone lacks would otherwise be fetched to be answered.
func (g *Guard) holds(ctx context.Context, dir, sha string) (bool, error) {
	if sha == "" || zeroSHA(sha) {
		return false, nil
	}
	status, _, err := g.run(ctx, child{argv: gitArgv("cat-file", "-e", sha+"^{commit}"), dir: dir, env: fetchesNothing})
	if err != nil {
		return false, err
	}
	return status == 0, nil
}

// zeroSHA is whether sha is git's "this ref is not there": all zeros, of whatever length the
// repository's hash is.
func zeroSHA(sha string) bool {
	return sha != "" && strings.Trim(sha, "0") == ""
}

// commitRecords hands emit one commit as records: the identities, the commit's other headers, the
// message, then the added and renamed paths and the added lines. The identities and the message
// come from the commit itself as git show formats them, and the added and renamed paths and the
// added lines from its files, read from their blobs, git's own diff deciding whether a file with a
// zero byte is binary: a commit of at most one parent's from diff-tree's listing of its files
// against its parent (Guard.fileLines), and a merge's from the files that differ from every
// parent's (Guard.mergeLines).
//
// A commit publishes every header it holds, and git show formats no other: a merge of a signed
// tag holds that whole tag object in its mergetag header, the tag's name, its tagger and its
// message. So each header is read too, from the commit's object as batch, the push's one
// cat-file --batch, answers it (Guard.pushRecords), as a record of the whole header
// (headerRecord, objectHeaders), unless the commit's other records hold it already: a tree or a
// parent line that holds an object id, and an author or a committer line that holds the identity
// read as that record and its date alone (identityLine).
//
// A record about a file carries that file's path as its label and as its Path, which is what the
// engine's path rules and a rule file's path-scoped allowlist read, and the path or the line as its
// text; an added line carries the line of the file it is added at as its FirstLine.
func (g *Guard) commitRecords(ctx context.Context, dir, commit string, batch *blobBatch, emit func(Record) error) error {
	// git writes the separator for itself, as %x00 in the format: an argument of this process's
	// own holding a zero byte is a child that cannot be started at all. %P comes before the
	// body, which is the one field that can hold a newline, so the parents are read without a
	// second git.
	const separator = "%x00"
	out, err := g.git(ctx, dir, "show", "--no-patch", "--no-color",
		"--format="+separator+"%an <%ae>"+separator+"%cn <%ce>"+separator+"%P"+separator+"%B"+separator, commit)
	if err != nil {
		return err
	}
	parts := strings.Split(out, "\x00")
	if len(parts) < 5 {
		return fmt.Errorf("git show %s answered no identity, parents and message", short(commit))
	}
	object, err := batch.object(commit, "commit")
	if err != nil {
		return fmt.Errorf("commit %s could not be read: %w", short(commit), err)
	}
	headers, _, _ := bytes.Cut(object, []byte("\n\n"))
	parents := strings.Fields(parts[3])
	label := "commit " + short(commit)
	for _, record := range []Record{
		{Label: label + " author", Text: parts[1]},
		{Label: label + " committer", Text: parts[2]},
	} {
		if err := emit(record); err != nil {
			return err
		}
	}
	for name, value := range objectHeaders(string(headers)) {
		if (name == "tree" || name == "parent") && isObjectID(value) ||
			name == "author" && identityLine(value, parts[1]) ||
			name == "committer" && identityLine(value, parts[2]) {
			continue
		}
		if err := emit(headerRecord(label, name, value, commitHeaders)); err != nil {
			return err
		}
	}
	if err := emit(Record{Label: label + " message", Text: parts[4]}); err != nil {
		return err
	}
	if len(parents) > 1 {
		return g.mergeLines(ctx, dir, commit, parents, emit)
	}
	return g.fileLines(ctx, dir, "commit", commit, len(parents), emit)
}

// eachField hands each field of r that ends in delim to fn, delim included where it has one, as
// a slice fn must copy what it keeps of: a line of a blob for '\n', a field of a -z listing for 0.
// It holds one field at a time, however long: a field longer than its buffer is gathered whole
// before fn sees it. An error of fn stops the read and is the answer.
func eachField(r io.Reader, delim byte, fn func(field []byte) error) error {
	in := bufio.NewReaderSize(r, 64<<10)
	var long []byte
	for {
		chunk, err := in.ReadSlice(delim)
		if errors.Is(err, bufio.ErrBufferFull) {
			long = append(long, chunk...)
			continue
		}
		field := chunk
		if len(long) > 0 {
			long = append(long, chunk...)
			field = long
		}
		if len(field) > 0 {
			if err := fn(field); err != nil {
				return err
			}
		}
		// A long field's buffer is let go rather than kept for the rest of the read.
		long = nil
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// short is an object, a commit, a tag, a blob or a tree, as a report names it.
func short(commit string) string {
	return commit[:min(len(commit), 7)]
}

// git runs one git command in dir and answers its standard output, failing where git itself does:
// a record this package could not read is a setup failure, never a push read as clean. A failure
// quotes only what git wrote on its standard error (gitSaid), never its standard output, which is
// the push's own content (a commit's message, the paths of its files) and can be large, while git
// says why it failed on its standard error. Reading the two apart also keeps a warning git writes
// on its standard error out of the records parsed from its output.
func (g *Guard) git(ctx context.Context, dir string, args ...string) (string, error) {
	return g.gitWith(ctx, dir, nil, args...)
}

// gitWith is git with its standard output read by stdout as git writes it (Guard.readOutput),
// where stdout is not nil, rather than answered whole: the listing of a commit's files is read so.
func (g *Guard) gitWith(ctx context.Context, dir string, stdout func(io.Reader) error, args ...string) (string, error) {
	return g.gitFed(ctx, child{dir: dir}, stdout, args...)
}

// gitFed runs git with the given child settings. It sets the child's command and captures
// standard error separately, and writes it to c.stderr too where the caller set that, which reads
// it once git has ended (gitBatch). Like gitWith, it passes standard output to stdout if set and
// returns it whole otherwise. The diffs of a merge against its parents, which bring a standard
// input of their own (Guard.mergeLines), and git's line counts of files with a zero byte, which
// bring an environment of their own (Guard.binaries), are read through it by stdout. Where the
// caller sets c.stdout instead, standard output goes to c.stdout as git writes it, and gitFed then
// answers none of it (blobBatch).
func (g *Guard) gitFed(ctx context.Context, c child, stdout func(io.Reader) error, args ...string) (string, error) {
	var stderr bytes.Buffer
	c.argv = gitArgv(args...)
	if c.stderr == nil {
		c.stderr = &stderr
	} else {
		c.stderr = io.MultiWriter(&stderr, c.stderr)
	}
	var status int
	var out string
	var err error
	if stdout == nil {
		status, out, err = g.run(ctx, c)
	} else {
		status, err = g.readOutput(ctx, c, stdout)
	}
	if err != nil {
		return "", procgroup.Said(err, gitSaid(stderr.String()))
	}
	if status != 0 {
		return "", gitExited("git "+gitCommand(args), status, stderr.String())
	}
	return out, nil
}

// gitCommand is the command args give git: the first argument that is no option of git's own,
// stepping over each -c and the setting after it.
func gitCommand(args []string) string {
	for i := 0; i < len(args); i++ {
		switch {
		case args[i] == "-c":
			i++
		case !strings.HasPrefix(args[i], "-"):
			return args[i]
		}
	}
	return ""
}

// gitExited is the failure of a git, what ("git cat-file"), that exited status, quoting stderr,
// git's own account of the failure, as gitSaid quotes it.
func gitExited(what string, status int, stderr string) error {
	return fmt.Errorf("%s exited %d: %s", what, status, gitSaid(stderr))
}

// gitErrorBytes is the most of git's standard error a failure of Guard.git quotes: git says why it
// failed in a line or a few, and a failure that wrote more is cut there rather than carried whole
// into the setup failure a role reads.
const gitErrorBytes = 4096

// gitSaid is what a failure of Guard.git quotes of the standard error git wrote: trimmed and, past
// gitErrorBytes, its last gitErrorBytes bytes, after the count of the bytes left out before them.
// The end is what is kept because git writes its `fatal:` line last, after any warnings. git can
// quote a remote's URL, a token in its userinfo or its query, so the end is cut by redact.Tail,
// which reads the whole of it through the URL rule first: a cut made first could start inside that
// userinfo or query and leave a part of it where the rule no longer finds it. The cut moves forward
// to the start of a character, looking at most utf8.UTFMax bytes ahead and staying put where none
// starts there, so a valid character is never split and an invalid run cannot take the whole
// quote.
func gitSaid(stderr string) string {
	said, cut := redact.Tail(strings.TrimSpace(stderr), gitErrorBytes)
	if cut == 0 {
		return said
	}
	return fmt.Sprintf("(%d bytes left out) …%s", cut, said)
}

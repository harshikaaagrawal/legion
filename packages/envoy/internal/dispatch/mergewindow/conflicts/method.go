package conflicts

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// StackNotUpToDatePrefix identifies an answer whose head does not contain its lower layer.
const StackNotUpToDatePrefix = "the stack is not up to date:"

// errStackNotUpToDate answers a question whose Below is not an ancestor of its Head: the upper
// layer does not hold the lower layer's last commits, so how its landing lands is not judged.
var errStackNotUpToDate = errors.New(StackNotUpToDatePrefix + " below is not an ancestor of head, so head's landing is not judged until head holds below")

type landingKey struct {
	base, below, head string
}

// A landing is how (base, below, head) lands, which a repository keeps until its base moves
// (enterBase): the commit the change lands on, base or the squash of below on it, and the squash
// of the change, the squashes being loose objects a landing writes, which a base move moves aside
// as it drops the landing; or the files a conflicting landing names; or stale, for a stack that is
// not up to date.
type landing struct {
	parent     string
	change     string
	conflicts  []string
	conflicted bool
	stale      bool
}

type beforeKey struct {
	parent, protected string
}

type beforeEntry struct {
	before mergeResult
	landed string
}

type renameKey struct {
	base, change string
}

type changeDiffKey struct {
	parent, change string
}

// diffSummary is the raw tree diff from a landing's parent to its change. eligible is false when
// the change deletes a path, changes a mode or type, adds anything but a regular file, or touches
// .gitattributes or .gitmodules.
type diffSummary struct {
	eligible bool
	entries  []diffTreeEntry
	dirs     map[string]bool
}

type protSummary struct {
	eligible   bool
	side2Paths map[string]bool
	side2Dirs  map[string]bool
}

var (
	emptySHA256         = sha256.Sum256(nil)
	conflictLeftPrefix  = []byte("<<<<<<< ")
	conflictRightPrefix = []byte(">>>>>>> ")
	conflictBasePrefix  = []byte("||||||| ")
	conflictLeftMarker  = []byte("<<<<<<<")
	conflictRightMarker = []byte(">>>>>>>")
	conflictBaseMarker  = []byte("|||||||")
)

type pendingStep struct {
	index  int
	parent string
	change string
}

type judgeResult struct {
	verdict Verdict
	files   []string
	err     error
}

type mergeResult struct {
	tree          string
	conflicted    bool
	paths, marked map[string]bool
	stages        map[string][]string
}

// merge preserves the script's named refs, conflict entries and conflict-message
// paths. Private refs let comparisons run concurrently without moving a name
// another comparison is using, including the labels written into conflict text.
func (g *gitRunner) merge(ctx context.Context, options []string, leftName, leftSHA, rightName, rightSHA string) (mergeResult, error) {
	if g.unchanged {
		for _, ref := range [][2]string{{leftName, leftSHA}, {rightName, rightSHA}} {
			if _, err := g.run(ctx, nil, "update-ref", "--", "refs/heads/"+ref[0], ref[1]); err != nil {
				return mergeResult{}, err
			}
		}
	} else {
		for _, ref := range [][2]string{{leftName, leftSHA}, {rightName, rightSHA}} {
			if err := os.WriteFile(filepath.Join(g.dir, "refs", "heads", ref[0]), []byte(ref[1]+"\n"), 0o600); err != nil {
				return mergeResult{}, err
			}
		}
	}
	args := append([]string{"merge-tree", "--write-tree", "-z"}, options...)
	args = append(args, "--", leftName, rightName)
	out, err := g.run(ctx, nil, args...)
	if err != nil && !exitOne(err) {
		return mergeResult{}, err
	}
	fields := bytes.Split(out, []byte{0})
	if len(fields) == 0 || !shaRule.Match(fields[0]) {
		return mergeResult{}, fmt.Errorf("git merge-tree returned no tree")
	}
	result := newMergeResult(string(fields[0]), err != nil)
	if err == nil {
		return result, nil
	}
	i, ok := parseConflictEntries(&result, fields, 1)
	if !ok {
		return mergeResult{}, fmt.Errorf("git merge-tree returned an unread conflict entry")
	}
	if _, ok := parseConflictMessages(&result, fields, i+1); !ok {
		return mergeResult{}, fmt.Errorf("git merge-tree returned an unread conflict message")
	}
	return result, nil
}

func newMergeResult(tree string, conflicted bool) mergeResult {
	return mergeResult{tree: tree, conflicted: conflicted, paths: make(map[string]bool), marked: make(map[string]bool), stages: make(map[string][]string)}
}

// parseConflictEntries reads the stage entries of a conflicted `git merge-tree --write-tree -z`
// record into result, from fields[i] up to the section's empty separator. It returns the index
// it stops at, len(fields) when the output ends first, and false on an unread entry.
func parseConflictEntries(result *mergeResult, fields [][]byte, i int) (int, bool) {
	for ; i < len(fields) && len(fields[i]) > 0; i++ {
		meta, path, ok := bytes.Cut(fields[i], []byte{'\t'})
		parts := bytes.Fields(meta)
		if !ok || len(parts) != 3 {
			return 0, false
		}
		p := string(path)
		result.paths[p] = true
		result.stages[p] = append(result.stages[p], string(parts[2])+" "+string(parts[0])+" "+string(parts[1]))
	}
	return i, true
}

// parseConflictMessages reads the conflict message blocks of a conflicted record into result,
// from fields[i] up to the section's empty separator, then unmarks binary conflicts and sorts
// each path's stages. It returns the index it stops at, len(fields) or more when the output ends
// first, and false on an unread message.
func parseConflictMessages(result *mergeResult, fields [][]byte, i int) (int, bool) {
	binaryPaths := make(map[string]bool)
	for i < len(fields) && len(fields[i]) > 0 {
		count, err := strconv.Atoi(string(fields[i]))
		if err != nil || count < 0 || count > len(fields)-i-3 {
			return 0, false
		}
		kind := string(fields[i+count+1])
		if strings.HasPrefix(kind, "CONFLICT") {
			for _, path := range fields[i+1 : i+1+count] {
				p := string(path)
				result.paths[p] = true
				if kind == "CONFLICT (contents)" {
					result.marked[p] = true
				}
				if kind == "CONFLICT (binary)" {
					binaryPaths[p] = true
				}
			}
		}
		i += count + 3
	}
	for path := range binaryPaths {
		delete(result.marked, path)
	}
	for _, stages := range result.stages {
		slices.Sort(stages)
	}
	return i, true
}

// squash writes tree as one commit on parent. The runner fixes the author, the committer and the
// date, so a squash of the same tree on the same parent has the same SHA every time.
func (g *gitRunner) squash(ctx context.Context, parent, tree string) (string, error) {
	out, err := g.run(ctx, []byte("priority-conflicts\n"), "commit-tree", "-p", parent, "--", tree)
	return strings.TrimSpace(string(out)), err
}

// judge answers whether landing q.Head on base adds a conflict to q.Protected: the change lands
// as the queue lands it (land), then the script's three steps judge it (steps).
func (g *gitRunner) judge(ctx context.Context, base string, q Question) (Verdict, []string, error) {
	parent, change, conflicts, err := g.land(ctx, base, q)
	if err != nil {
		return "", nil, err
	}
	if conflicts != nil {
		return VerdictChangeConflictsBase, conflicts, nil
	}
	return g.steps(ctx, parent, change, q.Protected)
}

// land answers the change the queue lands for q and its parent. A bottom layer's parent is base.
// A stacked layer's parent is the squash of Below on base, and the change merges Head onto it
// over Below, the commit Head's own layer starts from: the squash holds none of Below's ancestry,
// so git's own merge base would judge from an older fork point. Where a landing conflicts, land
// answers its files, sorted and never nil, and no commits.
func (g *gitRunner) land(ctx context.Context, base string, q Question) (parent, change string, conflicts []string, err error) {
	parent = base
	var options []string
	if q.Below != "" {
		upToDate, err := g.isAncestor(ctx, q.Below, q.Head)
		if err != nil {
			return "", "", nil, err
		}
		if !upToDate {
			return "", "", nil, errStackNotUpToDate
		}
		below, err := g.merge(ctx, nil, "change", base, "priority", q.Below)
		if err != nil {
			return "", "", nil, err
		}
		if below.conflicted {
			return "", "", normalNames(below.paths), nil
		}
		if parent, err = g.squash(ctx, base, below.tree); err != nil {
			return "", "", nil, err
		}
		options = []string{"--merge-base=" + q.Below}
	}
	head, err := g.merge(ctx, options, "change", parent, "priority", q.Head)
	if err != nil {
		return "", "", nil, err
	}
	if head.conflicted {
		return "", "", normalNames(head.paths), nil
	}
	change, err = g.squash(ctx, parent, head.tree)
	if err != nil {
		return "", "", nil, err
	}
	return parent, change, nil, nil
}

// land resolves and caches the landing of (base, below, head) in r's kept landings, which keep it
// until r's base moves (enterBase). Callers must hold r.objects.RLock().
func (r *repository) land(ctx context.Context, g *gitRunner, base, below, head string) (landing, error) {
	key := landingKey{base: base, below: below, head: head}
	return r.landings.get(ctx, key, func() (landing, error) {
		parent := base
		var options []string
		if below != "" {
			upToDate, err := g.isAncestor(ctx, below, head)
			if err != nil {
				return landing{}, err
			}
			if !upToDate {
				return landing{stale: true}, nil
			}
			lower, err := r.land(ctx, g, base, "", below)
			if err != nil {
				return landing{}, err
			}
			if lower.conflicted {
				return landing{conflicts: lower.conflicts, conflicted: true}, nil
			}
			parent = lower.change
			options = []string{"--merge-base=" + below}
		}
		merged, err := g.merge(ctx, options, "change", parent, "priority", head)
		if err != nil {
			return landing{}, err
		}
		if merged.conflicted {
			return landing{conflicts: normalNames(merged.paths), conflicted: true}, nil
		}
		change, err := g.squash(ctx, parent, merged.tree)
		if err != nil {
			return landing{}, err
		}
		return landing{parent: parent, change: change}, nil
	})
}

func (g *gitRunner) computeBefore(ctx context.Context, parent, protected string) (beforeEntry, error) {
	before, err := g.merge(ctx, nil, "change", parent, "priority", protected)
	if err != nil {
		return beforeEntry{}, err
	}
	if !before.conflicted {
		return beforeEntry{before: before}, nil
	}
	landed, err := g.squash(ctx, parent, before.tree)
	if err != nil {
		return beforeEntry{}, err
	}
	return beforeEntry{before: before, landed: landed}, nil
}

// beforeStep resolves and caches Step 2's merge of (parent, protected) and, when conflicted,
// its squash onto parent. Callers must hold r.objects.RLock().
func (r *repository) beforeStep(ctx context.Context, g *gitRunner, parent, protected string) (beforeEntry, error) {
	key := beforeKey{parent: parent, protected: protected}
	return r.befores.get(ctx, key, func() (beforeEntry, error) {
		return g.computeBefore(ctx, parent, protected)
	})
}

// mergeTreeFullBatch runs one `git merge-tree --write-tree -z --stdin` invocation for the pairs
// on stdin, one per line, and parses every clean or conflicted merge result. On any error or
// unexpected output shape it returns ok=false so the caller falls back to individual steps.
// Callers send at least one pair.
func (g *gitRunner) mergeTreeFullBatch(ctx context.Context, stdin []byte) ([]mergeResult, bool) {
	out, err := g.run(ctx, stdin, "merge-tree", "--write-tree", "-z", "--stdin")
	if err != nil {
		return nil, false
	}
	return parseMergeTreeFullStdin(out, bytes.Count(stdin, []byte{'\n'}))
}

// parseMergeTreeFullStdin parses the NUL-delimited output of
//
//	git merge-tree --write-tree -z --stdin
//
// for n pairs. Clean records are "1\0<tree>\0\0"; conflicted records are
// "0\0<tree>\0[<stage>\0...]\0[<count>\0<paths>...\0<kind>\0<msg>\0...]\0".
func parseMergeTreeFullStdin(out []byte, n int) ([]mergeResult, bool) {
	if n == 0 {
		return nil, len(out) == 0
	}
	if len(out) < 2 || !bytes.HasSuffix(out, []byte{0, 0}) {
		return nil, false
	}
	fields := bytes.Split(out[:len(out)-1], []byte{0})
	results := make([]mergeResult, 0, n)
	idx := 0
	for range n {
		if idx+2 >= len(fields) {
			return nil, false
		}
		status := string(fields[idx])
		tree := fields[idx+1]
		idx += 2
		if !shaRule.Match(tree) {
			return nil, false
		}
		switch status {
		case "1":
			if len(fields[idx]) != 0 {
				return nil, false
			}
			idx++
			results = append(results, mergeResult{tree: string(tree)})
		case "0":
			res := newMergeResult(string(tree), true)
			// Each section must end at its empty separator: the parsers stop only there or at
			// the end of the output.
			end, ok := parseConflictEntries(&res, fields, idx)
			if !ok || end >= len(fields) {
				return nil, false
			}
			end, ok = parseConflictMessages(&res, fields, end+1)
			if !ok || end >= len(fields) {
				return nil, false
			}
			idx = end + 1
			results = append(results, res)
		default:
			return nil, false
		}
	}
	if idx != len(fields) {
		return nil, false
	}
	return results, true
}

// hasMovedAsideSuffix reports whether any path in r carries git's moved-aside suffix for
// leftRef or rightRef (e.g. "path~<sha>" or "path~<sha>_...").
func hasMovedAsideSuffix(r mergeResult, leftRef, rightRef string) bool {
	leftSuffix, rightSuffix := "~"+leftRef, "~"+rightRef
	leftInfix, rightInfix := leftSuffix+"_", rightSuffix+"_"
	for p := range r.paths {
		if strings.HasSuffix(p, leftSuffix) || strings.HasSuffix(p, rightSuffix) ||
			strings.Contains(p, leftInfix) || strings.Contains(p, rightInfix) {
			return true
		}
	}
	return false
}

// steps is the script's judge: whether change, one commit on base, adds a conflict to protected,
// by the script's three steps.
func (g *gitRunner) steps(ctx context.Context, base, change, protected string) (Verdict, []string, error) {
	// Step 1: merge the change with the priority head, using git's merge base.
	ours, err := g.merge(ctx, nil, "change", change, "priority", protected)
	if err != nil {
		return "", nil, err
	}
	if !ours.conflicted {
		return VerdictClean, []string{}, nil
	}
	// Step 2: an already-stale priority head owns its conflicts with the base.
	var b beforeEntry
	if g.unchanged {
		b, err = g.computeBefore(ctx, base, protected)
	} else {
		b, err = g.repo.beforeStep(ctx, g, base, protected)
	}
	if err != nil {
		return "", nil, err
	}
	if !b.before.conflicted {
		return VerdictConflict, normalNames(ours.paths), nil
	}
	// Step 3: apply the change's edits to the priority head merged into the base.
	// Retry at 1% rename similarity. The retry may only clear the verdict; the
	// first attempt keeps the paths when neither attempt clears it.
	comparison := comparison{g: g}
	if g.unchanged {
		comparison.entries = make(map[treePath]treeEntry)
		comparison.blobs = make(map[string][]byte)
	}
	var first map[string]bool
	for attempt := range 2 {
		options := []string{"--merge-base=" + base}
		if attempt == 1 {
			options = append(options, "--strategy-option=find-renames=1%")
		}
		applied, err := g.merge(ctx, options, "change", change, "landed", b.landed)
		if err != nil {
			return "", nil, err
		}
		caused := applied.paths
		if !applied.conflicted {
			caused, err = comparison.compare(ctx, base, change, ours, b.before, applied)
			if err != nil {
				return "", nil, err
			}
			if len(caused) == 0 {
				return VerdictClean, []string{}, nil
			}
		}
		if attempt == 0 {
			first = caused
		}
	}
	return VerdictConflict, normalNames(first), nil
}

// normalNames is the script's unaside: each path without the ~change, ~priority or ~landed git
// adds to a path it moves aside, once each, sorted.
func normalNames(paths map[string]bool) []string {
	names := make(map[string]bool, len(paths))
	for path := range paths {
		for _, suffix := range []string{"~change", "~priority", "~landed"} {
			if trimmed, ok := strings.CutSuffix(path, suffix); ok {
				path = trimmed
				break
			}
		}
		names[path] = true
	}
	out := slices.AppendSeq(make([]string, 0, len(names)), maps.Keys(names))
	slices.Sort(out)
	return out
}

type treePath struct{ tree, path string }
type treeEntry struct{ oid, kind string }
type comparison struct {
	g       *gitRunner
	entries map[treePath]treeEntry
	blobs   map[string][]byte
	// renamed is the change's renames, read once as the script reads them; nil until read.
	renamed map[string]string
}

func (c *comparison) entry(ctx context.Context, tree, path string) (treeEntry, error) {
	key := treePath{tree, path}
	if entry, ok := c.entries[key]; ok {
		return entry, nil
	}
	data, err := c.g.run(ctx, nil, "--literal-pathspecs", "ls-tree", "-z", "--", tree, path)
	if err != nil {
		return treeEntry{}, err
	}
	var entry treeEntry
	if len(data) > 0 {
		meta, _, ok := bytes.Cut(data, []byte{'\t'})
		fields := bytes.Fields(meta)
		if !ok || len(fields) != 3 {
			return entry, fmt.Errorf("git ls-tree returned an unread entry")
		}
		entry = treeEntry{kind: string(fields[1]), oid: string(fields[2])}
	}
	c.entries[key] = entry
	return entry, nil
}

// unlabelled is the script's unlabelled: the file at path in tree with the label taken off each
// conflict marker line, and nil for a path that is no file in tree.
func (c *comparison) unlabelled(ctx context.Context, tree, path string) ([]byte, error) {
	entry, err := c.entry(ctx, tree, path)
	if err != nil {
		return nil, err
	}
	if entry.kind != "blob" {
		return nil, nil
	}
	if blob, ok := c.blobs[entry.oid]; ok {
		return blob, nil
	}
	blob, err := c.g.run(ctx, nil, "cat-file", "blob", "--", entry.oid)
	if err != nil {
		return nil, err
	}
	c.blobs[entry.oid] = stripConflictLabels(blob)
	return c.blobs[entry.oid], nil
}

// stripConflictLabels removes labels from git conflict marker lines while keeping the 7-byte
// marker. It preserves a missing final newline, binary bytes, and literal marker-like content.
func stripConflictLabels(blob []byte) []byte {
	if !bytes.Contains(blob, conflictLeftPrefix) &&
		!bytes.Contains(blob, conflictRightPrefix) &&
		!bytes.Contains(blob, conflictBasePrefix) {
		return blob
	}
	var result bytes.Buffer
	result.Grow(len(blob))
	for len(blob) > 0 {
		line, rest, newline := bytes.Cut(blob, []byte{'\n'})
		switch {
		case bytes.HasPrefix(line, conflictLeftPrefix):
			line = conflictLeftMarker
		case bytes.HasPrefix(line, conflictRightPrefix):
			line = conflictRightMarker
		case bytes.HasPrefix(line, conflictBasePrefix):
			line = conflictBaseMarker
		}
		result.Write(line)
		if newline {
			result.WriteByte('\n')
		}
		blob = rest
	}
	return result.Bytes()
}

// readRenames is the script's read_renames: each path the change renamed, mapped to the path it
// renamed it from.
func (g *gitRunner) readRenames(ctx context.Context, base, change string) (map[string]string, error) {
	out, err := g.run(ctx, nil, "diff", "--find-renames", "--name-status", "-z", "--end-of-options", base, change, "--")
	if err != nil {
		return nil, err
	}
	fields := bytes.Split(out, []byte{0})
	renamed := make(map[string]string)
	for i := 0; i < len(fields) && len(fields[i]) > 0; {
		status := fields[i][0]
		i++
		if i >= len(fields) {
			return nil, fmt.Errorf("git diff returned an unread path")
		}
		old := string(fields[i])
		i++
		if status == 'R' || status == 'C' {
			if i >= len(fields) {
				return nil, fmt.Errorf("git diff returned an unread rename")
			}
			if status == 'R' {
				renamed[string(fields[i])] = old
			}
			i++
		}
	}
	return renamed, nil
}

// readRenames resolves and caches the change's renames in r's rename cache.
// Callers must hold r.objects.RLock().
func (r *repository) readRenames(ctx context.Context, g *gitRunner, base, change string) (map[string]string, error) {
	key := renameKey{base: base, change: change}
	return r.renames.get(ctx, key, func() (map[string]string, error) {
		return g.readRenames(ctx, base, change)
	})
}

type diffTreeEntry struct {
	path    string
	oldMode string
	newMode string
	oldOID  string
	newOID  string
	status  byte
}

func isBlobMode(mode string) bool {
	return isPlainFileMode(mode) || mode == "120000"
}

func isPlainFileMode(mode string) bool {
	return mode == "100644" || mode == "100755"
}

// addAncestorDirs records every directory prefix of path into dst ("a/b/c.go" adds "a" and "a/b").
func addAncestorDirs(dst map[string]bool, path string) {
	for i := range len(path) {
		if path[i] == '/' {
			dst[path[:i]] = true
		}
	}
}

// parseDiffTreeRaw parses the NUL-delimited output of
//
//	git diff-tree -r --no-renames --raw --no-abbrev -z --end-of-options <oldTree> <newTree> --
//
// where each record is ":<oldMode> <newMode> <oldOID> <newOID> <status>\0<path>\0".
func parseDiffTreeRaw(out []byte) ([]diffTreeEntry, error) {
	if len(out) == 0 {
		return nil, nil
	}
	if out[len(out)-1] != 0 {
		return nil, fmt.Errorf("git diff-tree output missing NUL terminator")
	}
	fields := bytes.Split(out[:len(out)-1], []byte{0})
	if len(fields)%2 != 0 {
		return nil, fmt.Errorf("git diff-tree returned an odd number of fields")
	}
	entries := make([]diffTreeEntry, 0, len(fields)/2)
	for i := 0; i < len(fields); i += 2 {
		meta := fields[i]
		if len(meta) == 0 || meta[0] != ':' {
			return nil, fmt.Errorf("git diff-tree returned an unread header")
		}
		parts := bytes.Fields(meta[1:])
		if len(parts) != 5 || !shaRule.Match(parts[2]) || !shaRule.Match(parts[3]) || len(parts[4]) == 0 {
			return nil, fmt.Errorf("git diff-tree returned an unread header")
		}
		if parts[4][0] == 'R' || parts[4][0] == 'C' {
			return nil, fmt.Errorf("git diff-tree returned an unexpected rename/copy status")
		}
		if len(fields[i+1]) == 0 {
			return nil, fmt.Errorf("git diff-tree returned an empty path")
		}
		entries = append(entries, diffTreeEntry{
			oldMode: string(parts[0]),
			newMode: string(parts[1]),
			oldOID:  string(parts[2]),
			newOID:  string(parts[3]),
			status:  parts[4][0],
			path:    string(fields[i+1]),
		})
	}
	return entries, nil
}

func (g *gitRunner) diffTreeRaw(ctx context.Context, oldTree, newTree string) ([]diffTreeEntry, error) {
	if oldTree == newTree {
		return nil, nil
	}
	out, err := g.run(ctx, nil, "diff-tree", "-r", "--no-renames", "--raw", "--no-abbrev", "-z", "--end-of-options", oldTree, newTree, "--")
	if err != nil {
		return nil, err
	}
	return parseDiffTreeRaw(out)
}

func hasDisallowedStatus(entries []diffTreeEntry) bool {
	for _, e := range entries {
		if e.status != 'A' && e.status != 'M' && e.status != 'T' {
			return true
		}
	}
	return false
}

// changeDiff computes and caches the raw tree diff from parent to change.
// Callers must hold r.objects.RLock().
func (r *repository) changeDiff(ctx context.Context, g *gitRunner, parent, change string) (*diffSummary, error) {
	key := changeDiffKey{parent: parent, change: change}
	return r.changeDiffs.get(ctx, key, func() (*diffSummary, error) {
		entries, err := g.diffTreeRaw(ctx, parent, change)
		if err != nil {
			return nil, err
		}
		summary := &diffSummary{eligible: true, entries: entries, dirs: make(map[string]bool)}
		for _, e := range entries {
			addAncestorDirs(summary.dirs, e.path)
			if base := path.Base(e.path); base == ".gitattributes" || base == ".gitmodules" {
				summary.eligible = false
			}
			switch e.status {
			case 'M':
				if e.oldMode != e.newMode || !isPlainFileMode(e.oldMode) {
					summary.eligible = false
				}
			case 'A':
				if !isPlainFileMode(e.newMode) {
					summary.eligible = false
				}
			default:
				summary.eligible = false
			}
		}
		return summary, nil
	})
}

// protSummary computes and caches whether (parent, protected) is eligible for the disjoint-path
// short-circuit (single merge base, zero deletions on either side) and the path/directory sets
// touched by protected and by Step 2's base merge. Callers must hold r.objects.RLock().
func (r *repository) protSummary(ctx context.Context, g *gitRunner, parent, protected string) (*protSummary, error) {
	key := beforeKey{parent: parent, protected: protected}
	return r.protMeta.get(ctx, key, func() (*protSummary, error) {
		out, err := g.run(ctx, nil, "merge-base", "--all", "--", parent, protected)
		if err != nil {
			if exitOne(err) {
				return &protSummary{eligible: false}, nil
			}
			return nil, err
		}
		mbs := strings.Fields(strings.TrimSpace(string(out)))
		if len(mbs) != 1 || !shaRule.MatchString(mbs[0]) {
			return &protSummary{eligible: false}, nil
		}
		mb := mbs[0]

		dr, err := g.diffTreeRaw(ctx, mb, protected)
		if err != nil {
			return nil, err
		}
		if hasDisallowedStatus(dr) {
			return &protSummary{eligible: false}, nil
		}

		// This diff needs only its status check, and its paths may meet those of the diff from the
		// merge base to protected. An eligible change adds or edits only regular files, at paths
		// apart from protected's, the step-2 result's and step 2's conflicts (canShortCircuitClean),
		// so step 1 has step 2's merge base and merges each path outside the change as step 2
		// does. A deletion here could make git detect a rename in either merge, so it is refused.
		dp, err := g.diffTreeRaw(ctx, mb, parent)
		if err != nil {
			return nil, err
		}
		if hasDisallowedStatus(dp) {
			return &protSummary{eligible: false}, nil
		}

		b, err := r.beforeStep(ctx, g, parent, protected)
		if err != nil {
			return nil, err
		}
		bdiff, err := g.diffTreeRaw(ctx, parent, b.before.tree)
		if err != nil {
			return nil, err
		}
		if hasDisallowedStatus(bdiff) {
			return &protSummary{eligible: false}, nil
		}

		side2Paths := make(map[string]bool, len(dr)+len(bdiff)+len(b.before.paths))
		for _, e := range dr {
			side2Paths[e.path] = true
		}
		for _, e := range bdiff {
			side2Paths[e.path] = true
		}
		for p := range b.before.paths {
			side2Paths[p] = true
		}
		for _, p := range normalNames(b.before.paths) {
			side2Paths[p] = true
		}
		side2Dirs := make(map[string]bool)
		for p := range side2Paths {
			addAncestorDirs(side2Dirs, p)
		}

		return &protSummary{
			eligible:   true,
			side2Paths: side2Paths,
			side2Dirs:  side2Dirs,
		}, nil
	})
}

// canShortCircuitClean reports whether an eligible change, cd, can be answered VerdictClean
// without its own Step-1 merge and so without Step 3. The kept Step-2 merge of
// (parent, protected) that ps reads still runs, once per pair. Four raw diffs are checked: ps is
// eligible when (parent, protected) has a single merge base and the diffs from it to parent and
// to protected and from parent to the Step-2 result hold only A/M/T entries, and cd, the diff
// from parent to the change, adds or edits only regular files. The change's paths and
// directories must be disjoint from those of protected and the Step-2 result; a change with no
// entries (identical trees) always is.
func canShortCircuitClean(cd *diffSummary, ps *protSummary) bool {
	if !ps.eligible {
		return false
	}
	for _, e := range cd.entries {
		if ps.side2Paths[e.path] || ps.side2Dirs[e.path] {
			return false
		}
	}
	for d := range cd.dirs {
		if ps.side2Paths[d] {
			return false
		}
	}
	return true
}

// parseCatFileBatch parses stdout of `git cat-file --batch` for wantOIDs, verifying each object
// is a blob, stripping conflict marker labels, and hashing the result with SHA-256.
func parseCatFileBatch(out []byte, wantOIDs []string) (map[string][32]byte, error) {
	hashes := make(map[string][32]byte, len(wantOIDs))
	rest := out
	for _, wantOID := range wantOIDs {
		header, afterHeader, ok := bytes.Cut(rest, []byte{'\n'})
		if !ok {
			return nil, fmt.Errorf("git cat-file --batch output truncated")
		}
		fields := bytes.Fields(header)
		if len(fields) == 2 && string(fields[1]) == "missing" {
			return nil, fmt.Errorf("git cat-file --batch reported a missing blob")
		}
		if len(fields) != 3 {
			return nil, fmt.Errorf("git cat-file --batch returned an unread header")
		}
		gotOID := string(fields[0])
		kind := string(fields[1])
		size, err := strconv.ParseInt(string(fields[2]), 10, 64)
		if err != nil || size < 0 {
			return nil, fmt.Errorf("git cat-file --batch returned an unread object size")
		}
		if gotOID != wantOID {
			return nil, fmt.Errorf("git cat-file --batch returned an unexpected object")
		}
		if kind != "blob" {
			return nil, fmt.Errorf("git cat-file --batch returned non-blob object type %q", kind)
		}
		if int64(len(afterHeader)) < size+1 {
			return nil, fmt.Errorf("git cat-file --batch output truncated reading blob")
		}
		content := afterHeader[:size]
		if afterHeader[size] != '\n' {
			return nil, fmt.Errorf("git cat-file --batch missing trailing newline after blob")
		}
		hashes[gotOID] = sha256.Sum256(stripConflictLabels(content))
		rest = afterHeader[size+1:]
	}
	if len(rest) != 0 {
		return nil, fmt.Errorf("git cat-file --batch returned unexpected trailing bytes")
	}
	return hashes, nil
}

// unlabelledBlobHashes resolves the SHA-256 of conflict-label-stripped bytes for each blob OID,
// reading any cache misses in one `git cat-file --batch` call. Callers must hold r.objects.RLock().
func (r *repository) unlabelledBlobHashes(ctx context.Context, g *gitRunner, oids []string) (map[string][32]byte, error) {
	hashes, missing := r.unlabelledHashes.lookupBatch(oids)
	if len(missing) == 0 {
		return hashes, nil
	}
	var stdin bytes.Buffer
	stdin.Grow(len(missing) * 41)
	for _, oid := range missing {
		stdin.WriteString(oid)
		stdin.WriteByte('\n')
	}
	out, err := g.run(ctx, stdin.Bytes(), "cat-file", "--batch")
	if err != nil {
		return nil, err
	}
	fetched, err := parseCatFileBatch(out, missing)
	if err != nil {
		return nil, err
	}
	r.unlabelledHashes.putBatch(fetched)
	maps.Copy(hashes, fetched)
	return hashes, nil
}

// compare is the script's compare: after a clean step 3, each file where step 1's result differs
// from step 3's, the labels of conflict markers aside, and each conflict git writes no markers for
// whose stages differ from step 2's for the same path and for the path the change renamed it from.
func (c *comparison) compare(ctx context.Context, base, change string, ours, before, applied mergeResult) (map[string]bool, error) {
	if c.g.unchanged {
		return c.compareUnchanged(ctx, base, change, ours, before, applied)
	}
	return c.compareOptimized(ctx, base, change, ours, before, applied)
}

func (c *comparison) compareOptimized(ctx context.Context, base, change string, ours, before, applied mergeResult) (map[string]bool, error) {
	caused := make(map[string]bool)
	entries, err := c.g.diffTreeRaw(ctx, applied.tree, ours.tree)
	if err != nil {
		return nil, err
	}
	type pendingDiff struct {
		path      string
		oldIsBlob bool
		newIsBlob bool
		oldOID    string
		newOID    string
	}
	var pending []pendingDiff
	var neededOIDs []string
	for _, e := range entries {
		oldIsBlob := isBlobMode(e.oldMode)
		newIsBlob := isBlobMode(e.newMode)
		if !oldIsBlob && !newIsBlob {
			continue
		}
		if oldIsBlob && newIsBlob && e.oldOID == e.newOID {
			continue
		}
		pending = append(pending, pendingDiff{
			path:      e.path,
			oldIsBlob: oldIsBlob,
			newIsBlob: newIsBlob,
			oldOID:    e.oldOID,
			newOID:    e.newOID,
		})
		if oldIsBlob {
			neededOIDs = append(neededOIDs, e.oldOID)
		}
		if newIsBlob {
			neededOIDs = append(neededOIDs, e.newOID)
		}
	}
	if len(pending) > 0 {
		hashes, err := c.g.repo.unlabelledBlobHashes(ctx, c.g, neededOIDs)
		if err != nil {
			return nil, err
		}
		for _, p := range pending {
			oldHash := emptySHA256
			if p.oldIsBlob {
				oldHash = hashes[p.oldOID]
			}
			newHash := emptySHA256
			if p.newIsBlob {
				newHash = hashes[p.newOID]
			}
			if oldHash != newHash {
				caused[p.path] = true
			}
		}
	}
	for path := range ours.paths {
		if ours.marked[path] {
			continue
		}
		stages := ours.stages[path]
		if slices.Equal(stages, before.stages[path]) {
			continue
		}
		if c.renamed == nil {
			if c.renamed, err = c.g.repo.readRenames(ctx, c.g, base, change); err != nil {
				return nil, err
			}
		}
		old := path
		if from, ok := c.renamed[path]; ok {
			old = from
		}
		if slices.Equal(stages, before.stages[old]) {
			continue
		}
		caused[path] = true
	}
	return caused, nil
}

func (c *comparison) compareUnchanged(ctx context.Context, base, change string, ours, before, applied mergeResult) (map[string]bool, error) {
	out, err := c.g.run(ctx, nil, "diff", "--no-renames", "--name-only", "-z", "--end-of-options", applied.tree, ours.tree, "--")
	if err != nil {
		return nil, err
	}
	caused := make(map[string]bool)
	for _, path := range bytes.Split(out, []byte{0}) {
		if len(path) == 0 {
			continue
		}
		p := string(path)
		a, err := c.unlabelled(ctx, applied.tree, p)
		if err != nil {
			return nil, err
		}
		b, err := c.unlabelled(ctx, ours.tree, p)
		if err != nil {
			return nil, err
		}
		if !bytes.Equal(a, b) {
			caused[p] = true
		}
	}
	if c.renamed == nil {
		if c.renamed, err = c.g.readRenames(ctx, base, change); err != nil {
			return nil, err
		}
	}
	for path := range ours.paths {
		if ours.marked[path] {
			continue
		}
		stages := ours.stages[path]
		if slices.Equal(stages, before.stages[path]) {
			continue
		}
		old := path
		if from, ok := c.renamed[path]; ok {
			old = from
		}
		if slices.Equal(stages, before.stages[old]) {
			continue
		}
		caused[path] = true
	}
	return caused, nil
}

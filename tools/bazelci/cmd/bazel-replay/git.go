package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/sjawhar/legion/tools/bazelci/internal/shell"
)

// Each run's tree and own change come from one blobless clone of the repository, with these
// git commands and no GitHub API call:
//
//   - git clone --bare --filter=blob:none (once; later runs fetch main into it);
//   - git cat-file --batch-check, which names the run heads and bases the clone lacks;
//   - one git fetch of all of them by commit id (GitHub serves a commit by id while it exists,
//     a merge-group head whose queue branch is gone and a pull request's earlier head included);
//   - git rev-list --first-parent of main, which gives main's commits (main is linear: the
//     queue squashes), and git rev-list --parents of every pull-request head not on main,
//     which gives each head's merge base with main without one git merge-base per run;
//   - one git diff-tree --stdin, which reads every pair of trees the runs need: the window's
//     base against each main commit a run's tree starts from (a merge-group head's merge base
//     with main, or main's head when a pull-request run started), each run's head against its
//     merge base with main, and each merge-group head against its base.
//
// A pull-request run tests GitHub's merge of its head into main's head at its start
// (actions/checkout's default ref for pull_request), so its tree is main's tree then with the
// pull request's files taken from its head.

type gitRepo struct {
	dir    string
	stderr io.Writer
}

// command is git over the clone. GIT_NO_LAZY_FETCH keeps a blobless clone from fetching each
// object a local command finds missing one round trip at a time: cat-file names the missing
// commits, and fetch brings them in one call.
func (g gitRepo) command(ctx context.Context, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "git", append([]string{"--git-dir=" + g.dir}, args...)...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "GIT_NO_LAZY_FETCH=1")
	return cmd
}

func (g gitRepo) run(ctx context.Context, stdin []byte, args ...string) ([]byte, error) {
	cmd := g.command(ctx, args...)
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(errOut.String()))
	}
	return out.Bytes(), nil
}

// note prints a git command that reads the network, so the output says what it read.
func (g gitRepo) note(args ...string) {
	quoted := make([]string, 0, len(args)+2)
	quoted = append(quoted, "git", "--git-dir="+shell.Quote(g.dir))
	for _, a := range args {
		quoted = append(quoted, shell.Quote(a))
	}
	fmt.Fprintln(g.stderr, strings.Join(quoted, " "))
}

// openClone makes the blobless clone at dir, or fetches main into the one there.
func openClone(ctx context.Context, dir, repo string, stderr io.Writer) (gitRepo, error) {
	g := gitRepo{dir: dir, stderr: stderr}
	url := "https://github.com/" + repo + ".git"
	if _, err := os.Stat(filepath.Join(dir, "HEAD")); err == nil {
		args := []string{"fetch", "--quiet", "--no-tags", "origin", "+refs/heads/main:refs/heads/main"}
		g.note(args...)
		_, err := g.run(ctx, nil, args...)
		return g, err
	}
	if err := os.MkdirAll(filepath.Dir(dir), 0o755); err != nil {
		return g, err
	}
	args := []string{"clone", "--quiet", "--bare", "--filter=blob:none", "--no-tags", "--single-branch", "--branch", "main", url, dir}
	fmt.Fprintln(stderr, "git "+strings.Join(args, " "))
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	var errOut bytes.Buffer
	cmd.Stderr = &errOut
	if err := cmd.Run(); err != nil {
		return g, fmt.Errorf("git clone: %w: %s", err, strings.TrimSpace(errOut.String()))
	}
	return g, nil
}

// missing returns the commits of ids the clone lacks.
func (g gitRepo) missing(ctx context.Context, ids []string) ([]string, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	var in bytes.Buffer
	for _, id := range ids {
		in.WriteString(id + "^{commit}\n")
	}
	out, err := g.run(ctx, in.Bytes(), "cat-file", "--batch-check")
	if err != nil {
		return nil, err
	}
	var miss []string
	lines := strings.Split(strings.TrimSuffix(string(out), "\n"), "\n")
	if len(lines) != len(ids) {
		return nil, fmt.Errorf("git cat-file --batch-check: %d answers for %d commits", len(lines), len(ids))
	}
	for i, l := range lines {
		if strings.HasSuffix(l, " missing") {
			miss = append(miss, ids[i])
		}
	}
	return miss, nil
}

// notOurRef is upload-pack's refusal of a commit it does not serve (one that is gone).
var notOurRef = regexp.MustCompile(`not our ref ([0-9a-f]{40})`)

// fetch fetches the commits by id in one command. Where GitHub refuses a commit it names it, and
// the command runs again without it; a refusal that names none splits the ids in two halves, so
// one gone commit costs the others nothing. It returns the commits it could not fetch.
func (g gitRepo) fetch(ctx context.Context, ids []string) []string {
	var gone []string
	args := []string{"fetch", "--quiet", "--no-tags", "--no-write-fetch-head", "--stdin", "origin"}
	for len(ids) > 0 {
		g.note(append(args, fmt.Sprintf("<<< %d commit ids", len(ids)))...)
		_, err := g.run(ctx, []byte(strings.Join(ids, "\n")+"\n"), args...)
		if err == nil {
			return gone
		}
		if m := notOurRef.FindStringSubmatch(err.Error()); m != nil {
			if i := slices.Index(ids, m[1]); i >= 0 {
				fmt.Fprintf(g.stderr, "# GitHub does not serve %s\n", m[1])
				gone = append(gone, m[1])
				ids = slices.Delete(slices.Clone(ids), i, i+1)
				continue
			}
		}
		if len(ids) == 1 {
			fmt.Fprintf(g.stderr, "# %s cannot be fetched: %v\n", ids[0], err)
			return append(gone, ids...)
		}
		fmt.Fprintf(g.stderr, "# the fetch of %d commits failed, so each half is fetched alone: %v\n", len(ids), err)
		half := len(ids) / 2
		return append(append(gone, g.fetch(ctx, ids[:half])...), g.fetch(ctx, ids[half:])...)
	}
	return gone
}

// mainCommit is one commit of main and the time main reached it.
type mainCommit struct {
	id string
	at time.Time
}

// mainHistory returns main's first-parent commits, oldest first, each with the time main
// reached it: the end of the merge-group build whose head it is, else its committer time; kept
// in order, each no earlier than the one before.
func (g gitRepo) mainHistory(ctx context.Context, ended map[string]time.Time) ([]mainCommit, error) {
	out, err := g.run(ctx, nil, "rev-list", "--first-parent", "--reverse", "--format=%H %ct", "--no-commit-header", "refs/heads/main")
	if err != nil {
		return nil, err
	}
	var hist []mainCommit
	for _, l := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		id, ct, ok := strings.Cut(l, " ")
		secs, perr := strconv.ParseInt(ct, 10, 64)
		if !ok || perr != nil {
			return nil, fmt.Errorf("git rev-list: line %q", l)
		}
		at := time.Unix(secs, 0).UTC()
		if e, ok := ended[id]; ok {
			at = e
		}
		if n := len(hist); n > 0 && at.Before(hist[n-1].at) {
			at = hist[n-1].at
		}
		hist = append(hist, mainCommit{id, at})
	}
	return hist, nil
}

// at returns main's head at t: the last commit main reached by then.
func at(hist []mainCommit, t time.Time) (string, bool) {
	i := sort.Search(len(hist), func(i int) bool { return hist[i].at.After(t) })
	if i == 0 {
		return "", false
	}
	return hist[i-1].id, true
}

// mergeBases returns, for each head, the newest main commit among its ancestors: its merge base
// with every later main head, since main is linear.
func (g gitRepo) mergeBases(ctx context.Context, heads []string, onMain map[string]int) (map[string]string, error) {
	bases := map[string]string{}
	var off []string
	for _, h := range heads {
		if _, ok := onMain[h]; ok {
			bases[h] = h
		} else {
			off = append(off, h)
		}
	}
	if len(off) == 0 {
		return bases, nil
	}
	in := strings.Join(off, "\n") + "\n--not\nrefs/heads/main\n"
	out, err := g.run(ctx, []byte(in), "rev-list", "--parents", "--stdin")
	if err != nil {
		return nil, err
	}
	parents := map[string][]string{}
	for _, l := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		if f := strings.Fields(l); len(f) > 0 {
			parents[f[0]] = f[1:]
		}
	}
	for _, h := range off {
		best, bestIdx := "", -1
		seen := map[string]bool{h: true}
		stack := []string{h}
		for len(stack) > 0 {
			c := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if i, ok := onMain[c]; ok {
				if i > bestIdx {
					best, bestIdx = c, i
				}
				continue
			}
			for _, p := range parents[c] {
				if !seen[p] {
					seen[p] = true
					stack = append(stack, p)
				}
			}
		}
		if best != "" {
			bases[h] = best
		}
	}
	return bases, nil
}

// fileChange is one path a diff changes and its blob after ("" where the file is gone).
type fileChange struct {
	path, blob string
}

// diffs reads the diff of each pair (from, to) with one git diff-tree --stdin: each input line
// "<to> <from>" is read as a commit and the parent to compare it with.
func (g gitRepo) diffs(ctx context.Context, pairs [][2]string) ([][]fileChange, error) {
	if len(pairs) == 0 {
		return nil, nil
	}
	var in bytes.Buffer
	for _, p := range pairs {
		fmt.Fprintf(&in, "%s %s\n", p[1], p[0])
	}
	cmd := g.command(ctx, "diff-tree", "--stdin", "-z", "-r", "--no-renames", "--raw", "--always")
	cmd.Stdin = &in
	var errOut bytes.Buffer
	cmd.Stderr = &errOut
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	fail := func(err error) ([][]fileChange, error) {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return nil, err
	}
	// The main commits' trees repeat each path and blob many times: keep one copy of each.
	intern := map[string]string{}
	keep := func(s string) string {
		if v, ok := intern[s]; ok {
			return v
		}
		s = strings.Clone(s)
		intern[s] = s
		return s
	}
	out := make([][]fileChange, 0, len(pairs))
	rd := bufio.NewReaderSize(stdout, 1<<16)
	var meta string
	for {
		tok, rerr := rd.ReadString(0)
		tok = strings.TrimSuffix(tok, "\x00")
		switch {
		case tok == "":
		case meta != "":
			// A raw line: ":<mode> <mode> <blob> <blob> <status>", then its path.
			blob := strings.Fields(meta)[3]
			if strings.Trim(blob, "0") == "" {
				blob = ""
			}
			out[len(out)-1] = append(out[len(out)-1], fileChange{path: keep(tok), blob: keep(blob)})
			meta = ""
		case strings.HasPrefix(tok, ":"):
			if len(out) == 0 || len(strings.Fields(tok)) != 5 {
				return fail(fmt.Errorf("git diff-tree: %q", tok))
			}
			meta = tok
		default:
			// The header of the next pair: the commit compared.
			if len(out) == len(pairs) || strings.TrimSpace(tok) != pairs[len(out)][1] {
				return fail(fmt.Errorf("git diff-tree: header %q after %d of %d pairs", tok, len(out), len(pairs)))
			}
			out = append(out, nil)
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return fail(rerr)
		}
	}
	if err := cmd.Wait(); err != nil {
		return nil, fmt.Errorf("git diff-tree --stdin: %w: %s", err, strings.TrimSpace(errOut.String()))
	}
	if len(out) != len(pairs) {
		return nil, fmt.Errorf("git diff-tree --stdin: %d diffs for %d pairs", len(out), len(pairs))
	}
	return out, nil
}

// mapping says what mapRuns could read.
type mapping struct {
	Base      string
	BaseAt    time.Time
	Unfetched int
}

// mapRuns fills each run's Tree, Change, Mapped and Merged from the clone, against main's head
// at since (the window's base).
func mapRuns(ctx context.Context, g gitRepo, runs []Run, since time.Time) (mapping, error) {
	var m mapping
	ended := map[string]time.Time{}
	var want []string
	for i := range runs {
		r := &runs[i]
		want = append(want, r.HeadSHA)
		if r.Event == eventMergeGroup {
			want = append(want, r.BaseSHA)
			if r.Conclusion == "success" {
				ended[r.HeadSHA] = r.End
			}
		}
	}
	slices.Sort(want)
	want = slices.Compact(want)
	miss, err := g.missing(ctx, want)
	if err != nil {
		return m, err
	}
	gone := map[string]bool{}
	for _, id := range g.fetch(ctx, miss) {
		gone[id] = true
	}
	m.Unfetched = len(gone)
	hist, err := g.mainHistory(ctx, ended)
	if err != nil {
		return m, err
	}
	onMain := make(map[string]int, len(hist))
	for i, c := range hist {
		onMain[c.id] = i
	}
	base, ok := at(hist, since)
	if !ok {
		return m, fmt.Errorf("main has no commit at %s", since.Format(time.RFC3339))
	}
	m.Base, m.BaseAt = base, hist[onMain[base]].at

	// Each run's tree is a main commit's tree, which the runs of that commit share, with the
	// run's own files over it: a pull-request run's main commit is main's head at its start (or
	// the head's merge base with main, where main reached that later by this reading of its
	// times), and its own files are its head's against that merge base; a merge-group build's is
	// its head's merge base with main, and its own files are its head's against that commit.
	var heads []string
	for i := range runs {
		if r := &runs[i]; !gone[r.HeadSHA] {
			heads = append(heads, r.HeadSHA)
		}
	}
	slices.Sort(heads)
	heads = slices.Compact(heads)
	bases, err := g.mergeBases(ctx, heads, onMain)
	if err != nil {
		return m, err
	}

	// Every pair of trees, each once.
	pairIndex := map[[2]string]int{}
	var pairs [][2]string
	pair := func(from, to string) int {
		p := [2]string{from, to}
		if i, ok := pairIndex[p]; ok {
			return i
		}
		pairIndex[p] = len(pairs)
		pairs = append(pairs, p)
		return len(pairs) - 1
	}
	type plan struct{ main, own, change int }
	plans := make([]plan, len(runs))
	for i := range runs {
		r := &runs[i]
		plans[i] = plan{-1, -1, -1}
		if r.Event == eventMergeGroup {
			_, landed := onMain[r.HeadSHA]
			r.Merged = r.Conclusion == "success" && landed
		}
		mb, ok := bases[r.HeadSHA]
		if !ok {
			continue
		}
		switch r.Event {
		case eventMergeGroup:
			if !gone[r.BaseSHA] {
				plans[i] = plan{pair(base, mb), pair(mb, r.HeadSHA), pair(r.BaseSHA, r.HeadSHA)}
			}
		case eventPullRequest:
			if c, ok := at(hist, r.Start); ok {
				if onMain[mb] > onMain[c] {
					c = mb
				}
				own := pair(mb, r.HeadSHA)
				plans[i] = plan{pair(base, c), own, own}
			}
		}
	}
	fmt.Fprintf(g.stderr, "git --git-dir=%s diff-tree --stdin -z -r --no-renames --raw --always <<< %d pairs of trees\n", shell.Quote(g.dir), len(pairs))
	diffs, err := g.diffs(ctx, pairs)
	if err != nil {
		return m, err
	}
	trees := map[int]*Tree{}
	for i := range runs {
		r, p := &runs[i], plans[i]
		if p.main < 0 {
			continue
		}
		t, ok := trees[p.main]
		if !ok {
			t = &Tree{Commit: pairs[p.main][1], Files: make(map[string]string, len(diffs[p.main]))}
			for _, c := range diffs[p.main] {
				t.Files[c.path] = c.blob
			}
			trees[p.main] = t
		}
		r.Base = t
		r.Tree = make(map[string]string, len(diffs[p.own]))
		for _, c := range diffs[p.own] {
			r.Tree[c.path] = c.blob
		}
		for _, c := range diffs[p.change] {
			r.Change = append(r.Change, c.path)
		}
		r.Mapped = true
	}
	return m, nil
}

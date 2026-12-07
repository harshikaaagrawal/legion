package conflicts

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/testexec"
)

// planted and planted2 are the option-like values a row plants on a git call. Where git reads one
// as an option, --upload-pack names a program git runs and --output a file git writes.
const (
	planted  = "--upload-pack=touch"
	planted2 = "--output=x"
)

// TestGitArgvGuardsEveryOutsideValue plants an option-like value on each git call whose argv
// carries a value from outside the worker, and reads the argv git was given: the value stands
// after -- or --end-of-options, or is attached to an option that takes a value, so git never reads
// it as an option. Where the value is a request's field, a request whose field is option-like is
// refused before any git runs. Each row fails where its call's guard is undone. The last row runs
// whole requests with valid commits and refs under the same stand-in git.
//
// Not parallel: t.Setenv puts the stand-in git first on the test process's PATH, where execute's
// exec.CommandContext looks git up, and two rows move the process's working directory (t.Chdir).
func TestGitArgvGuardsEveryOutsideValue(t *testing.T) {
	git := newStandInGit(t)
	sha := strings.Repeat("a", 40)
	other := strings.Repeat("b", 40)
	// atBase answers a request of each route at base in repo, each of its other fields valid.
	atBase := func(repo, base string) []refusal {
		return []refusal{
			{path: "/v1/conflicts", body: Request{Repo: repo, Base: base, Questions: []Question{{Head: sha, Protected: sha}}}},
			{path: "/v1/forward-merges", body: ForwardMergeRequest{Repo: repo, Base: base, Pairs: []ForwardMergePair{{From: sha, To: sha}}}},
		}
	}
	asked := func(q Question) refusal {
		return refusal{path: "/v1/conflicts", body: Request{Repo: "o/r", Base: sha, Questions: []Question{q}}}
	}
	paired := func(p ForwardMergePair) refusal {
		return refusal{path: "/v1/forward-merges", body: ForwardMergeRequest{Repo: "o/r", Base: sha, Pairs: []ForwardMergePair{p}}}
	}
	head := asked(Question{Head: planted, Protected: sha})
	protected := asked(Question{Head: sha, Protected: planted})
	below := asked(Question{Below: planted, Head: sha, Protected: sha})
	from := paired(ForwardMergePair{From: planted, To: sha})
	to := paired(ForwardMergePair{From: sha, To: planted})
	commits := append(atBase("o/r", planted), head, protected, below, from, to)

	// A call whose argv holds constants alone, its outside values reaching git on stdin, has no row.
	// Each git error a planted call answers is expected: a row reads the argv git was given, not
	// git's answer.
	rows := []struct {
		name string
		run  func(t *testing.T)
	}{
		{"gitrepo.go/execute/-c remote.origin.url", func(t *testing.T) {
			// Every run hands git -c remote.origin.url=<origin>/<repo>.git.
			git.refusedBeforeGit(t, slices.Concat(atBase(planted+"/r", sha), atBase("o/"+planted, sha))...)
		}},
		{"gitrepo.go/fetchMissing/cat-file -e", func(t *testing.T) {
			git.refusedBeforeGit(t, commits...)
			r := argvClone(t)
			// The batch probe fails, so each commit is probed on its own.
			git.plant(t, plantedAnswer{pattern: "--batch-check=%(objecttype)", code: 1})
			_, _ = r.fetchMissing(t.Context(), "", []string{planted})
			afterMarker(t, git.calls(t), "cat-file", planted)
		}},
		{"gitrepo.go/fetchMissing/fetch", func(t *testing.T) {
			git.refusedBeforeGit(t, commits...)
			r := argvClone(t)
			// The batch probe answers the planted commit missing, so its refspec is fetched.
			git.plant(t)
			_, _ = r.fetchMissing(t.Context(), "", []string{planted})
			afterMarker(t, git.calls(t), "fetch", planted)
		}},
		{"gitrepo.go/precedes/merge-base --is-ancestor", func(t *testing.T) {
			r := argvClone(t)
			git.plant(t)
			_, _ = r.precedes(t.Context(), planted, planted2)
			afterMarker(t, git.calls(t), "merge-base", planted, planted2)
		}},
		{"gitrepo.go/forwardMergeOnly/rev-list --parents", func(t *testing.T) {
			git.refusedBeforeGit(t, append(atBase("o/r", planted), from, to)...)
			r := argvClone(t)
			// From reads as an ancestor of To, so the rev-list runs.
			git.plant(t, plantedAnswer{pattern: "merge-base\x1f--is-ancestor"})
			_, _ = r.forwardMergeOnly(t.Context(), "", sha, ForwardMergePair{From: planted, To: other})
			afterMarker(t, git.calls(t), "rev-list", planted)
		}},
		{"gitrepo.go/forwardMergeOnly/rev-list --max-count=1", func(t *testing.T) {
			r := argvClone(t)
			// To's one commit past From reads as a merge whose second parent is option-like, so the
			// second rev-list names that parent.
			git.plant(t,
				plantedAnswer{pattern: "merge-base\x1f--is-ancestor"},
				plantedAnswer{pattern: "rev-list\x1f--parents", stdout: other + " " + sha + " " + planted + "\n"},
			)
			_, _ = r.forwardMergeOnly(t.Context(), "", sha, ForwardMergePair{From: sha, To: other})
			afterMarker(t, git.calls(t), "rev-list", planted)
		}},
		{"gitrepo.go/writeRollUp/pack-objects", func(t *testing.T) {
			r := argvClone(t)
			// trashes, relative to the working directory, is option-like, and so is the path of the
			// pack git writes in a directory of it.
			t.Chdir(t.TempDir())
			if err := os.Mkdir(planted, 0o700); err != nil {
				t.Fatal(err)
			}
			pack := func(name string) listedPack {
				return listedPack{base: filepath.Join(r.dir, "objects", "pack", name), promisor: true, objects: 1}
			}
			git.plant(t)
			_, _ = r.writeRollUp(t.Context(), gitRunner{repo: r, dir: r.dir}, planted, []listedPack{pack("pack-" + sha), pack("pack-" + other)})
			afterMarker(t, git.calls(t), "pack-objects", planted)
		}},
		{"gitrepo.go/isAncestor/merge-base --is-ancestor", func(t *testing.T) {
			git.refusedBeforeGit(t, from, to, below, head)
			r := argvClone(t)
			git.plant(t)
			_, _ = (&gitRunner{repo: r, dir: r.dir}).isAncestor(t.Context(), planted, planted2)
			afterMarker(t, git.calls(t), "merge-base", planted, planted2)
		}},
		{"gitrepo.go/initBare/init --bare", func(t *testing.T) {
			r := argvClone(t)
			// The runner's directory, relative to the working directory, is option-like.
			t.Chdir(t.TempDir())
			if err := os.Mkdir(planted, 0o700); err != nil {
				t.Fatal(err)
			}
			git.plant(t)
			_ = (&gitRunner{repo: r, dir: planted}).initBare(t.Context())
			afterMarker(t, git.calls(t), "init", planted)
		}},
		{"method.go/merge/update-ref", func(t *testing.T) {
			r := argvClone(t)
			// Each update-ref reads as done, so the second runs too.
			git.plant(t, plantedAnswer{pattern: "\x1frefs/heads/"})
			_, _ = (&gitRunner{repo: r, dir: r.dir, unchanged: true}).merge(t.Context(), nil, "change", planted, "priority", planted2)
			afterMarker(t, git.calls(t), "update-ref", planted, planted2)
		}},
		{"method.go/merge/merge-tree --write-tree", func(t *testing.T) {
			// Its one outside value is --merge-base=<below>, attached; the names it merges are the
			// worker's own. A below that is no commit is refused before any git runs.
			git.refusedBeforeGit(t, below)
		}},
		{"method.go/squash/commit-tree", func(t *testing.T) {
			r := argvClone(t)
			git.plant(t)
			_, _ = (&gitRunner{repo: r, dir: r.dir}).squash(t.Context(), planted, planted2)
			calls := git.calls(t)
			afterMarker(t, calls, "commit-tree", planted2)
			follows(t, calls, "commit-tree", "-p", planted)
		}},
		{"method.go/entry/ls-tree", func(t *testing.T) {
			r := argvClone(t)
			git.plant(t)
			c := &comparison{g: &gitRunner{repo: r, dir: r.dir}, entries: make(map[treePath]treeEntry)}
			_, _ = c.entry(t.Context(), planted, planted2)
			afterMarker(t, git.calls(t), "ls-tree", planted, planted2)
		}},
		{"method.go/unlabelled/cat-file blob", func(t *testing.T) {
			r := argvClone(t)
			git.plant(t)
			key := treePath{tree: sha, path: "argv.txt"}
			c := &comparison{
				g:       &gitRunner{repo: r, dir: r.dir},
				entries: map[treePath]treeEntry{key: {kind: "blob", oid: planted}},
				blobs:   make(map[string][]byte),
			}
			_, _ = c.unlabelled(t.Context(), key.tree, key.path)
			afterMarker(t, git.calls(t), "cat-file", planted)
		}},
		{"method.go/readRenames/diff --find-renames", func(t *testing.T) {
			r := argvClone(t)
			git.plant(t)
			_, _ = (&gitRunner{repo: r, dir: r.dir}).readRenames(t.Context(), planted, planted2)
			afterMarker(t, git.calls(t), "diff", planted, planted2)
		}},
		{"method.go/diffTreeRaw/diff-tree", func(t *testing.T) {
			r := argvClone(t)
			git.plant(t)
			_, _ = (&gitRunner{repo: r, dir: r.dir}).diffTreeRaw(t.Context(), planted, planted2)
			afterMarker(t, git.calls(t), "diff-tree", planted, planted2)
		}},
		{"method.go/protSummary/merge-base --all", func(t *testing.T) {
			r := argvClone(t)
			git.plant(t)
			_, _ = r.protSummary(t.Context(), &gitRunner{repo: r, dir: r.dir}, planted, planted2)
			afterMarker(t, git.calls(t), "merge-base", planted, planted2)
		}},
		{"method.go/compareUnchanged/diff --no-renames", func(t *testing.T) {
			r := argvClone(t)
			git.plant(t)
			c := &comparison{g: &gitRunner{repo: r, dir: r.dir, unchanged: true}}
			_, _ = c.compareUnchanged(t.Context(), sha, other, mergeResult{tree: planted}, mergeResult{}, mergeResult{tree: planted2})
			afterMarker(t, git.calls(t), "diff", planted, planted2)
		}},
	}
	for _, row := range rows {
		t.Run(row.name, row.run)
	}

	t.Run("a valid commit id and a valid ref still run", func(t *testing.T) {
		o := newArgvOrigin(t, git.real)
		text := func(edits map[int]string) string {
			var b strings.Builder
			for i := 1; i <= 9; i++ {
				line, ok := edits[i]
				if !ok {
					line = "a" + strconv.Itoa(i)
				}
				b.WriteString(line + "\n")
			}
			return b.String()
		}
		root := o.commit(t, "root", map[string]string{"argv.txt": text(nil)}, nil)
		// The base and a stale protected head edit a5 apart, so steps 1 and 2 conflict; the head
		// edits a2 too, two lines apart from a5, so step 3 lands it cleanly and compares. upper is
		// a layer on the head.
		base := o.commit(t, "base edits a5", map[string]string{"argv.txt": text(map[int]string{5: "a5 base"})}, []string{root})
		protected := o.commit(t, "protected edits a5", map[string]string{"argv.txt": text(map[int]string{5: "a5 protected"})}, []string{root})
		edited := text(map[int]string{2: "a2 head", 5: "a5 base"})
		head := o.commit(t, "head edits a2", map[string]string{"argv.txt": edited}, []string{base})
		upper := o.commit(t, "upper adds a file", map[string]string{"argv.txt": edited, "upper.txt": "upper\n"}, []string{head})
		// to merges the base into from, from first.
		from := o.commit(t, "from adds a file", map[string]string{"argv.txt": text(nil), "from.txt": "from\n"}, []string{root})
		to := o.commit(t, "to merges base into from", map[string]string{"argv.txt": text(map[int]string{5: "a5 base"}), "from.txt": "from\n"}, []string{from, base})
		ids := []string{base, protected, head, upper, from, to}

		git.plant(t)
		questions := []Question{{Head: head, Protected: protected}, {Below: head, Head: upper, Protected: protected}}
		for _, unchanged := range []bool{false, true} {
			h := newHandler(t.TempDir(), o.url(), 1, unchanged)
			var conflicted Response
			answered(t, h, "/v1/conflicts", Request{Repo: "o/r", Base: base, Questions: questions}, &conflicted)
			if len(conflicted.Answers) != len(questions) {
				t.Fatalf("unchanged %v: %d answers for %d questions", unchanged, len(conflicted.Answers), len(questions))
			}
			for _, a := range conflicted.Answers {
				if a.Verdict == VerdictError || a.Error != "" {
					t.Errorf("unchanged %v: answer %+v, want one with no error", unchanged, a)
				}
			}
			if unchanged {
				continue
			}
			var forwarded ForwardMergeResponse
			answered(t, h, "/v1/forward-merges", ForwardMergeRequest{Repo: "o/r", Base: base, Pairs: []ForwardMergePair{{From: from, To: to}}}, &forwarded)
			if len(forwarded.Answers) != 1 || forwarded.Answers[0].Error != "" || !forwarded.Answers[0].ForwardMergeOnly {
				t.Errorf("forward-merge answers %+v, want one that only merges the base, with no error", forwarded.Answers)
			}
		}

		carried := make(map[string]bool)
		for _, args := range git.calls(t) {
			marker := slices.IndexFunc(args, isMarker)
			for i, arg := range args {
				if strings.HasPrefix(arg, "remote.origin.url=") && (i == 0 || args[i-1] != "-c") {
					t.Errorf("git %q: %q follows no -c", withoutConfig(args), arg)
				}
				k := slices.IndexFunc(ids, func(id string) bool { return strings.Contains(arg, id) })
				if k < 0 {
					continue
				}
				carried[ids[k]] = true
				switch {
				case marker >= 0 && i > marker:
				case strings.HasPrefix(arg, "--merge-base="):
				case i > 0 && args[i-1] == "-p":
				default:
					t.Errorf("git %q: %q carries commit %s before any -- or --end-of-options, attached to no option", withoutConfig(args), arg, ids[k])
				}
			}
		}
		for _, id := range ids {
			if !carried[id] {
				t.Errorf("no git call carried commit %s", id)
			}
		}
	})
}

// standInGit is a git first on the test process's PATH, at script. It logs each call's arguments
// to log, then answers the call itself where one of its planted answers matches it, and otherwise
// runs real, the git that was first on PATH before it.
type standInGit struct {
	script, log, real string
}

// plantedAnswer is the stand-in's answer to each call whose arguments, each followed by the byte
// \x1f, hold pattern: stdout on its standard output, and exit code code.
type plantedAnswer struct {
	pattern, stdout string
	code            int
}

// newStandInGit puts a stand-in git first on PATH until t ends, with no planted answer.
func newStandInGit(t *testing.T) *standInGit {
	t.Helper()
	real, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	g := &standInGit{script: filepath.Join(bin, "git"), log: filepath.Join(t.TempDir(), "calls"), real: real}
	g.plant(t)
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	return g
}

// plant writes the stand-in with answers and empties its log. The script uses shell builtins
// alone, since execute gives git an environment with no PATH, and writes each call's line in one
// write, so the lines of calls that run at once stay apart.
func (g *standInGit) plant(t *testing.T, answers ...plantedAnswer) {
	t.Helper()
	script := "#!/bin/sh\n" +
		"line=$(printf '%s\\037' \"$@\")\n" +
		"printf '%s\\n' \"$line\" >> " + shellQuote(t, g.log) + "\n"
	if len(answers) > 0 {
		script += "case \"$line\" in\n"
		for _, a := range answers {
			script += "*" + shellQuote(t, a.pattern) + "*) printf '%s' " + shellQuote(t, a.stdout) + "; exit " + strconv.Itoa(a.code) + " ;;\n"
		}
		script += "esac\n"
	}
	script += "exec " + shellQuote(t, g.real) + " \"$@\"\n"
	written := g.script + ".new"
	if err := testexec.WriteFile(written, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(written, g.script); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(g.log, nil, 0o600); err != nil {
		t.Fatal(err)
	}
}

// calls answers each call the stand-in logged since it was last planted, its arguments in order.
func (g *standInGit) calls(t *testing.T) [][]string {
	t.Helper()
	data, err := os.ReadFile(g.log)
	if err != nil {
		t.Fatal(err)
	}
	var calls [][]string
	for line := range strings.Lines(string(data)) {
		calls = append(calls, strings.Split(strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\x1f"), "\x1f"))
	}
	return calls
}

// refusal is a request the worker must refuse before any git runs: its route and its body.
type refusal struct {
	path string
	body any
}

// refusedBeforeGit requires that a worker whose origin is unreadable answers each of requests 400,
// and that no git ran meanwhile.
func (g *standInGit) refusedBeforeGit(t *testing.T, requests ...refusal) {
	t.Helper()
	g.plant(t)
	h := newHandler(t.TempDir(), "file:///unreadable", 1, false)
	for _, req := range requests {
		if rec := postJSON(t, h, req.path, req.body); rec.Code != http.StatusBadRequest {
			t.Errorf("POST %s %+v = %d %s, want 400", req.path, req.body, rec.Code, strings.TrimSpace(rec.Body.String()))
		}
	}
	if calls := g.calls(t); len(calls) != 0 {
		t.Errorf("the requests to refuse ran git %d times, want none: %q", len(calls), shown(calls))
	}
}

// shellQuote single-quotes value for the stand-in's script, refusing a value that holds a '.
func shellQuote(t *testing.T, value string) string {
	t.Helper()
	if strings.Contains(value, "'") {
		t.Fatalf("%q holds a ', which the stand-in git does not quote", value)
	}
	return "'" + value + "'"
}

// afterMarker requires that a call of subcommand carries each of values, and that every call that
// carries one carries it after its first -- or --end-of-options, where git reads no option.
func afterMarker(t *testing.T, calls [][]string, subcommand string, values ...string) {
	t.Helper()
	for _, value := range values {
		carried := false
		for _, args := range calls {
			at := slices.IndexFunc(args, func(arg string) bool { return strings.Contains(arg, value) })
			if at < 0 {
				continue
			}
			carried = carried || gitSubcommand(withoutConfig(args)) == subcommand
			if marker := slices.IndexFunc(args, isMarker); marker < 0 || at < marker {
				t.Errorf("git %q: %q stands before any -- or --end-of-options, where git reads it as an option", withoutConfig(args), args[at])
			}
		}
		if !carried {
			t.Errorf("no git %s call carried %q; calls: %q", subcommand, value, shown(calls))
		}
	}
}

// follows requires that a call of subcommand carries value as the argument right after option,
// which takes it as its value.
func follows(t *testing.T, calls [][]string, subcommand, option, value string) {
	t.Helper()
	for _, args := range calls {
		if at := slices.Index(args, value); gitSubcommand(withoutConfig(args)) == subcommand && at > 0 && args[at-1] == option {
			return
		}
	}
	t.Errorf("no git %s call carried %q right after %s; calls: %q", subcommand, value, option, shown(calls))
}

func isMarker(arg string) bool { return arg == "--" || arg == "--end-of-options" }

// withoutConfig answers args past execute's leading -c pairs, for a failure's text and for
// gitSubcommand, which would take a -c pair's value for the subcommand.
func withoutConfig(args []string) []string {
	for len(args) >= 2 && args[0] == "-c" {
		args = args[2:]
	}
	return args
}

// shown answers each of calls past its leading -c pairs, for a failure's text.
func shown(calls [][]string) [][]string {
	out := make([][]string, len(calls))
	for i, args := range calls {
		out[i] = withoutConfig(args)
	}
	return out
}

// argvClone answers the repository o/r of a worker whose origin is unreadable, its clone made.
func argvClone(t *testing.T) *repository {
	t.Helper()
	r, err := newHandler(t.TempDir(), "file:///unreadable", 1, false).repository("o/r")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.fetchMissing(t.Context(), "", nil); err != nil {
		t.Fatal(err)
	}
	return r
}

// postJSON posts body, as JSON, to path of h and answers what h wrote.
func postJSON(t *testing.T, h http.Handler, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	data, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, bytes.NewReader(data)))
	return rec
}

// answered posts body to path of h and reads its 200 answer into answer.
func answered(t *testing.T, h http.Handler, path string, body, answer any) {
	t.Helper()
	rec := postJSON(t, h, path, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST %s = %d %s, want 200", path, rec.Code, strings.TrimSpace(rec.Body.String()))
	}
	if err := json.Unmarshal(rec.Body.Bytes(), answer); err != nil {
		t.Fatalf("POST %s answered %s: %v", path, rec.Body, err)
	}
}

// argvOrigin is repo o/r's bare repository under a file:// root, which serves a filter and any
// commit by its id, as GitHub does. The real git writes its commits with git's plumbing, so the
// stand-in logs none of them. (mergewindowtest's origin is out of reach here: that package imports
// this one.)
type argvOrigin struct {
	root, real string
	env        []string
}

func newArgvOrigin(t *testing.T, real string) *argvOrigin {
	t.Helper()
	o := &argvOrigin{root: t.TempDir(), real: real, env: []string{
		"HOME=" + t.TempDir(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_TERMINAL_PROMPT=0",
		"GIT_AUTHOR_NAME=CI test", "GIT_AUTHOR_EMAIL=ci-test@example.com", "GIT_AUTHOR_DATE=2000-01-01T00:00:00Z",
		"GIT_COMMITTER_NAME=CI test", "GIT_COMMITTER_EMAIL=ci-test@example.com", "GIT_COMMITTER_DATE=2000-01-01T00:00:00Z",
	}}
	if err := os.MkdirAll(o.dir(), 0o700); err != nil {
		t.Fatal(err)
	}
	o.git(t, "", "init", "--quiet", "--bare")
	o.git(t, "", "config", "uploadpack.allowFilter", "true")
	o.git(t, "", "config", "uploadpack.allowAnySHA1InWant", "true")
	return o
}

func (o *argvOrigin) dir() string { return filepath.Join(o.root, "o", "r.git") }

// url is the origin a worker fetches o/r from.
func (o *argvOrigin) url() string { return "file://" + o.root }

// commit writes a commit of files, each name with its content, on parents, refs it under
// refs/fixture/, and answers its id.
func (o *argvOrigin) commit(t *testing.T, message string, files map[string]string, parents []string) string {
	t.Helper()
	var tree strings.Builder
	for _, name := range slices.Sorted(maps.Keys(files)) {
		fmt.Fprintf(&tree, "100644 blob %s\t%s\n", o.git(t, files[name], "hash-object", "-w", "--stdin"), name)
	}
	args := []string{"commit-tree", "-m", message}
	for _, parent := range parents {
		args = append(args, "-p", parent)
	}
	commit := o.git(t, "", append(args, o.git(t, tree.String(), "mktree"))...)
	o.git(t, "", "update-ref", "refs/fixture/"+commit, commit)
	return commit
}

// git runs the real git in the origin with stdin, and answers its trimmed output.
func (o *argvOrigin) git(t *testing.T, stdin string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), o.real, args...)
	cmd.Dir = o.dir()
	cmd.Env = o.env
	cmd.Stdin = strings.NewReader(stdin)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("git %q: %v\n%s", args, err, stderr.Bytes())
	}
	return strings.TrimSpace(string(out))
}

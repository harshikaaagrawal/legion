//go:build basebuild

// The basebuild tag, and how a test of it is run: store_census_test.go. This file holds no test: it
// is the named-build run a test of the tag compares builds through, each the build of an immutable
// commit the run names, each proved to serve that commit before a test reads an answer from it.
//
// A run names each commit by its full id in an environment variable: HEAD_SHA for the head,
// BASELINE_SHA for the baseline (testbaseline.Variable), and ROLLBACK_SHA for a rollback, which
// only a test that asks for one reads. Whoever starts the run gives each commit as that input.
// The baseline and a rollback are binaries the run builds before the test, each from its commit's
// own source and stamped with it, at $TMPDIR/base-dispatch and $TMPDIR/rollback-dispatch
// (releaseBinary). A test of this run is a build Job's run once the head is a commit, from a clean
// checkout of that commit: the Job builds the baseline from the baseline's own source and names
// both commits. From packages/envoy, with the test's name for <Test>:
//
//	export BASELINE_SHA=<the baseline's full commit id> HEAD_SHA=$(git rev-parse HEAD)
//	source=$(mktemp -d) && git -C ../.. archive "$BASELINE_SHA" | tar -x -C "$source"
//	(cd "$source/packages/envoy" && go build -ldflags "-X main.buildCommit=$BASELINE_SHA" -o "$TMPDIR/base-dispatch" ./cmd/dispatch)
//	log="$TMPDIR/<Test>.log"
//	(
//		set -o pipefail
//		DISPATCH_TEST_DATABASE_URL="$LEGION_TEST_PG_DSN" EVIDENCE_DIR="$TMPDIR/evidence" go test -tags basebuild -timeout 30m ./cmd/dispatch -run '^<Test>$' -count=1 -v 2>&1 | tee "$log" &&
//			grep -q '^--- PASS: <Test> ' "$log" &&
//			! grep -q -- '--- SKIP' "$log"
//	)
//
// The run passes only where all three hold: go test exits 0, which pipefail keeps through the tee,
// so a test that passes before a TestMain teardown that fails still fails the run; the log holds
// the test's own --- PASS: line; and it holds no --- SKIP. The option is the subshell's alone.
// HEAD_SHA is the commit the checkout's files are: in a jj checkout whose working-copy commit is
// empty, git rev-parse HEAD names that commit's parent, the commit the files are.
//
// The head is this checkout's own build, cmdtest.BuildStamped with HEAD_SHA, so the run holds the
// checkout's files to HEAD_SHA's tree before that build and after it (sourceCheckout.requireTree).
// It compares the files with the tree rather than git's HEAD with the commit: in a jj checkout git's
// HEAD names the working-copy commit's parent, and the working-copy commit is never HEAD_SHA itself,
// so `jj new HEAD_SHA` and `jj edit HEAD_SHA` both leave HEAD_SHA's files where git's HEAD names two
// commits. A file that differs from the tree, or one beside it that git does not ignore, fails the
// run: a changed tree is never called HEAD_SHA.
//
// An input that is missing or unusable fails the test with lines that each open `could not run:`
// and name the input, before anything is built: the run never skips, and no other binary or
// commit stands in for one, since a comparison that did not run reads as one that held.
//
// The run records, for each build, its role, its commit, the SHA-256 of its binary, the SHA-256 of
// its public source archive - `git archive --format=tar <commit> | sha256sum`, which reads the
// commit and never the working copy - and the commit its process serves on /healthz, and logs that
// manifest when the test ends. Where EVIDENCE_DIR is set, it also writes the manifest there, with
// every answer a test read through the run (namedBuildRun.get), each whole in a file of its own,
// under a directory the test makes: whether the test passed or not, since a failed comparison is
// evidence as much as a passed one.

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/cmdtest"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/testbaseline"
)

const (
	// headVariable names the head's commit, and rollbackVariable a rollback's, as
	// testbaseline.Variable names the baseline's.
	headVariable     = "HEAD_SHA"
	rollbackVariable = "ROLLBACK_SHA"
	// evidenceVariable names the directory the run keeps its manifest and its answers under.
	evidenceVariable = "EVIDENCE_DIR"
	// shownDifferences is how many of the files that keep the checkout from being HEAD_SHA's tree
	// a failure names; it counts them all.
	shownDifferences = 20
)

// buildRole is one build a run can compare: its name in the manifest and in every failure, the
// variable that names its commit, and, for a build the run is given rather than one it builds,
// its file under $TMPDIR and what releaseBinary calls it.
type buildRole struct {
	name, variable, release, what string
}

var (
	headBuild     = buildRole{name: "head", variable: headVariable}
	baselineBuild = buildRole{name: "baseline", variable: testbaseline.Variable, release: "base-dispatch", what: "base release"}
	rollbackBuild = buildRole{name: "rollback", variable: rollbackVariable, release: "rollback-dispatch", what: "rollback release"}
)

// fullCommitID is a commit named by its whole id, SHA-1 or SHA-256, as git rev-parse prints it:
// the one name of a commit that nothing can move to another.
var fullCommitID = regexp.MustCompile(`^(?:[0-9a-f]{40}|[0-9a-f]{64})$`)

// namedBuild is one build of the run as its manifest records it, and the process a test started of
// it. HealthCommit is null until a process of the build has served.
type namedBuild struct {
	Role                      string  `json:"role"`
	Commit                    string  `json:"commit"`
	Binary                    string  `json:"binary"`
	BinarySHA256              string  `json:"binary_sha256"`
	PublicSourceArchiveSHA256 string  `json:"public_source_archive_sha256"`
	HealthCommit              *string `json:"health_commit"`

	role    buildRole
	process *dispatchProcess
}

// namedAnswer is one answer a test read through the run, as the manifest lists it: the build that
// answered, the request, the answer's status, type and body digest, and the file under the
// evidence directory that holds the whole answer, where there is one.
type namedAnswer struct {
	Sequence    int    `json:"sequence"`
	Role        string `json:"role"`
	Commit      string `json:"commit"`
	Method      string `json:"method"`
	Path        string `json:"path"`
	Status      int    `json:"status"`
	ContentType string `json:"content_type"`
	BodySHA256  string `json:"body_sha256"`
	File        string `json:"file,omitempty"`
}

// namedBuildRun is one test's builds, the answers it read through them, and the directory it keeps
// them in, empty where EVIDENCE_DIR is unset.
type namedBuildRun struct {
	builds   []*namedBuild
	answers  []namedAnswer
	evidence string
}

// prepareNamedBuilds readies the head and the baseline for t, and each build of also
// (rollbackBuild): it reads every input first and fails the run naming each one that is missing,
// then holds each commit to the checkout, builds the head between two reads of the checkout's files
// against HEAD_SHA's tree, and records each binary's digest and each commit's archive's. It starts
// no process: the test chooses the database and the order (namedBuildRun.start).
func prepareNamedBuilds(t *testing.T, also ...buildRole) *namedBuildRun {
	t.Helper()
	roles := append([]buildRole{headBuild, baselineBuild}, also...)
	var missing []string
	commits := make(map[string]string, len(roles))
	binaries := make(map[string]string, len(roles))
	for index, role := range roles {
		commit := strings.TrimSpace(os.Getenv(role.variable))
		switch {
		case commit == "":
			missing = append(missing, fmt.Sprintf("%s is unset: name the %s build's commit by its full id", role.variable, role.name))
		case !fullCommitID.MatchString(commit):
			missing = append(missing, fmt.Sprintf("%s=%q is no full commit id: name the %s build's commit as git rev-parse prints it, which no branch or tag can move",
				role.variable, commit, role.name))
		}
		for _, other := range roles[:index] {
			if commit != "" && commits[other.name] == commit {
				missing = append(missing, fmt.Sprintf("%s and %s both name %s: each build of the run is of a commit of its own, and a build compared with itself compares nothing",
					other.variable, role.variable, commit))
			}
		}
		commits[role.name] = commit
		if role.release != "" {
			binary, err := releaseBinary(role.what, role.release, role.variable)
			if err != nil {
				missing = append(missing, err.Error())
			}
			binaries[role.name] = binary
		}
	}
	if os.Getenv(storetest.DatabaseURLEnv) == "" {
		missing = append(missing, fmt.Sprintf("%s is unset: name the Postgres server the builds' database is made on, as %s=\"$LEGION_TEST_PG_DSN\"",
			storetest.DatabaseURLEnv, storetest.DatabaseURLEnv))
	}
	// cmdtest.BuildCommand passes it to go build -overlay, which builds sources HEAD_SHA's tree
	// does not hold.
	if os.Getenv("ENVOY_TEST_GO_OVERLAY") != "" {
		missing = append(missing, "ENVOY_TEST_GO_OVERLAY is set, so the head would be built from sources other than HEAD_SHA's: unset it")
	}
	couldNotRun(t, missing...)

	checkout := openCheckout(t)
	for _, role := range roles {
		if err := checkout.holds(commits[role.name]); err != nil {
			missing = append(missing, fmt.Sprintf("%s=%s: %v", role.variable, commits[role.name], err))
		}
	}
	// The test's own directories and the builds sit under TMPDIR, and a file under the checkout
	// that git does not ignore keeps its files from being HEAD_SHA's tree.
	for _, variable := range []string{"TMPDIR", evidenceVariable} {
		if dir := os.Getenv(variable); dir != "" && checkout.contains(dir) {
			missing = append(missing, fmt.Sprintf("%s=%s is inside the checkout %s, whose files the run holds to HEAD_SHA's tree: name a directory outside it",
				variable, dir, checkout.root))
		}
	}
	couldNotRun(t, missing...)
	run := &namedBuildRun{evidence: evidenceDirectory(t)}
	t.Cleanup(func() { run.keep(t) })

	checkout.requireTree(t, commits[headBuild.name], "before the head's build")
	binaries[headBuild.name] = cmdtest.BuildStamped(t, "envoy-dispatch", commits[headBuild.name])
	checkout.requireTree(t, commits[headBuild.name], "after the head's build")
	for _, role := range roles {
		build := &namedBuild{Role: role.name, Commit: commits[role.name], Binary: binaries[role.name], role: role}
		// A binary or a source archive that cannot be read is an input the run lacks, as a missing
		// one is: nothing of the builds under test has run yet.
		var err error
		if build.BinarySHA256, err = fileSHA256(build.Binary); err != nil {
			couldNotRun(t, fmt.Sprintf("the %s build's binary %s cannot be read: %v", role.name, build.Binary, err))
		}
		if build.PublicSourceArchiveSHA256, err = checkout.archiveSHA256(build.Commit); err != nil {
			couldNotRun(t, fmt.Sprintf("the public source archive of %s=%s cannot be read from the checkout %s: %v", role.variable, build.Commit, checkout.root, err))
		}
		t.Logf("the %s build is %s, of %s=%s: binary sha256 %s, public source archive sha256 %s",
			role.name, build.Binary, role.variable, build.Commit, build.BinarySHA256, build.PublicSourceArchiveSHA256)
		run.builds = append(run.builds, build)
	}
	if rollback := os.Getenv(rollbackVariable); rollback != "" && !slices.Contains(roles, rollbackBuild) {
		t.Logf("%s=%s names a rollback build this test compares with nothing: it reads the head and the baseline alone", rollbackVariable, rollback)
	}
	return run
}

// couldNotRun fails the test where problems names any input it lacks, one line for each, each
// opening `could not run:`, and ends it there. It never skips: a run that could not compare
// reads as one that did not run, never as one that held.
func couldNotRun(t *testing.T, problems ...string) {
	t.Helper()
	if len(problems) == 0 {
		return
	}
	for _, problem := range problems {
		t.Errorf("could not run: %s", problem)
	}
	t.FailNow()
}

// evidenceDirectory makes the directory of t's own under EVIDENCE_DIR that the run keeps its
// evidence in, and answers it, or the empty string where EVIDENCE_DIR is unset. The directory is
// named after the test and made anew by each run, so no two runs write over each other's.
func evidenceDirectory(t *testing.T) string {
	t.Helper()
	root := os.Getenv(evidenceVariable)
	if root == "" {
		return ""
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		couldNotRun(t, fmt.Sprintf("%s=%s cannot be made: %v", evidenceVariable, root, err))
	}
	dir, err := os.MkdirTemp(root, strings.ReplaceAll(t.Name(), "/", "_")+"-")
	if err == nil {
		err = os.Mkdir(filepath.Join(dir, "answers"), 0o755)
	}
	if err != nil {
		couldNotRun(t, fmt.Sprintf("%s=%s takes no directory of this test's own: %v", evidenceVariable, root, err))
	}
	t.Logf("the run keeps its evidence under %s", dir)
	return dir
}

// build is the run's build of role, which prepareNamedBuilds readied.
func (run *namedBuildRun) build(t *testing.T, role buildRole) *namedBuild {
	t.Helper()
	for _, build := range run.builds {
		if build.role == role {
			return build
		}
	}
	t.Fatalf("the run readied no %s build: name it to prepareNamedBuilds", role.name)
	return nil
}

// start starts a process of role's build over databaseURL under options, which names no binary of
// its own, and waits for it to serve. Every build carries one DISPATCH_SIGNING_KEY,
// previousBuildSigningKey, unless options names another: a process whose key a live peer does not
// share refuses to start (processes.Register). It then reads the process's /healthz through get,
// records the commit it serves, and fails the run as one that could not run unless that is the
// build's commit: a binary that serves another commit, or none, is not the build the run names.
func (run *namedBuildRun) start(t *testing.T, role buildRole, databaseURL string, options dispatchOptions) *dispatchProcess {
	t.Helper()
	build := run.build(t, role)
	if options.Binary != "" {
		t.Fatalf("the run starts the %s build's own binary, %s, and options name %s", role.name, build.Binary, options.Binary)
	}
	options.Binary = build.Binary
	if options.SigningKey == "" {
		options.SigningKey = previousBuildSigningKey
	}
	build.process = startDispatchProcessWith(t, databaseURL, options)
	build.process.waitHealthy(t)
	health := run.get(t, role, "/healthz")
	var served struct {
		Commit *string `json:"commit"`
	}
	if health.status != http.StatusOK {
		t.Fatalf("the %s build's /healthz answers %s", role.name, health)
	}
	if err := json.Unmarshal(health.body, &served); err != nil {
		t.Fatalf("decode the %s build's /healthz: %v: %s", role.name, err, health)
	}
	commit := ""
	if served.Commit != nil {
		commit = *served.Commit
	}
	build.HealthCommit = &commit
	if commit != build.Commit {
		couldNotRun(t, fmt.Sprintf("the %s build %s serves the commit %q on /healthz, not %s=%s: build it from that commit, stamped with it",
			role.name, build.Binary, commit, role.variable, build.Commit))
	}
	t.Logf("the %s build serves %s=%s, its /healthz commit, on port %d", role.name, role.variable, commit, build.process.port)
	return build.process
}

// get reads path from the process of role's build as the test's person (dispatchProcess.send)
// and keeps the answer, in the run's manifest and, under EVIDENCE_DIR, whole in a file of its
// own (rawAnswer). A comparison reads every answer through it, so the evidence holds each build's
// answer as it came, the baseline's as much as the head's.
func (run *namedBuildRun) get(t *testing.T, role buildRole, path string) httpAnswer {
	t.Helper()
	build := run.build(t, role)
	if build.process == nil {
		t.Fatalf("no process of the %s build serves: start one (namedBuildRun.start) before reading %s", role.name, path)
	}
	answer := build.process.send(t, http.MethodGet, path, "", asUser(dispatchTestLogin))
	digest := sha256.Sum256(answer.body)
	kept := namedAnswer{
		Sequence: len(run.answers) + 1, Role: role.name, Commit: build.Commit, Method: http.MethodGet, Path: path,
		Status: answer.status, ContentType: answer.header.Get("Content-Type"), BodySHA256: hex.EncodeToString(digest[:]),
	}
	if run.evidence != "" {
		kept.File = filepath.Join("answers", fmt.Sprintf("%03d-%s.http", kept.Sequence, role.name))
		if err := os.WriteFile(filepath.Join(run.evidence, kept.File), rawAnswer(answer), 0o644); err != nil {
			t.Fatalf("keep the %s build's answer to GET %s: %v", role.name, path, err)
		}
	}
	run.answers = append(run.answers, kept)
	return answer
}

// rawAnswer is answer as an HTTP/1.1 response: its status line, its headers and its body, byte for
// byte as the client read it.
func rawAnswer(answer httpAnswer) []byte {
	var raw bytes.Buffer
	fmt.Fprintf(&raw, "HTTP/1.1 %d %s\r\n", answer.status, http.StatusText(answer.status))
	_ = answer.header.Write(&raw)
	raw.WriteString("\r\n")
	raw.Write(answer.body)
	return raw.Bytes()
}

// keep logs the run's builds and, under EVIDENCE_DIR, writes them with the answers read through
// them to manifest.json. It runs as the test ends, whether it passed or not.
func (run *namedBuildRun) keep(t *testing.T) {
	builds, err := json.MarshalIndent(run.builds, "", "  ")
	if err != nil {
		t.Errorf("encode the named builds' manifest: %v", err)
		return
	}
	t.Logf("the named builds' manifest:\n%s", builds)
	if run.evidence == "" {
		return
	}
	manifest, err := json.MarshalIndent(struct {
		Test    string        `json:"test"`
		Builds  []*namedBuild `json:"builds"`
		Answers []namedAnswer `json:"answers"`
	}{Test: t.Name(), Builds: run.builds, Answers: run.answers}, "", "  ")
	if err == nil {
		err = os.WriteFile(filepath.Join(run.evidence, "manifest.json"), append(manifest, '\n'), 0o644)
	}
	if err != nil {
		t.Errorf("keep the named builds' manifest under %s: %v", run.evidence, err)
		return
	}
	t.Logf("kept the manifest and %d answer(s) under %s", len(run.answers), run.evidence)
}

// fileSHA256 is the hex SHA-256 of the file at path.
func fileSHA256(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()
	digest := sha256.New()
	if _, err := io.Copy(digest, file); err != nil {
		return "", fmt.Errorf("read %s: %w", path, err)
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

// sourceCheckout is the checkout the test runs in, as git reads it, which a Git checkout and a jj
// checkout git also reads (a Legion workspace) both are: root is its top. Every git command it
// starts runs in dir, a directory of the test's own, names root with -C, and gets env and nothing
// else of the caller's environment (sourceControlEnv).
type sourceCheckout struct {
	root, dir string
	env       []string
}

// openCheckout is the checkout the test's directory is in, or the run could not run: it reads
// every commit and the head's files through git.
func openCheckout(t *testing.T) sourceCheckout {
	t.Helper()
	here, err := os.Getwd()
	if err != nil {
		t.Fatalf("read the test's directory: %v", err)
	}
	dir := t.TempDir()
	checkout := sourceCheckout{root: here, dir: dir, env: sourceControlEnv(dir)}
	root, err := checkout.output(nil, "rev-parse", "--show-toplevel")
	if err != nil {
		couldNotRun(t, fmt.Sprintf("the test's directory %s is in no checkout git reads (%v): the run reads each commit, and the head's files against HEAD_SHA's tree, through git", here, err))
	}
	checkout.root = root
	return checkout
}

// sourceControlEnv is the whole environment of every git command the run starts: PATH to find git
// by, a home of the test's own, and no configuration or attributes of the machine's or of its
// user's. A pod hands every process GIT_DIR, GIT_CONFIG_* pairs and the like, which outrank -C and
// change what git reads (docs/testing/a-test-that-starts-jj-or-git-inherits-no-pods-environment.md),
// so none of the caller's environment is passed on.
func sourceControlEnv(home string) []string {
	return []string{
		"PATH=" + os.Getenv("PATH"), "HOME=" + home, "XDG_CONFIG_HOME=" + home, "LC_ALL=C",
		"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_ATTR_NOSYSTEM=1", "GIT_TERMINAL_PROMPT=0",
	}
}

// command is git args on the checkout, with extra added to its environment.
func (c sourceCheckout) command(extra []string, args ...string) *exec.Cmd {
	cmd := exec.Command("git", append([]string{"-C", c.root}, args...)...)
	cmd.Dir = c.dir
	cmd.Env = append(slices.Clone(c.env), extra...)
	return cmd
}

// read runs git args on the checkout and answers what it printed, or its failure with what it
// printed to stderr.
func (c sourceCheckout) read(extra []string, args ...string) ([]byte, error) {
	var stderr strings.Builder
	cmd := c.command(extra, args...)
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("git %s: %v: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return out, nil
}

// output is read's answer as one trimmed line.
func (c sourceCheckout) output(extra []string, args ...string) (string, error) {
	out, err := c.read(extra, args...)
	return strings.TrimSpace(string(out)), err
}

// contains reports whether path is root or a path under it.
func (c sourceCheckout) contains(path string) bool {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return false
	}
	relative, err := filepath.Rel(c.root, absolute)
	return err == nil && relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator))
}

// holds answers why the checkout does not hold commit, a full commit id, or nil where it does.
func (c sourceCheckout) holds(commit string) error {
	named, err := c.output(nil, "rev-parse", "--verify", "--quiet", commit+"^{commit}")
	if err != nil || named != commit {
		return fmt.Errorf("names no commit the checkout %s holds (%v): fetch it, which a shallow clone may lack", c.root, err)
	}
	return nil
}

// requireTree fails the run as one that could not run unless the checkout's files are commit's
// tree, saying when it looked and naming up to shownDifferences of the files that differ.
func (c sourceCheckout) requireTree(t *testing.T, commit, when string) {
	t.Helper()
	differences, err := c.differences(commit)
	if err != nil {
		couldNotRun(t, fmt.Sprintf("compare the checkout %s with %s=%s's tree %s: %v", c.root, headVariable, commit, when, err))
	}
	if len(differences) > 0 {
		couldNotRun(t, fmt.Sprintf("the checkout %s is not %s=%s's tree %s, so its build would not be that commit's: %d file(s) differ, among them %s; "+
			"run from a checkout whose files are that commit's", c.root, headVariable, commit, when, len(differences),
			strings.Join(differences[:min(len(differences), shownDifferences)], "; ")))
	}
}

// differences is every file that keeps the checkout from being commit's tree: each file of the
// tree whose file in the checkout differs from it or is gone, and each file beside them that git
// does not ignore. It reads through an index of the test's own, which read-tree fills from commit
// and the refresh holds to the files, so it writes nothing to the repository or to its index.
func (c sourceCheckout) differences(commit string) ([]string, error) {
	scratch, err := os.MkdirTemp(c.dir, "tree-")
	if err != nil {
		return nil, err
	}
	index := []string{"GIT_INDEX_FILE=" + filepath.Join(scratch, "index")}
	if _, err := c.read(index, "read-tree", commit); err != nil {
		return nil, err
	}
	// The index read-tree writes holds no file's stat, so the refresh hashes every file and keeps
	// the stat of each that matches its blob; -q goes on past those that do not.
	if _, err := c.read(index, "update-index", "-q", "--refresh"); err != nil {
		return nil, err
	}
	changed, err := c.read(index, "diff-files", "--name-only", "-z")
	if err != nil {
		return nil, err
	}
	untracked, err := c.read(index, "ls-files", "-z", "--others", "--exclude-standard")
	if err != nil {
		return nil, err
	}
	var differences []string
	for path := range strings.SplitSeq(strings.TrimSuffix(string(changed), "\x00"), "\x00") {
		if path != "" {
			differences = append(differences, path+" differs from the tree")
		}
	}
	for path := range strings.SplitSeq(strings.TrimSuffix(string(untracked), "\x00"), "\x00") {
		if path != "" {
			differences = append(differences, path+" is no file of the tree")
		}
	}
	return differences, nil
}

// archiveSHA256 is the hex SHA-256 of commit's public source archive, `git archive --format=tar
// <commit>`, read as git writes it.
func (c sourceCheckout) archiveSHA256(commit string) (string, error) {
	digest := sha256.New()
	var stderr strings.Builder
	cmd := c.command(nil, "archive", "--format=tar", commit)
	cmd.Stdout, cmd.Stderr = digest, &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("git archive --format=tar %s: %v: %s", commit, err, strings.TrimSpace(stderr.String()))
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

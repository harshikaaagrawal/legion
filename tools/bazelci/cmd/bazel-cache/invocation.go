package main

import (
	"fmt"
	"path"
	"regexp"
	"strconv"
	"strings"
	"unicode"

	"github.com/sjawhar/legion/tools/bazelci/bep"
	"github.com/sjawhar/legion/tools/bazelci/execlog"
)

// facts is what one invocation directory says of its executed spawns, judged by the one failure
// rule (analyze). The upload, the daily comparison and ran judge an invocation's test spawns by it.
type facts struct {
	artifact *bep.Artifact
	// tests are the executed test spawns, one group for each test directory (the target, its
	// configuration, Bazel's run and shard) and action digest, with each try of it.
	tests []*testGroup
	// passes are the other spawns that executed with an action digest and passed: build actions
	// and the test.xml generation of a test, each a candidate pass entry.
	passes []*execlog.Spawn
}

// testGroup is one executed test spawn and its tries (--flaky_test_attempts runs the same spawn,
// with the same digest, again).
type testGroup struct {
	label    string
	bazelRun int32
	shard    int32
	tries    []*execlog.Spawn
	// digest is the action digest, nil in the daily audit mode, which records none.
	digest *execlog.Digest
	key    string
	keyErr error
	// failed says a try failed by the failure rule; why says how each did.
	failed bool
	// unjudged says a try has no single TestResult to judge it by: where no try failed, the
	// group has no result.
	unjudged bool
	exitCode int32
	why      []string
}

// status is the group's status in an index row: a failure where a try failed, else a pass.
func (g *testGroup) status() string {
	if g.failed {
		return statusFailure
	}
	return statusPass
}

// result is the group's status for a comparison: a failure where a try failed, no result ("")
// where a try has no single TestResult, and a pass otherwise.
func (g *testGroup) result() string {
	switch {
	case g.failed:
		return statusFailure
	case g.unjudged:
		return ""
	}
	return statusPass
}

func (g *testGroup) describe() string {
	return fmt.Sprintf("%s shard %d run %d", g.label, g.shard, g.bazelRun)
}

// shardOrRun is a test directory's shard or run component.
var shardOrRun = regexp.MustCompile(`^(shard|run)_([0-9]+)_of_[0-9]+$`)

// testDir is the testlogs directory a test spawn writes into: the directory of its undeclared
// outputs (test.outputs), which every test spawn declares, or of its test.xml.
func testDir(s *execlog.Spawn) string {
	for _, suffix := range []string{"/test.outputs", "/test.xml"} {
		for _, out := range s.Outputs {
			if strings.HasSuffix(out, suffix) && strings.Contains(out, "/testlogs/") {
				return path.Dir(out)
			}
		}
	}
	return ""
}

// coordinates reads Bazel's run and shard numbers from a test directory; each is 1 where the
// directory names none.
func coordinates(dir string) (run, shard int32) {
	run, shard = 1, 1
	for _, part := range strings.Split(dir, "/") {
		if m := shardOrRun.FindStringSubmatch(part); m != nil {
			n, _ := strconv.ParseInt(m[2], 10, 32)
			if m[1] == "shard" {
				shard = int32(n)
			} else {
				run = int32(n)
			}
		}
	}
	return run, shard
}

// resultKey is a TestResult's identity less its opaque configuration.
type resultKey struct {
	label               string
	run, shard, attempt int32
}

// analyze reads the executed spawns of an invocation's compact log, and judges each executed test
// spawn by the one failure rule: a try fails where its spawn exited with a code other than 0 or
// with a status (a timeout included), where its TestResult has any status but PASSED, or where
// its Playwright report names a row that failed on a try or cannot be read. A group fails where
// any try failed, so a pass on a later try, of Bazel's or of Playwright's, is a failure of its
// digest. A try that matches no single TestResult is judged by its spawn alone, and leaves its
// group with no result where no try failed.
func analyze(a *bep.Artifact) *facts {
	f := &facts{artifact: a}
	results := map[resultKey][]*bep.TestResult{}
	for i := range a.Stream.TestResults {
		r := &a.Stream.TestResults[i]
		k := resultKey{r.ID.Label, r.ID.Run, r.ID.Shard, r.ID.Attempt}
		results[k] = append(results[k], r)
	}
	attempts := map[string]int32{}
	groups := map[string]*testGroup{}
	for i := range a.Log.Spawns {
		s := &a.Log.Spawns[i]
		if s.CacheHit {
			continue
		}
		if s.Mnemonic != execlog.TestRunnerMnemonic || s.IsTestXMLGeneration() {
			if s.Digest != nil && s.ExitCode == 0 && s.Status == "" {
				f.passes = append(f.passes, s)
			}
			continue
		}
		dir := testDir(s)
		where := s.TargetLabel + "\x00" + dir
		attempts[where]++
		attempt := attempts[where]
		digest := ""
		if s.Digest != nil {
			digest = s.Digest.Hash
		}
		g := groups[where+"\x00"+digest]
		if g == nil {
			g = &testGroup{label: s.TargetLabel, digest: s.Digest}
			g.bazelRun, g.shard = coordinates(dir)
			g.key, g.keyErr = a.Log.InputKey(s)
			groups[where+"\x00"+digest] = g
			f.tests = append(f.tests, g)
		}
		g.tries = append(g.tries, s)
		failed := s.ExitCode != 0 || s.Status != ""
		if failed {
			g.why = append(g.why, fmt.Sprintf("try %d exited %d (%s)", attempt, s.ExitCode, strings.ToLower(strings.ReplaceAll(s.Status, "_", " "))))
			if g.exitCode == 0 {
				g.exitCode = s.ExitCode
			}
		}
		matched := results[resultKey{s.TargetLabel, g.bazelRun, g.shard, attempt}]
		if len(matched) != 1 {
			g.unjudged = true
			g.failed = g.failed || failed
			continue
		}
		r := matched[0]
		if r.Status != "PASSED" && !failed {
			failed = true
			g.why = append(g.why, fmt.Sprintf("try %d's TestResult is %s", attempt, r.Status))
		}
		for j, ref := range r.Outputs {
			if ref.Name != playwrightReport {
				continue
			}
			if why := readPlaywright(a, *r, j); why != "" {
				failed = true
				g.why = append(g.why, fmt.Sprintf("try %d: %s", attempt, why))
			}
		}
		g.failed = g.failed || failed
	}
	return f
}

// readPlaywright reads one Playwright report of the invocation and says why it makes its target a
// failure: a row that failed on a try, or a report it cannot read.
func readPlaywright(a *bep.Artifact, r bep.TestResult, output int) string {
	data, err := a.ReadReport(r, output)
	if err != nil {
		return fmt.Sprintf("its Playwright report cannot be read: %v", err)
	}
	rows, err := retriedRows(data)
	if err != nil {
		return fmt.Sprintf("its Playwright report cannot be read: %v", err)
	}
	if len(rows) == 0 {
		return ""
	}
	return "its Playwright report names a row that failed on a try: " + strings.Join(rows, "; ")
}

// plain is s with each control character written as its Go escape (\n, \r, \x1b, \u2028), so
// text a run controls, a target's label, a Playwright row's title or a status, prints on one line
// of a job's log, where a line that starts with :: is a workflow command.
func plain(s string) string {
	if !strings.ContainsFunc(s, control) {
		return s
	}
	var b strings.Builder
	for _, r := range s {
		if !control(r) {
			b.WriteRune(r)
			continue
		}
		q := strconv.QuoteRune(r)
		b.WriteString(q[1 : len(q)-1])
	}
	return b.String()
}

func control(r rune) bool { return unicode.IsControl(r) || r == '\u2028' || r == '\u2029' }

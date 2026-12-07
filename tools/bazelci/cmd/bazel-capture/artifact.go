package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"github.com/sjawhar/legion/tools/bazelci/bep"
)

func newArtifact(opts *options, stdout, stderr io.Writer) *cobra.Command {
	var headSHA string
	cmd := &cobra.Command{
		Use:   "artifact",
		Short: "Capture real invocations' paired results and cache directories through bep.Bundle, each what a job places at <invocation>/ in its two artifacts, and the served-download proof",
		Args:  usageArgs(cobra.NoArgs),
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := opts.resolve(); err != nil {
				return err
			}
			if len(headSHA) != 40 {
				return usageError{fmt.Errorf("--head-sha %q is no 40-digit commit", headSHA)}
			}
			return opts.captureArtifacts(cmd.Context(), stdout, stderr, headSHA)
		},
	}
	cmd.Flags().StringVar(&headSHA, "head-sha", "", "the commit the capture ran at, for each manifest's origin")
	return cmd
}

// architecture is GitHub's name of the runner's architecture.
func architecture() string {
	if runtime.GOARCH == "amd64" {
		return "x64"
	}
	return runtime.GOARCH
}

// captureOrigin is the origin of a captured invocation's manifest: run 1, attempt 1 of the job
// capture at headSHA, the invocation token <name>-0000.
func captureOrigin(headSHA, name string) bep.Origin {
	return bep.Origin{
		Repository: "cybermonklabs/legion", HeadSHA: headSHA, Event: "capture", RunID: 1, Attempt: 1,
		Job: "capture", Invocation: name + "-0000", Architecture: architecture(), Command: "test",
	}
}

// captureArtifacts runs real invocations of capture-ws and collects each with bep.Bundle into
// artifacts/<case>/results and artifacts/<case>/cache: executed, served (a remote hit of the
// executed run's results, which reach bazel-remote the way the uploader puts bazel-new into the
// bucket), sharded, retry and the uncached audit.
func (o *options) captureArtifacts(ctx context.Context, stdout, stderr io.Writer, headSHA string) (err error) {
	out := filepath.Join(o.testdata, "artifacts")
	scratch := filepath.Join(o.scratch, "artifact")
	if err := freshDir(out); err != nil {
		return err
	}
	if err := freshDir(scratch); err != nil {
		return err
	}
	session := &recorder{stderr: stderr}
	defer func() {
		if serr := session.expect(context.WithoutCancel(ctx), o.bazelCommand("shutdown"), 0); err == nil {
			err = serr
		}
		if werr := session.write(out, "Every command of `bazel-capture artifact`, in the order it ran them."); err == nil {
			err = werr
		}
	}()
	br, err := o.startBazelRemote(ctx, session, filepath.Join(scratch, "bazel-remote"), "--storage_mode=uncompressed")
	if err != nil {
		return err
	}
	defer br.stop()

	tests := []string{"//:pass_test", "//:reports_test", "@ext//:ext_test"}
	// invocation runs one bazel test into scratch/<name>, bundles it into artifacts/<name>, and
	// checks the bundle's TestResults.
	invocation := func(name, header string, diskCache string, setup func(r *recorder) error, flags []string, targets []string, check func(bep.TestResult) error) (*bep.Manifest, error) {
		r := &recorder{stderr: stderr}
		defer func() { session.lines = append(session.lines, r.lines...) }()
		r.note("case %s", name)
		run := filepath.Join(scratch, name)
		if err := freshDir(run); err != nil {
			return nil, err
		}
		if diskCache != "" {
			if err := freshDir(diskCache); err != nil {
				return nil, err
			}
		}
		if setup != nil {
			if err := setup(r); err != nil {
				return nil, err
			}
		}
		if err := r.expect(ctx, testCommand(o, run, flags, targets...), 0); err != nil {
			return nil, err
		}
		dir := filepath.Join(out, name)
		in := bep.BundleInput{
			BEP: filepath.Join(run, "bep.json"), ExecLog: filepath.Join(run, "execution-log.binpb.zst"), DiskCache: diskCache,
			Origin: captureOrigin(headSHA, name), Results: filepath.Join(dir, "results"), Cache: filepath.Join(dir, "cache"),
		}
		r.note("bep.Bundle(%+v)", in)
		m, err := bep.Bundle(in)
		if err != nil {
			return nil, err
		}
		a, err := bep.ReadArtifact(in.Results)
		if err != nil {
			return nil, fmt.Errorf("%s: the bundle does not validate: %w", name, err)
		}
		if err := checkResults(a.Stream.TestResults, check); err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		return m, r.write(dir, header)
	}
	clean := func(r *recorder) error { return r.expect(ctx, o.bazelCommand("clean"), 0) }

	diskExecuted := filepath.Join(scratch, "disk-cache-executed")
	executed, err := invocation("executed", "The executed case: a cold run of three tests with a CI job's cache flags, the bazel-remote empty, collected by bep.Bundle.",
		diskExecuted, clean, cacheFlags(diskExecuted, br.grpcURL), tests, requireStrategy("linux-sandbox", false))
	if err != nil {
		return err
	}
	diskServed := filepath.Join(scratch, "disk-cache-served")
	served, err := invocation("served", "The served case: the same tests after bazel clean, with a new disk cache, served by bazel-remote, which holds the executed run's disk cache; --remote_download_minimal with --remote_download_regex=.*testlogs/.* and --nozip_undeclared_test_outputs.",
		diskServed, func(r *recorder) error {
			if err := br.seed(ctx, r, diskExecuted); err != nil {
				return err
			}
			return clean(r)
		}, cacheFlags(diskServed, br.grpcURL), tests, requireStrategy("remote cache hit", true))
	if err != nil {
		return err
	}
	if err := servedProof(out, executed, served, stdout); err != nil {
		return err
	}
	diskSharded := filepath.Join(scratch, "disk-cache-sharded")
	if _, err := invocation("sharded", "The sharded case: a test with shard_count = 2.",
		diskSharded, nil, cacheFlags(diskSharded, br.grpcURL), []string{"//:sharded_test"}, requireStrategy("linux-sandbox", false)); err != nil {
		return err
	}
	markers := filepath.Join(scratch, "markers")
	diskRetry := filepath.Join(scratch, "disk-cache-retry")
	if _, err := invocation("retry", "The retry case: a test that fails on its first try and passes on its second under --flaky_test_attempts=2.",
		diskRetry, func(r *recorder) error {
			r.note("empty %s", markers)
			return freshDir(markers)
		}, append(cacheFlags(diskRetry, br.grpcURL), "--flaky_test_attempts=2", "--test_env=CAPTURE_MARKER_DIR="+markers, "--sandbox_writable_path="+markers),
		[]string{"//:flaky_test"}, requireStrategy("linux-sandbox", false)); err != nil {
		return err
	}
	if _, err := invocation("audit", "The uncached audit case: the daily audit mode (--nocache_test_results --noremote_accept_cached) after bazel clean with no remote and no disk cache, so the test spawns have no action digest and the cache artifact holds invocation-id.txt alone.",
		"", clean, []string{"--nocache_test_results", "--noremote_accept_cached"}, tests, requireStrategy("linux-sandbox", false)); err != nil {
		return err
	}
	return nil
}

// requireStrategy checks that a TestResult ran with the strategy given, served by a remote cache
// or not.
func requireStrategy(strategy string, cachedRemotely bool) func(bep.TestResult) error {
	return func(t bep.TestResult) error { return strategyIs(t, strategy, cachedRemotely) }
}

// servedProof compares each report the served run names with the executed run's report of the
// same test and name, byte for byte and by SHA-256, and writes artifacts/served-proof.txt. A report
// missing after the served run, or one that differs, fails the proof.
func servedProof(out string, executed, served *bep.Manifest, stdout io.Writer) error {
	type copied struct {
		sha  string
		size int64
		data []byte
	}
	read := func(name string, m *bep.Manifest) (map[string]copied, error) {
		reports := map[string]copied{}
		for _, r := range m.Results {
			for _, rep := range r.Reports {
				data, err := os.ReadFile(filepath.Join(out, name, "results", filepath.FromSlash(rep.Path)))
				if err != nil {
					return nil, err
				}
				reports[r.Result.Label+" "+rep.Reference.Name] = copied{rep.SHA256, rep.Bytes, data}
			}
		}
		return reports, nil
	}
	want, err := read("executed", executed)
	if err != nil {
		return err
	}
	got, err := read("served", served)
	if err != nil {
		return err
	}
	var b strings.Builder
	b.WriteString("# The served-download proof: each report the served run's build events name, saved by bep.Bundle after a remote cache hit\n")
	b.WriteString("# with --remote_download_minimal --remote_download_regex=.*testlogs/.* --nozip_undeclared_test_outputs, against the executed run's copy.\n")
	b.WriteString("# label reference bytes executed-sha256 served-sha256 verdict\n")
	var failures []string
	for _, name := range slices.Sorted(maps.Keys(want)) {
		w := want[name]
		g, ok := got[name]
		verdict := "same"
		switch {
		case !ok:
			verdict = "MISSING after the served run"
		case g.sha != w.sha || g.size != w.size || !bytes.Equal(g.data, w.data):
			verdict = "DIFFERS"
		}
		if verdict != "same" {
			failures = append(failures, name+": "+verdict)
		}
		fmt.Fprintf(&b, "%s %d %s %s %s\n", name, w.size, w.sha, g.sha, verdict)
	}
	for _, name := range slices.Sorted(maps.Keys(got)) {
		if _, ok := want[name]; !ok {
			failures = append(failures, name+": named only by the served run")
			fmt.Fprintf(&b, "%s - - %s ONLY IN THE SERVED RUN\n", name, got[name].sha)
		}
	}
	verdict := fmt.Sprintf("# %d reports compared: all the same\n", len(want))
	if len(failures) > 0 {
		verdict = fmt.Sprintf("# FAILED: %s\n", strings.Join(failures, "; "))
	}
	b.WriteString(verdict)
	fmt.Fprint(stdout, b.String())
	if err := os.WriteFile(filepath.Join(out, "served-proof.txt"), []byte(b.String()), 0o644); err != nil {
		return err
	}
	if len(failures) > 0 {
		return errors.New("the served-download proof failed: " + strings.Join(failures, "; "))
	}
	return nil
}

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/spf13/cobra"

	"github.com/sjawhar/legion/tools/bazelci/bep"
	"github.com/sjawhar/legion/tools/bazelci/execlog"
)

func newUploads(opts *options, stdout, stderr io.Writer) *cobra.Command {
	var headSHA string
	cmd := &cobra.Command{
		Use:   "uploads",
		Short: "Capture the invocations' results and cache directories the upload harness places in job artifacts, beside artifacts/: a build entry, a browser-style target's retried row, and one digest's pass, failure and daily-audit failure",
		Args:  usageArgs(cobra.NoArgs),
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := opts.resolve(); err != nil {
				return err
			}
			if len(headSHA) != 40 {
				return usageError{fmt.Errorf("--head-sha %q is no 40-digit commit", headSHA)}
			}
			return opts.captureUploads(cmd.Context(), stderr, headSHA)
		},
	}
	cmd.Flags().StringVar(&headSHA, "head-sha", "", "the commit the capture ran at, for each manifest's origin")
	return cmd
}

// captureUploads runs real invocations of capture-ws, each with a CI job's cache flags and a new
// disk cache, and collects each with bep.Bundle into uploads/<case>/results and
// uploads/<case>/cache, as captureArtifacts does for artifacts/:
//
//   - build: //:gen, a build action, beside //:pass_test, so the upload has an entry of a build
//     action to write from a merge group and to refuse from a pull request;
//   - browser-retry: //:browser_retry_test, which exits 0 and writes the real Playwright report of
//     a row that failed and passed on its retry;
//   - flip-pass, flip-fail and daily-fail: //:flaky_test with its marker present (it passes), then
//     absent (it fails, for the same digest), then absent again in the daily audit mode
//     (--nocache_test_results --noremote_accept_cached), whose spawn has no digest and the same
//     input key.
//
// Each case starts with bazel clean, so Bazel's persistent action cache serves nothing.
func (o *options) captureUploads(ctx context.Context, stderr io.Writer, headSHA string) (err error) {
	out := filepath.Join(o.testdata, "uploads")
	scratch := filepath.Join(o.scratch, "uploads")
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
		if werr := session.write(out, "Every command of `bazel-capture uploads`, in the order it ran them."); err == nil {
			err = werr
		}
	}()
	report, err := os.ReadFile(filepath.Join(o.testdata, "capture-ws", "playwright-retry-report.json"))
	if err != nil {
		return err
	}
	captured, err := os.ReadFile(filepath.Join(o.testdata, "playwright", "report.json"))
	if err != nil {
		return err
	}
	if !bytes.Equal(report, captured) {
		return errors.New("capture-ws/playwright-retry-report.json is not a byte copy of playwright/report.json, the report Playwright wrote")
	}
	br, err := o.startBazelRemote(ctx, session, filepath.Join(scratch, "bazel-remote"), "--storage_mode=uncompressed")
	if err != nil {
		return err
	}
	defer br.stop()

	// invocation runs one bazel test into scratch/<name>, expecting the exit status given, and
	// bundles it into uploads/<name>.
	invocation := func(name, header string, setup func(r *recorder) error, flags, targets []string, status int) (*bep.Artifact, error) {
		r := &recorder{stderr: stderr}
		defer func() { session.lines = append(session.lines, r.lines...) }()
		r.note("case %s", name)
		run := filepath.Join(scratch, name)
		disk := filepath.Join(scratch, "disk-cache-"+name)
		for _, dir := range []string{run, disk} {
			if err := freshDir(dir); err != nil {
				return nil, err
			}
		}
		if err := r.expect(ctx, o.bazelCommand("clean"), 0); err != nil {
			return nil, err
		}
		if setup != nil {
			if err := setup(r); err != nil {
				return nil, err
			}
		}
		if err := r.expect(ctx, testCommand(o, run, append(cacheFlags(disk, br.grpcURL), flags...), targets...), status); err != nil {
			return nil, err
		}
		dir := filepath.Join(out, name)
		in := bep.BundleInput{
			BEP: filepath.Join(run, "bep.json"), ExecLog: filepath.Join(run, "execution-log.binpb.zst"), DiskCache: disk,
			Origin: captureOrigin(headSHA, name), Results: filepath.Join(dir, "results"), Cache: filepath.Join(dir, "cache"),
		}
		r.note("bep.Bundle(%+v)", in)
		if _, err := bep.Bundle(in); err != nil {
			return nil, err
		}
		a, err := bep.ReadArtifact(in.Results)
		if err != nil {
			return nil, fmt.Errorf("%s: the bundle does not validate: %w", name, err)
		}
		return a, r.write(dir, header)
	}

	build, err := invocation("build", "The build case: //:gen, a genrule, beside //:pass_test, with a CI job's cache flags.", nil, nil, []string{"//:gen", "//:pass_test"}, 0)
	if err != nil {
		return err
	}
	if s := executedSpawn(build.Log, "//:gen", "Genrule"); s == nil || s.Digest == nil {
		return errors.New("build: the log has no executed Genrule spawn of //:gen with an action digest")
	}
	browser, err := invocation("browser-retry", "The browser-retry case: //:browser_retry_test, which exits 0 and writes playwright-retry-report.json, the real report of a row that failed and passed on its Playwright retry, as its undeclared output playwright-report.json.",
		nil, nil, []string{"//:browser_retry_test"}, 0)
	if err != nil {
		return err
	}
	if err := requireReport(browser, "test.outputs/playwright-report.json", report); err != nil {
		return fmt.Errorf("browser-retry: %w", err)
	}

	markers := filepath.Join(scratch, "markers")
	flaky := []string{"--test_env=CAPTURE_MARKER_DIR=" + markers, "--sandbox_writable_path=" + markers}
	withMarker := func(present bool) func(r *recorder) error {
		return func(r *recorder) error {
			if err := freshDir(markers); err != nil {
				return err
			}
			if !present {
				r.note("empty %s", markers)
				return nil
			}
			r.note("empty %s and write %s", markers, filepath.Join(markers, "flaky_test.tried"))
			return os.WriteFile(filepath.Join(markers, "flaky_test.tried"), nil, 0o644)
		}
	}
	pass, err := invocation("flip-pass", "The flip-pass case: //:flaky_test with its marker present, so it passes on its first try.", withMarker(true), flaky, []string{"//:flaky_test"}, 0)
	if err != nil {
		return err
	}
	fail, err := invocation("flip-fail", "The flip-fail case: //:flaky_test with its marker absent, so it fails (bazel exits 3), for the digest flip-pass passed.", withMarker(false), flaky, []string{"//:flaky_test"}, 3)
	if err != nil {
		return err
	}
	daily, err := invocation("daily-fail", "The daily-fail case: //:flaky_test with its marker absent in the daily audit mode (--nocache_test_results --noremote_accept_cached), so it fails with no action digest and the input key flip-pass's run has.",
		withMarker(false), append(flaky, "--nocache_test_results", "--noremote_accept_cached"), []string{"//:flaky_test"}, 3)
	if err != nil {
		return err
	}
	return sameDigestAndKey(pass, fail, daily)
}

// executedSpawn is the first spawn of label with the mnemonic given that no cache served.
func executedSpawn(log *execlog.Log, label, mnemonic string) *execlog.Spawn {
	for i := range log.Spawns {
		if s := &log.Spawns[i]; s.TargetLabel == label && s.Mnemonic == mnemonic && !s.CacheHit {
			return s
		}
	}
	return nil
}

// requireReport fails unless a TestResult of the artifact names a report called name whose copy
// holds want.
func requireReport(a *bep.Artifact, name string, want []byte) error {
	for _, rr := range a.Manifest.Results {
		for _, rep := range rr.Reports {
			if rep.Reference.Name != name {
				continue
			}
			got, err := os.ReadFile(filepath.Join(a.Dir, filepath.FromSlash(rep.Path)))
			if err != nil {
				return err
			}
			if !bytes.Equal(got, want) {
				return fmt.Errorf("the report %s holds other bytes than the one the target copied", rep.Path)
			}
			return nil
		}
	}
	return fmt.Errorf("no TestResult names a report %s", name)
}

// sameDigestAndKey checks that //:flaky_test's own spawn has one action digest in the pass and
// the failure, none in the daily audit mode, and one input key in all three.
func sameDigestAndKey(pass, fail, daily *bep.Artifact) error {
	spawn := func(name string, a *bep.Artifact) (*execlog.Spawn, string, error) {
		spawns := a.Log.TestSpawns("//:flaky_test")
		if len(spawns) != 1 {
			return nil, "", fmt.Errorf("%s: %d test spawns of //:flaky_test, and the case runs one", name, len(spawns))
		}
		key, err := a.Log.InputKey(spawns[0])
		return spawns[0], key, err
	}
	p, pk, err := spawn("flip-pass", pass)
	if err != nil {
		return err
	}
	f, fk, err := spawn("flip-fail", fail)
	if err != nil {
		return err
	}
	d, dk, err := spawn("daily-fail", daily)
	if err != nil {
		return err
	}
	switch {
	case p.Digest == nil || f.Digest == nil || *p.Digest != *f.Digest:
		return fmt.Errorf("flip-pass's digest %v and flip-fail's %v are not one digest", p.Digest, f.Digest)
	case d.Digest != nil:
		return fmt.Errorf("daily-fail's spawn has the digest %v, and the audit mode records none", d.Digest)
	case p.ExitCode != 0 || f.ExitCode == 0 || d.ExitCode == 0:
		return fmt.Errorf("exit codes %d, %d and %d, and the cases need a pass, a failure and a failure", p.ExitCode, f.ExitCode, d.ExitCode)
	case pk != fk || pk != dk:
		return fmt.Errorf("input keys %s, %s and %s are not one key", pk, fk, dk)
	}
	return nil
}

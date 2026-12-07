package main

import (
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	"github.com/sjawhar/legion/tools/bazelci/bep"
)

// bundle exposes bep.Bundle, the collector of one invocation after it ended: it reads the
// invocation's build events, its compact log, the reports its TestResults reference and the
// job's disk cache, and writes the invocation's results and cache directories at the paths
// --results and --cache give. A job gives results/<invocation> and cache/<invocation>, and after
// its last invocation uploads results/, which also holds its s3-requests.jsonl, as
// bazel-results-<job>-<attempt> and cache/ as bazel-cache-<job>-<attempt>; bundle uploads
// nothing. The origin's GitHub fields default to the job's own variables.
func newBundle(stdout io.Writer) *cobra.Command {
	var in bep.BundleInput
	// The job's run id and attempt; the attempt is parsed to an int's own size, so no value is cut
	// short.
	runID := envNumber("GITHUB_RUN_ID", 64)
	attempt := int(envNumber("GITHUB_RUN_ATTEMPT", strconv.IntSize))
	// The flags a bundle needs, in the order cobra names missing flags.
	required := []string{"architecture", "bep", "cache", "command", "exec-log", "invocation", "job", "results"}
	cmd := &cobra.Command{
		Use:   "bundle",
		Short: "Collect one invocation's build events, compact log, reports and disk cache into its results and cache artifact directories",
		Args:  usageArgs(cobra.NoArgs),
		RunE: func(cmd *cobra.Command, _ []string) error {
			// Checked here, not with MarkFlagRequired, whose refusal cobra returns past the flag
			// error function, so it would exit 1 and not as a usage error.
			var missing []string
			for _, name := range required {
				if !cmd.Flags().Changed(name) {
					missing = append(missing, strconv.Quote(name))
				}
			}
			if len(missing) > 0 {
				return usageError{fmt.Errorf("required flag(s) %s not set", strings.Join(missing, ", "))}
			}
			m, err := bep.Bundle(in)
			if err != nil {
				return err
			}
			reports := 0
			for _, r := range m.Results {
				reports += len(r.Reports)
			}
			fmt.Fprintf(stdout, "bundled invocation %s (%s %s): %d test results, %d reports in %d directories into %s; cache into %s\n",
				m.Origin.BazelUUID, m.Origin.Job, m.Origin.Invocation, len(m.Results), reports, len(m.Directories), in.Results, in.Cache)
			return nil
		},
	}
	f := cmd.Flags()
	f.StringVar(&in.BEP, "bep", "", "the invocation's --build_event_json_file")
	f.StringVar(&in.ExecLog, "exec-log", "", "the invocation's --execution_log_compact_file")
	f.StringVar(&in.DiskCache, "disk-cache", "", "the job's --disk_cache directory (none: the cache artifact holds invocation-id.txt alone)")
	f.StringVar(&in.Results, "results", "", "the results directory to write (missing or empty)")
	f.StringVar(&in.Cache, "cache", "", "the cache directory to write (missing or empty)")
	f.StringVar(&in.Origin.Repository, "repository", os.Getenv("GITHUB_REPOSITORY"), "the repository (owner/name)")
	f.StringVar(&in.Origin.HeadSHA, "head-sha", os.Getenv("GITHUB_SHA"), "the commit the job tested")
	f.StringVar(&in.Origin.Event, "event", os.Getenv("GITHUB_EVENT_NAME"), "the run's event")
	f.Int64Var(&in.Origin.RunID, "run-id", runID, "the run's id")
	f.IntVar(&in.Origin.Attempt, "attempt", attempt, "the run's attempt")
	f.StringVar(&in.Origin.Job, "job", "", "the producer's artifact token: literal workflow job ID for a nonmatrix job (changes, browser-report), or matrix + '-' + entry for a planned matrix entry (lint-lint, shard-x86-64-1)")
	f.StringVar(&in.Origin.Invocation, "invocation", "", "the invocation token: the configuration group and the command's ordinal (ci-0000)")
	f.StringVar(&in.Origin.Architecture, "architecture", "", "the runner's architecture (x64, arm64)")
	f.StringVar(&in.Origin.Command, "command", "", "the Bazel command (build, test, run)")
	return cmd
}

// envNumber is the whole number the variable name holds, of bits bits, and 0 where it holds none:
// an empty or other text, or a number past the range of bits bits, which ParseInt answers with an
// error and the range's bound.
func envNumber(name string, bits int) int64 {
	n, err := strconv.ParseInt(os.Getenv(name), 10, bits)
	if err != nil {
		return 0
	}
	return n
}

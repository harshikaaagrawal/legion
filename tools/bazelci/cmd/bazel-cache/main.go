// Command bazel-cache is the remote cache's program in CI:
//
//   - upload writes one ci.yaml run's attempt into the bucket after the run, from each job's
//     paired results and cache artifacts and the invocation directories in them, which it reads
//     from GitHub's API as data (upload.go says what it writes and in which order);
//   - ran reads a run's invocation directories, or a job's results artifact for each invocation
//     directory in it, and prints, for each target an invocation requested, whether it failed,
//     ran or a cache served it, and compares the targets that were not served with a list
//     (ran.go); with --diff it instead compares the spawn input keys of a baseline run's
//     invocations with the current run's (ran_diff.go);
//   - bundle collects one invocation's build events, compact log, reports and disk cache into
//     its results and cache directories with bep.Bundle (bundle.go);
//   - daily reads the invocation directories of a daily audit-mode run and compares each test
//     spawn with the entry the cache holds for its inputs (daily.go).
//
// Exit codes: 0 done, 1 a failure (for ran --compare or ran --diff, a difference; for daily, a
// difference or a missing comparison), 2 a usage error.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	status := execute(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(status)
}

// usageError is a command line the program cannot run: a command, argument or flag it does not
// have, a flag it needs and was not given, or a flag's value it cannot take; it exits 2.
type usageError struct{ err error }

func (u usageError) Error() string { return u.err.Error() }

func execute(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	root := newRoot(stdout, stderr)
	root.SetArgs(args)
	err := root.ExecuteContext(ctx)
	if err == nil {
		return 0
	}
	fmt.Fprintf(stderr, "bazel-cache: %s\n", plain(err.Error()))
	var usage usageError
	if errors.As(err, &usage) {
		return 2
	}
	return 1
}

// usageArgs makes an argument validator's refusal a usage error.
func usageArgs(check cobra.PositionalArgs) cobra.PositionalArgs {
	return func(cmd *cobra.Command, args []string) error {
		if err := check(cmd, args); err != nil {
			return usageError{err}
		}
		return nil
	}
}

func newRoot(stdout, stderr io.Writer) *cobra.Command {
	root := &cobra.Command{
		Use:           "bazel-cache",
		Short:         "Write a CI run's cache entries into the bucket, read which targets ran, collect an invocation's artifacts, and compare a daily run with the cache",
		SilenceUsage:  true,
		SilenceErrors: true,
		Args:          usageArgs(cobra.NoArgs),
		RunE: func(cmd *cobra.Command, _ []string) error {
			return cmd.Help()
		},
	}
	root.SetOut(stdout)
	root.SetErr(stderr)
	root.SetFlagErrorFunc(func(_ *cobra.Command, err error) error { return usageError{err} })
	root.CompletionOptions.DisableDefaultCmd = true
	root.AddCommand(newUpload(stdout), newRan(stdout), newBundle(stdout), newDaily(stdout))
	return root
}

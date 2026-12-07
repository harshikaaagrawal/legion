// Command bazel-sweep brings to the remote cache's bucket each upload of a ci.yaml run that did not
// succeed, as .github/workflows/cache-sweep.yaml runs it every ten minutes (sweep.go says how). It
// reads and dispatches through GitHub's REST API alone and imports no client of the bucket, which
// the sweep's job would otherwise build every ten minutes.
//
// Exit codes: 0 done, 1 a failure (an upload the sweep could not bring, or a failed upload run
// whose title names no source), 2 a usage error.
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

// usageError is a command line the program cannot run: an argument or flag it does not have, or a
// flag's value it cannot take; it exits 2.
type usageError struct{ err error }

func (u usageError) Error() string { return u.err.Error() }

func execute(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	root := newSweep(stdout)
	root.SetOut(stdout)
	root.SetErr(stderr)
	root.SetArgs(args)
	err := root.ExecuteContext(ctx)
	if err == nil {
		return 0
	}
	fmt.Fprintf(stderr, "bazel-sweep: %v\n", err)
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

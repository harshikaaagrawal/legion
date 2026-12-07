// Command bazel-capture writes the fixtures of tools/bazelci/testdata from the real programs:
// Bazel 8.9.0 on the workspace capture-ws, bazel-remote in front of a recording stand-in of its
// HTTP proxy backend, and Playwright on the specs of capture-playwright and
// capture-playwright-projects. Each fixture directory holds command.txt, the exact commands that
// made it; tools/bazelci/testdata/README.md lists the bazel-capture commands themselves.
//
// Exit codes: 0 done, 1 a failure, 2 a usage error.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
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
// have, or a flag's value it cannot take; it exits 2.
type usageError struct{ err error }

func (u usageError) Error() string { return u.err.Error() }

func execute(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	root := newRoot(stdout, stderr)
	root.SetArgs(args)
	err := root.ExecuteContext(ctx)
	if err == nil {
		return 0
	}
	fmt.Fprintf(stderr, "bazel-capture: %v\n", err)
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

// options are the flags every subcommand takes: where the fixtures go, the scratch directory the
// runs write into, and the programs they run.
type options struct {
	testdata       string
	scratch        string
	bazel          string
	bazeliskHome   string
	outputUserRoot string
	bazelRemote    string
	grpcPort       int
	httpPort       int
	bazelVersion   string
}

func newRoot(stdout, stderr io.Writer) *cobra.Command {
	opts := &options{}
	root := &cobra.Command{
		Use:           "bazel-capture",
		Short:         "Write the fixtures of tools/bazelci/testdata from real runs of Bazel, bazel-remote and Playwright",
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
	flags := root.PersistentFlags()
	flags.StringVar(&opts.testdata, "testdata", "bazelci/testdata", "the testdata directory the fixtures are written into, from the tools module's root")
	flags.StringVar(&opts.scratch, "scratch", filepath.Join(os.TempDir(), "bazel-capture"), "a directory the runs write into (disk caches, bazel-remote's store, markers)")
	flags.StringVar(&opts.bazel, "bazel", "", "the bazel or bazelisk binary (default: go run github.com/bazelbuild/bazelisk@"+bazeliskVersion+")")
	flags.StringVar(&opts.bazeliskHome, "bazelisk-home", "", "BAZELISK_HOME for bazelisk (default: <scratch>/bazelisk)")
	flags.StringVar(&opts.outputUserRoot, "output-user-root", "", "Bazel's --output_user_root (default: <scratch>/bazel-root)")
	flags.StringVar(&opts.bazelRemote, "bazel-remote", "", "the bazel-remote binary (default: go run github.com/buchgr/bazel-remote/v2@"+bazelRemoteVersion+")")
	flags.IntVar(&opts.grpcPort, "grpc-port", 19092, "the 127.0.0.1 port of bazel-remote's gRPC listener")
	flags.IntVar(&opts.httpPort, "http-port", 19093, "the 127.0.0.1 port of bazel-remote's HTTP listener")
	flags.StringVar(&opts.bazelVersion, "bazel-version", defaultBazelVersion, "USE_BAZEL_VERSION; another version than "+defaultBazelVersion+" captures the shapes cold, disk-hit, audit and expanded into bazel-<version>/")
	root.AddCommand(newBazel(opts, stdout, stderr), newPlaywright(opts, stdout, stderr), newPlaywrightProjects(opts, stdout, stderr), newArtifact(opts, stdout, stderr), newUploads(opts, stdout, stderr))
	return root
}

// resolve makes every path option absolute and fills the defaults that hang off --scratch.
func (o *options) resolve() error {
	var err error
	for _, p := range []*string{&o.testdata, &o.scratch} {
		if *p, err = filepath.Abs(*p); err != nil {
			return err
		}
	}
	if o.bazeliskHome == "" {
		o.bazeliskHome = filepath.Join(o.scratch, "bazelisk")
	}
	if o.outputUserRoot == "" {
		o.outputUserRoot = filepath.Join(o.scratch, "bazel-root")
	}
	for _, p := range []*string{&o.bazeliskHome, &o.outputUserRoot} {
		if *p, err = filepath.Abs(*p); err != nil {
			return err
		}
	}
	if _, err := os.Stat(filepath.Join(o.testdata, "capture-ws", "MODULE.bazel")); err != nil {
		return fmt.Errorf("--testdata %s holds no capture-ws/MODULE.bazel: %w", o.testdata, err)
	}
	return os.MkdirAll(o.scratch, 0o755)
}

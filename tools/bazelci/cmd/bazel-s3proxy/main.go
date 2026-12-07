// Command bazel-s3proxy is a local forward proxy for bazel-remote's requests to the cache's S3
// bucket: it records every request bazel-remote sends S3, with its method and the bytes of its
// answer, where the request leaves the runner, so a read that bazel-remote's local cache answered
// counts nothing in the reading of the cache's cost (bazel-replay costs). tools/bazelci/s3record
// holds the proxy and the record.
//
// It takes bazel-remote's requests as plain HTTP on the runner, with HTTP_PROXY set to the address
// it prints and bazel-remote started with --s3.disable_ssl, and sends each on over HTTPS:
//
//	bazel-s3proxy --endpoint s3.us-east-1.amazonaws.com --bucket "$LEGION_CACHE_BUCKET" --records <results>/s3-requests
//
// It listens on --listen (by default a port the kernel picks on 127.0.0.1) and prints one line,
// "bazel-s3proxy listening on http://<address>". It records into <records>/<name>.jsonl, made
// before it listens, so a job that started it holds a record file even with no request. It
// ends at SIGINT or SIGTERM, once the requests in flight end, and cuts any still in flight after
// 30 s.
//
// Exit codes: 0 done, 1 a failure, 2 a usage error.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/sjawhar/legion/tools/bazelci/s3record"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	status := execute(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(status)
}

// usageError is a command line the program cannot run; it exits 2.
type usageError struct{ err error }

func (u usageError) Error() string { return u.err.Error() }

func execute(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	root := newRoot(stdout, stderr)
	root.SetArgs(args)
	err := root.ExecuteContext(ctx)
	if err == nil {
		return 0
	}
	fmt.Fprintf(stderr, "bazel-s3proxy: %v\n", err)
	var usage usageError
	if errors.As(err, &usage) {
		return 2
	}
	return 1
}

type options struct {
	listen, endpoint, bucket, records, name string
}

func newRoot(stdout, stderr io.Writer) *cobra.Command {
	o := &options{}
	root := &cobra.Command{
		Use:           "bazel-s3proxy",
		Short:         "Forward bazel-remote's S3 requests to the S3 endpoint over HTTPS, and record each with the bytes of its answer",
		SilenceUsage:  true,
		SilenceErrors: true,
		Args: func(_ *cobra.Command, args []string) error {
			if len(args) > 0 {
				return usageError{fmt.Errorf("no arguments are taken, and %q was given", args)}
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, _ []string) error {
			for _, f := range []struct{ name, value string }{{"--endpoint", o.endpoint}, {"--bucket", o.bucket}, {"--records", o.records}} {
				if f.value == "" {
					return usageError{fmt.Errorf("%s is needed", f.name)}
				}
			}
			return o.run(cmd.Context(), stdout, stderr)
		},
	}
	root.SetOut(stdout)
	root.SetErr(stderr)
	root.SetFlagErrorFunc(func(_ *cobra.Command, err error) error { return usageError{err} })
	root.CompletionOptions.DisableDefaultCmd = true
	f := root.Flags()
	f.StringVar(&o.listen, "listen", "127.0.0.1:0", "the address to listen on; port 0 is a port the kernel picks")
	f.StringVar(&o.endpoint, "endpoint", "", "the S3 endpoint's host, the one host forwarded (s3.us-east-1.amazonaws.com)")
	f.StringVar(&o.bucket, "bucket", "", "the bucket, whose virtual-hosted name <bucket>.<endpoint> is forwarded too")
	f.StringVar(&o.records, "records", "", "the directory the record file goes in, made where absent")
	f.StringVar(&o.name, "name", "bazel-remote", "the record file's name, without .jsonl")
	return root
}

// drainTimeout is how long the proxy waits at its signal for the requests in flight; a blob read
// that takes longer is cut, and its record with it.
const drainTimeout = 30 * time.Second

func (o *options) run(ctx context.Context, stdout, stderr io.Writer) error {
	rec, err := s3record.Open(o.records, o.name)
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", o.listen)
	if err != nil {
		return errors.Join(err, rec.Close())
	}
	srv := &http.Server{
		Handler:           s3record.NewProxy(s3record.ProxyOptions{Endpoint: o.endpoint, Bucket: o.bucket, Recorder: rec, Log: stderr}),
		ReadHeaderTimeout: 30 * time.Second,
	}
	fmt.Fprintf(stdout, "bazel-s3proxy listening on http://%s\n", ln.Addr())
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	select {
	case err = <-served:
	case <-ctx.Done():
		drain, cancel := context.WithTimeout(context.Background(), drainTimeout)
		if err = srv.Shutdown(drain); err != nil {
			err = errors.Join(fmt.Errorf("requests still in flight %s after the signal were cut: %w", drainTimeout, err), srv.Close())
		}
		cancel()
		if serr := <-served; !errors.Is(serr, http.ErrServerClosed) {
			err = errors.Join(err, serr)
		}
	}
	return errors.Join(err, rec.Close())
}

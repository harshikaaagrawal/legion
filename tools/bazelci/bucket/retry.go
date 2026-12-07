package bucket

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

// Retry is the tries of one call of the bucket: each call is tried until it succeeds or the
// caller's context ends, a try that the bucket does not answer within its time limit counts as a
// failed try, and the wait before the next try starts at Initial and doubles up to Max. A try's
// time limit is TryTimeout, and for a write TryTimeout plus its bytes at Rate. An answer that
// another try cannot change (no such object, an object that exists, a refusal such as 403) ends
// the call at once. S3's 409 to a conditional write is tried again: it answers a delete of the
// key, such as a lifecycle expiration, that finished while the write was in flight, and S3's guide
// says to write again (https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html).
// So is S3's 400 with the code RequestTimeout, its answer to a request whose body stopped
// arriving for a while (errRequestTimeout).
type Retry struct {
	Initial    time.Duration
	Max        time.Duration
	TryTimeout time.Duration
	// Rate is the slowest a write's bytes may go, in bytes a second, before its try counts as
	// unanswered; 0 adds nothing to TryTimeout.
	Rate int64
	// Log, when set, is told of each try that failed and will be tried again.
	Log func(format string, args ...any)
}

// UploadRetry is the upload's tries: a backoff of 1 s doubling to 30 s, and 2 minutes for one try
// beside the time its bytes take, which the upload sets as Rate. A write the bucket does not answer
// is tried again, so a try needs a limit of its own, or one hung request would hold the upload's
// whole deadline; 2 minutes covers a request with no body, and leaves the deadline room for several
// tries.
var UploadRetry = Retry{Initial: time.Second, Max: 30 * time.Second, TryTimeout: 2 * time.Minute}

// WithRetry is b with each call tried as r says.
func WithRetry(b Bucket, r Retry) Bucket { return &retrying{b: b, r: r} }

type retrying struct {
	b Bucket
	r Retry
}

// errTryTimeout is the cause of a try's context that ended at its time limit.
var errTryTimeout = errors.New("the bucket did not answer within the try's time limit")

// localError is a write's failure to read its own bytes: no try of the bucket can change it.
type localError struct{ err error }

func (e localError) Error() string { return e.err.Error() }

func (e localError) Unwrap() error { return e.err }

// final says another try cannot change err's answer.
func final(err error) bool {
	var status *HTTPError
	var local localError
	switch {
	case errors.Is(err, ErrNotExist), errors.Is(err, ErrExists), errors.As(err, &local):
		return true
	case errors.Is(err, errRequestTimeout):
		return false
	case errors.As(err, &status):
		return status.Code < 500 && status.Code != http.StatusTooManyRequests && status.Code != http.StatusRequestTimeout && status.Code != http.StatusConflict
	}
	return false
}

// limit is the time limit of one try of a call that sends size bytes.
func (r *retrying) limit(size int64) time.Duration {
	if r.r.Rate <= 0 || size <= 0 {
		return r.r.TryTimeout
	}
	return r.r.TryTimeout + time.Duration(float64(size)/float64(r.r.Rate)*float64(time.Second))
}

// open opens a write's bytes at their start and answers their length; a failure is a localError,
// since no try of the bucket can change it.
func (body Body) open() (io.ReadSeekCloser, int64, error) {
	r, err := body()
	if err != nil {
		return nil, 0, localError{err}
	}
	size, err := r.Seek(0, io.SeekEnd)
	if err == nil {
		_, err = r.Seek(0, io.SeekStart)
	}
	if err != nil {
		r.Close()
		return nil, 0, localError{err}
	}
	return r, size, nil
}

// sizeOf is the length of a write's bytes.
func sizeOf(body Body) (int64, error) {
	r, size, err := body.open()
	if err != nil {
		return 0, err
	}
	if err := r.Close(); err != nil {
		return 0, localError{err}
	}
	return size, nil
}

func (r *retrying) do(ctx context.Context, op, name string, size int64, call func(context.Context) error) error {
	wait := r.r.Initial
	for try := 1; ; try++ {
		tryCtx, cancel := context.WithTimeoutCause(ctx, r.limit(size), errTryTimeout)
		err := call(tryCtx)
		if err != nil && errors.Is(context.Cause(tryCtx), errTryTimeout) && ctx.Err() == nil {
			err = fmt.Errorf("%w: %v", errTryTimeout, err)
		}
		cancel()
		if err == nil || final(err) {
			return err
		}
		if ctx.Err() != nil {
			return fmt.Errorf("%s %s: try %d: %w", op, name, try, err)
		}
		if r.r.Log != nil {
			r.r.Log("%s %s: try %d failed, tried again in %s: %v", op, name, try, wait, err)
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("%s %s: try %d: %w, and the deadline came before try %d", op, name, try, err, try+1)
		case <-timer.C:
		}
		wait = min(wait*2, r.r.Max)
	}
}

func (r *retrying) Attrs(ctx context.Context, name string) (Attrs, error) {
	var a Attrs
	err := r.do(ctx, "read the attributes of", name, 0, func(ctx context.Context) error {
		var err error
		a, err = r.b.Attrs(ctx, name)
		return err
	})
	return a, err
}

func (r *retrying) Read(ctx context.Context, name string) ([]byte, error) {
	var b []byte
	err := r.do(ctx, "read", name, 0, func(ctx context.Context) error {
		var err error
		b, err = r.b.Read(ctx, name)
		return err
	})
	return b, err
}

func (r *retrying) List(ctx context.Context, prefix string) ([]Attrs, error) {
	var list []Attrs
	err := r.do(ctx, "list", prefix, 0, func(ctx context.Context) error {
		var err error
		list, err = r.b.List(ctx, prefix)
		return err
	})
	return list, err
}

func (r *retrying) Put(ctx context.Context, name string, body Body, meta Meta) error {
	size, err := sizeOf(body)
	if err != nil {
		return err
	}
	return r.do(ctx, "write", name, size, func(ctx context.Context) error { return r.b.Put(ctx, name, body, meta) })
}

func (r *retrying) Create(ctx context.Context, name string, body Body, meta Meta) error {
	size, err := sizeOf(body)
	if err != nil {
		return err
	}
	return r.do(ctx, "create", name, size, func(ctx context.Context) error { return r.b.Create(ctx, name, body, meta) })
}

// CopyOntoItself's try waits for the object's bytes as a write's does: S3 copies them before it
// answers.
func (r *retrying) CopyOntoItself(ctx context.Context, a Attrs) error {
	return r.do(ctx, "copy onto itself", a.Name, a.Size, func(ctx context.Context) error { return r.b.CopyOntoItself(ctx, a) })
}

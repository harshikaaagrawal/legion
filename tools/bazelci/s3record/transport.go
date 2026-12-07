package s3record

import (
	"bytes"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Transport is an http.RoundTripper that sends each request through base and records it into rec:
// at once where the answer has no body, else once its body is read to its end or closed. Each try
// of a client that tries again is a request of its own.
func Transport(base http.RoundTripper, rec *Recorder) http.RoundTripper {
	return &recording{base: base, rec: rec}
}

type recording struct {
	base http.RoundTripper
	rec  *Recorder
}

// maxErrorBytes is the most of an error answer's body a record keeps to read its Code from: S3's
// error body is a few hundred bytes, and no object's bytes are kept.
const maxErrorBytes = 4 << 10

func (t *recording) RoundTrip(req *http.Request) (*http.Response, error) {
	rec := newRecord(req)
	var sent atomic.Int64
	if req.Body != nil && req.Body != http.NoBody {
		// A RoundTripper must not change the request it was given.
		clone := req.Clone(req.Context())
		clone.Body = &countingBody{ReadCloser: req.Body, n: &sent}
		if req.GetBody != nil {
			// A body sent again (net/http's retry of an idle connection) crosses the wire again.
			clone.GetBody = func() (io.ReadCloser, error) {
				b, err := req.GetBody()
				if err != nil {
					return nil, err
				}
				return &countingBody{ReadCloser: b, n: &sent}, nil
			}
		}
		req = clone
	}
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		rec.RequestBytes = sent.Load()
		rec.Error = scrub(err.Error(), req)
		t.rec.Add(rec)
		return nil, err
	}
	rec.Status = resp.StatusCode
	if req.Method == http.MethodHead || resp.Body == nil || resp.Body == http.NoBody || resp.ContentLength == 0 {
		rec.RequestBytes = sent.Load()
		t.rec.Add(rec)
		return resp, nil
	}
	keep := 0
	if resp.StatusCode >= 300 {
		keep = maxErrorBytes
	}
	resp.Body = &recordedBody{ReadCloser: resp.Body, keep: keep, done: func(b *recordedBody, readErr error) {
		rec.RequestBytes = sent.Load()
		rec.ResponseBytes = b.n
		rec.ErrorCode = errorCode(b.head.Bytes())
		if readErr != nil && readErr != io.EOF {
			rec.Error = scrub(readErr.Error(), req)
		}
		t.rec.Add(rec)
	}}
	return resp, nil
}

// hostOf is the host a request is sent to.
func hostOf(req *http.Request) string {
	if req.URL.Host != "" {
		return req.URL.Host
	}
	return req.Host
}

// scrub takes the request's host out of an error's text, such as a failed lookup's: a
// virtual-hosted host names the bucket, and a record names none.
func scrub(text string, req *http.Request) string {
	if name, _ := splitHost(hostOf(req)); name != "" {
		return strings.ReplaceAll(text, name, "<host>")
	}
	return text
}

// newRecord is a request's record before its answer.
func newRecord(req *http.Request) Record {
	r := Record{
		Time:             time.Now().UTC(),
		Method:           req.Method,
		Key:              objectKey(hostOf(req), req.URL.Path),
		Query:            slices.Sorted(maps.Keys(req.URL.Query())),
		Tagging:          req.Header.Get("X-Amz-Tagging"),
		TaggingDirective: req.Header.Get("X-Amz-Tagging-Directive"),
		CopySource:       copySourceKey(req.Header.Get("X-Amz-Copy-Source")),
	}
	if v := req.Header.Get("X-Amz-Decoded-Content-Length"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			r.DecodedLength = &n
		}
	}
	return r
}

// objectKey is the key a request names, the bucket left out. A host whose first label stands
// before "s3." or "s3-" (<bucket>.s3.us-east-1.amazonaws.com) names the bucket, virtual-hosted,
// and the path is the key; on any other host (the endpoint itself, a stand-in's loopback
// address) the path's first segment is the bucket.
func objectKey(host, path string) string {
	name, _ := splitHost(host)
	if label, rest, ok := strings.Cut(name, "."); ok && label != "s3" && (strings.HasPrefix(rest, "s3.") || strings.HasPrefix(rest, "s3-")) {
		return strings.TrimPrefix(path, "/")
	}
	_, key, _ := strings.Cut(strings.TrimPrefix(path, "/"), "/")
	return key
}

// copySourceKey is the key of an x-amz-copy-source header, "<bucket>/<key>" percent-encoded with
// an optional "/" before it and "?versionId=" after it.
func copySourceKey(v string) string {
	if v == "" {
		return ""
	}
	v, _, _ = strings.Cut(v, "?")
	if u, err := url.PathUnescape(v); err == nil {
		v = u
	}
	_, key, _ := strings.Cut(strings.TrimPrefix(v, "/"), "/")
	return key
}

// errorCode is the Code of an S3 error body's head, "" where it holds none.
func errorCode(head []byte) string {
	_, rest, ok := bytes.Cut(head, []byte("<Code>"))
	if !ok {
		return ""
	}
	code, _, ok := bytes.Cut(rest, []byte("</Code>"))
	if !ok {
		return ""
	}
	return string(code)
}

// countingBody counts the bytes read from a request's body.
type countingBody struct {
	io.ReadCloser
	n *atomic.Int64
}

func (c *countingBody) Read(p []byte) (int, error) {
	n, err := c.ReadCloser.Read(p)
	c.n.Add(int64(n))
	return n, err
}

// recordedBody counts an answer's body and keeps its first keep bytes, and calls done once: at its
// end or at its close, whichever comes first. Its reader reads and closes it from one goroutine,
// as net/http's callers do.
type recordedBody struct {
	io.ReadCloser
	n    int64
	keep int
	head bytes.Buffer
	once sync.Once
	done func(*recordedBody, error)
}

func (b *recordedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.n += int64(n)
	if room := b.keep - b.head.Len(); room > 0 {
		b.head.Write(p[:min(n, room)])
	}
	if err != nil {
		b.once.Do(func() { b.done(b, err) })
	}
	return n, err
}

func (b *recordedBody) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(func() { b.done(b, nil) })
	return err
}

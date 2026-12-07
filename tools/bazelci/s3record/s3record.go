// Package s3record records every request a job sends to S3, with its method and the bytes of
// its answer, where the request leaves the job, so a read that the job's own cache answered
// counts nothing in the cache's cost. bazel-remote's own log cannot give this: it
// logs a request as `S3 <method> <bucket> <key> <status>`, with no byte count
// (cache/s3proxy/s3proxy.go:150-156 at v2.6.4).
//
// It has two front ends over one record: Transport, an http.RoundTripper that the upload
// program's S3 client sends through, and the forward proxy (NewProxy, the command
// tools/bazelci/cmd/bazel-s3proxy) that bazel-remote's S3 client reaches S3 through. Each writes
// JSON lines (Record) into a file of a directory the job keeps in its results artifact, and the
// cost reading (bazel-replay costs) sums them.
//
// A record names the object's key and never the bucket, so a public artifact names no bucket. It
// holds no header value but the few that say what a write stored (its tags, its copy's source, its
// object's size), and of the query the parameters' names alone, so no credential and no signature
// reaches it.
package s3record

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

// Record is one request sent to S3 and its answer: one line of a record file.
type Record struct {
	// Time is when the request left the job.
	Time   time.Time `json:"time"`
	Method string    `json:"method"`
	// Key is the object's key, "" for a request on the bucket itself (a list).
	Key string `json:"key"`
	// Query is the names of the request's query parameters, sorted, with no value.
	Query []string `json:"query,omitempty"`
	// Status is the answer's HTTP status; 0 where no answer came, and Error says why.
	Status int `json:"status"`
	// RequestBytes and ResponseBytes are the bytes of the request's body and of the answer's
	// body, as they crossed the wire.
	RequestBytes  int64 `json:"request_bytes"`
	ResponseBytes int64 `json:"response_bytes"`
	// DecodedLength is the request's x-amz-decoded-content-length: the object's size where the
	// body is aws-chunked, as the AWS SDK sends a checksummed upload.
	DecodedLength *int64 `json:"decoded_length,omitempty"`
	// Tagging and TaggingDirective are the request's x-amz-tagging and x-amz-tagging-directive.
	Tagging          string `json:"tagging,omitempty"`
	TaggingDirective string `json:"tagging_directive,omitempty"`
	// CopySource is the key of the request's x-amz-copy-source, the bucket left out.
	CopySource string `json:"copy_source,omitempty"`
	// ErrorCode is the Code of an error answer's XML body.
	ErrorCode string `json:"error_code,omitempty"`
	Error     string `json:"error,omitempty"`
}

// ObjectSize is the size of the object a write's body holds: DecodedLength where the body is
// aws-chunked, else the body's bytes.
func (r Record) ObjectSize() int64 {
	if r.DecodedLength != nil {
		return *r.DecodedLength
	}
	return r.RequestBytes
}

// Class is a request's price class in S3's request pricing
// (https://aws.amazon.com/s3/pricing/, "Requests & data retrievals").
type Class int

const (
	// ClassPut is PUT, COPY, POST and LIST requests.
	ClassPut Class = iota
	// ClassGet is GET, HEAD and every other request.
	ClassGet
	// ClassFree is DELETE requests, which S3 does not charge.
	ClassFree
)

func (c Class) String() string {
	switch c {
	case ClassPut:
		return "PUT, COPY, POST and LIST"
	case ClassGet:
		return "GET and others"
	}
	return "DELETE (free)"
}

// listParams are the query parameters of a list of the bucket's objects or uploads.
var listParams = []string{"list-type", "prefix", "delimiter", "max-keys", "continuation-token", "start-after", "marker", "encoding-type", "fetch-owner", "uploads", "versions", "key-marker", "upload-id-marker", "version-id-marker"}

// Class is the request's price class. A GET of the bucket itself is a list where it has no query
// or a list's parameters, and a read of a bucket setting (?location, ?lifecycle) otherwise.
func (r Record) Class() Class {
	switch r.Method {
	case http.MethodDelete:
		return ClassFree
	case http.MethodPost:
		if slices.Contains(r.Query, "delete") {
			// DeleteObjects, a delete of many objects in one request.
			return ClassFree
		}
		return ClassPut
	case http.MethodPut:
		return ClassPut
	case http.MethodGet:
		if r.Key == "" && (len(r.Query) == 0 || slices.ContainsFunc(r.Query, func(q string) bool { return slices.Contains(listParams, q) })) {
			return ClassPut
		}
	}
	return ClassGet
}

// Billed says whether S3 bills the request: an answer of 2xx or 4xx, and no 5xx and no 3xx
// (https://docs.aws.amazon.com/AmazonS3/latest/userguide/ErrorCodeBilling.html). That page
// excepts some 4xx error codes from the bill too (ExpiredToken, for one); the cost reading prints
// each 4xx by its code, so a reader can take an excepted one out. A request that got no answer
// is not billed.
func (r Record) Billed() bool {
	return (r.Status >= 200 && r.Status < 300) || (r.Status >= 400 && r.Status < 500)
}

// FileSuffix ends each record file's name.
const FileSuffix = ".jsonl"

// Recorder appends Records to one record file, a line each, safe for concurrent use. Each line is
// written at once, so a job that is killed keeps every line before it.
type Recorder struct {
	mu   sync.Mutex
	file *os.File
	err  error
}

// Open makes dir where it is absent and opens dir/<name>.jsonl to append to, made where absent.
func Open(dir, name string) (*Recorder, error) {
	if name == "" || strings.ContainsAny(name, `/\`) {
		return nil, fmt.Errorf("record name %q: a file name is needed", name)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, name+FileSuffix), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	return &Recorder{file: f}, nil
}

// Add appends one record; the first failure to write is kept for Close.
func (r *Recorder) Add(rec Record) {
	line, err := json.Marshal(rec)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return
	}
	if err == nil {
		_, err = r.file.Write(append(line, '\n'))
	}
	r.err = err
}

// Close closes the file and answers the first failure to write it.
func (r *Recorder) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.file.Close(); r.err == nil {
		r.err = err
	}
	return r.err
}

// readFile reads one record file for ReadDir. A line it cannot read, a torn last line among them,
// is an error that names the file and the line.
func readFile(path string) ([]Record, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var records []Record
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for n := 1; sc.Scan(); n++ {
		dec := json.NewDecoder(bytes.NewReader(sc.Bytes()))
		dec.DisallowUnknownFields()
		var rec Record
		if err := dec.Decode(&rec); err != nil {
			return nil, fmt.Errorf("%s:%d: %w", path, n, err)
		}
		records = append(records, rec)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return records, nil
}

// ReadDir reads every record file directly in dir, in the order of their names, and answers how
// many it read; a directory with no record file answers none.
func ReadDir(dir string) (records []Record, files int, err error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, 0, err
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), FileSuffix) {
			continue
		}
		recs, err := readFile(filepath.Join(dir, e.Name()))
		if err != nil {
			return nil, files, err
		}
		records = append(records, recs...)
		files++
	}
	return records, files, nil
}

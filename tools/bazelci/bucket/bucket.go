// Package bucket is the Bazel remote cache's bucket as the upload job writes it and the daily
// comparison reads it: the layout of its objects, the interface the upload writes through, the
// tries around each call (retry.go), and Amazon S3's implementation of that interface (s3.go). The
// bucket's lifecycle rules, and the one reading of when they expire an object, are
// tools/bazelci/bytehours'. bucketfake is the stand-in every test of the upload runs against.
//
// # The layout
//
// The bucket holds two namespaces: the shared one, at the root, which every run but the drills'
// reads and writes, and the drills' own, under the prefix scratch/, which only dispatched runs of
// scratch/ branches read and write. Each holds, under its prefix:
//
//   - ac/<h2>/<hash>, where <h2> is the first two characters of <hash>: the action-cache entry of
//     the action digest <hash>, an ActionResult (actionresult.go), as bazel-remote's S3 proxy
//     names it in --storage_mode=uncompressed (objectKeyV1, cache/s3proxy/s3proxy.go at v2.6.4;
//     TestLayoutMatchesBazelRemoteFixture holds the names to the objects a real bazel-remote
//     wrote);
//   - cas/<h2>/<hash>: the blob whose SHA-256 is <hash>;
//   - index/v1/<input key>/<hash>/<run>-<attempt>-<invocation>-<shard>.json: one index row of an
//     executed test spawn (the input key execlog.InputKey computes, its action digest, the status,
//     the target and shard, the run, the attempt, the job, the invocation and the head commit),
//     which the daily comparison lists by input key;
//   - uploads/<run>-<attempt>: the marker the upload of a run's attempt writes last.
//
// Each object the upload writes carries the metadata legion-kind (pass, failure, blob, row or
// marker), legion-run and legion-attempt, which HeadObject reads back: with the object listing,
// which carries no metadata, that is the bucket's write log. A pass entry, the index row of a pass
// and each blob carry the tag legion-expire=yes, which the bucket's lifecycle rules match; a
// failure entry, the index row of a failure and a marker carry none, so no rule deletes them.
//
// # The writes
//
// A failure is written over any object (Put); a pass and a blob only where no object is (Create,
// S3's If-None-Match: *), so a pass never replaces a failure, in either order of the two writes. A
// blob a new pass entry names that the bucket already holds is copied onto itself
// (CopyOntoItself): the rules count days from an object's creation, and the copy is a new object.
// In the shared namespace the blob then expires no earlier than the entry (31 days against 30);
// under scratch/ both fall under the one 7-day rule, so a blob copied just before a midnight UTC
// can expire a day before an entry created just after it.
package bucket

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/sjawhar/legion/tools/bazelci/execlog"
)

// ErrNotExist is the answer for an object the bucket does not hold.
var ErrNotExist = errors.New("no such object")

// ErrExists is a conditional create's answer where the bucket holds an object of that name (S3's
// 412 to If-None-Match: *).
var ErrExists = errors.New("the object exists")

// Kind is what an object is, the metadata legion-kind of each object the upload writes.
type Kind string

// The kinds of object the upload writes.
const (
	KindPass    Kind = "pass"
	KindFailure Kind = "failure"
	KindBlob    Kind = "blob"
	KindRow     Kind = "row"
	KindMarker  Kind = "marker"
)

// The metadata keys of each object the upload writes.
const (
	MetaKind    = "legion-kind"
	MetaRun     = "legion-run"
	MetaAttempt = "legion-attempt"
)

// ExpireTag is the tag key the bucket's lifecycle rules match, with the value "yes"
// (bytehours/lifecycle.json).
const ExpireTag = "legion-expire"

// Meta is what a write sets beside an object's bytes.
type Meta struct {
	Kind    Kind
	Run     int64
	Attempt int
	// Expire tags the object legion-expire=yes, so a lifecycle rule deletes it.
	Expire bool
}

// Metadata is the object's user metadata.
func (m Meta) Metadata() map[string]string {
	return map[string]string{MetaKind: string(m.Kind), MetaRun: strconv.FormatInt(m.Run, 10), MetaAttempt: strconv.Itoa(m.Attempt)}
}

// Tagging is the object's tags in the form of S3's x-amz-tagging header, empty for none.
func (m Meta) Tagging() string {
	if !m.Expire {
		return ""
	}
	return ExpireTag + "=yes"
}

// Attrs is what the bucket says of one object.
type Attrs struct {
	Name string
	Size int64
	// Modified is when the object was written (S3's Last-Modified, to the second).
	Modified    time.Time
	ContentType string
	// Metadata is the object's user metadata; a listing carries none.
	Metadata map[string]string
}

// Body opens the bytes of a write; a write calls it once for each try. The client seeks in it:
// over plain HTTP, as to a stand-in, it hashes the bytes into its signature before it sends them.
type Body func() (io.ReadSeekCloser, error)

// Bytes is a Body of b.
func Bytes(b []byte) Body {
	return func() (io.ReadSeekCloser, error) { return nopCloser{bytes.NewReader(b)}, nil }
}

type nopCloser struct{ io.ReadSeeker }

func (nopCloser) Close() error { return nil }

// File is a Body of the file at path.
func File(path string) Body {
	return func() (io.ReadSeekCloser, error) { return os.Open(path) }
}

// Bucket is the bucket's calls that the upload and the daily comparison make. Each is one try:
// WithRetry adds the tries.
type Bucket interface {
	// Attrs answers the object's attributes, or ErrNotExist.
	Attrs(ctx context.Context, name string) (Attrs, error)
	// Read answers the object's bytes, or ErrNotExist.
	Read(ctx context.Context, name string) ([]byte, error)
	// List answers the attributes of every object whose name starts with prefix, by name.
	List(ctx context.Context, prefix string) ([]Attrs, error)
	// Put writes the object over any object of its name.
	Put(ctx context.Context, name string, body Body, meta Meta) error
	// Create writes the object only where the bucket holds none of its name, and answers
	// ErrExists where it does.
	Create(ctx context.Context, name string, body Body, meta Meta) error
	// CopyOntoItself copies the object a names onto itself, with a's content type and metadata
	// (the object's own, as Attrs read them) and its own tags, so the lifecycle rules count its
	// days from the copy; it answers ErrNotExist where the object is gone.
	CopyOntoItself(ctx context.Context, a Attrs) error
}

// HTTPError is an answer of the bucket with a status other than the ones ErrNotExist and
// ErrExists stand for.
type HTTPError struct {
	Code int
	Err  error
}

func (e *HTTPError) Error() string { return fmt.Sprintf("HTTP %d: %v", e.Code, e.Err) }

func (e *HTTPError) Unwrap() error { return e.Err }

// Namespace is one of the bucket's two namespaces, by the prefix of its names.
type Namespace string

// The bucket's two namespaces.
const (
	// Shared is the namespace of every run but the drills'.
	Shared Namespace = ""
	// Scratch is the drills' namespace, which only dispatched runs of scratch/ branches write.
	Scratch Namespace = "scratch/"
)

// String names the namespace for a log.
func (n Namespace) String() string {
	if n == Shared {
		return "shared"
	}
	return string(n)
}

// shard is the directory level bazel-remote's S3 proxy puts a hash under: its first two
// characters.
func shard(hash string) string { return hash[:min(2, len(hash))] }

// AC is the name of the action-cache entry of the action digest hash.
func (n Namespace) AC(hash string) string { return string(n) + "ac/" + shard(hash) + "/" + hash }

// CAS is the name of the blob whose SHA-256 is hash.
func (n Namespace) CAS(hash string) string { return string(n) + "cas/" + shard(hash) + "/" + hash }

// IndexKey is the prefix of every index row of the input key.
func (n Namespace) IndexKey(inputKey string) string { return string(n) + "index/v1/" + inputKey + "/" }

// IndexRow is the name of the index row of one executed test spawn: its input key, its action
// digest, the GitHub run and attempt, the Bazel invocation id and Bazel's shard number.
func (n Namespace) IndexRow(inputKey, hash string, run int64, attempt int, invocation string, shard int32) string {
	return fmt.Sprintf("%s%s/%d-%d-%s-%d.json", n.IndexKey(inputKey), hash, run, attempt, invocation, shard)
}

// IndexDigest is the action digest the name of an index row of the input key holds, and false
// where the name holds none that is a lower-case hex SHA-256, so a digest read from a listing of
// the index names an entry (AC) and no other object.
func (n Namespace) IndexDigest(inputKey, name string) (string, bool) {
	rest, ok := strings.CutPrefix(name, n.IndexKey(inputKey))
	if !ok {
		return "", false
	}
	digest, _, ok := strings.Cut(rest, "/")
	return digest, ok && execlog.IsSHA256Hex(digest)
}

// Marker is the name of the marker the upload of a run's attempt writes last.
func (n Namespace) Marker(run int64, attempt int) string {
	return fmt.Sprintf("%suploads/%d-%d", string(n), run, attempt)
}

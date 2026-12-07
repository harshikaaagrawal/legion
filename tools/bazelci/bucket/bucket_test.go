package bucket_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"

	"github.com/sjawhar/legion/tools/bazelci/bucket"
	"github.com/sjawhar/legion/tools/bazelci/bucket/bucketfake"
	"github.com/sjawhar/legion/tools/bazelci/execlog"
)

// The stand-in's bucket, region and credentials: no bucket or account of any deployment.
const (
	testBucket       = "legion-cache-test"
	testRegion       = "us-east-1"
	testAccessKey    = "AKIDEXAMPLE"
	testSecretKey    = "not-a-secret"
	testSessionToken = "session-token-example"
)

func testCredentials() aws.CredentialsProvider {
	return aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: testAccessKey, SecretAccessKey: testSecretKey, SessionToken: testSessionToken}, nil
	})
}

// startBucket serves a stand-in and answers it with the S3 client that reaches it, as the upload's
// own client does in the upload's tests.
func startBucket(t *testing.T) (*bucketfake.Server, *bucket.S3) {
	t.Helper()
	fake := bucketfake.New(testBucket)
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)
	return fake, bucket.NewS3(bucket.S3Options{Bucket: testBucket, Region: testRegion, Endpoint: srv.URL, Credentials: testCredentials(), HTTPClient: srv.Client()})
}

// rawClient is an S3 client of the stand-in that the bucket package does not wrap, for a request
// the package never sends.
func rawClient(t *testing.T, fake *bucketfake.Server) *s3.Client {
	t.Helper()
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)
	return s3.New(s3.Options{
		Region: testRegion, BaseEndpoint: aws.String(srv.URL), UsePathStyle: true, Credentials: testCredentials(),
		HTTPClient: srv.Client(), Retryer: aws.NopRetryer{},
	})
}

// TestLayoutMatchesBazelRemoteFixture holds the names of the layout to the objects a real
// bazel-remote --storage_mode=uncompressed wrote for one build (testdata/bazel-remote-bucket),
// under the names its S3 proxy gives them: the fixture went through its HTTP proxy, which writes
// <kind>/<hash>, and its S3 proxy writes the same object at <kind>/<first two characters of
// hash>/<hash> (objectKeyV1, cache/s3proxy/s3proxy.go at v2.6.4), under its prefix for scratch/.
// Each ac/ object is an action-cache entry the reader reads, each cas/ object a blob whose SHA-256
// is its name, and each blob an entry names is among them.
func TestLayoutMatchesBazelRemoteFixture(t *testing.T) {
	dir := filepath.Join("..", "testdata", "bazel-remote-bucket")
	data, err := os.ReadFile(filepath.Join(dir, "objects.json"))
	if err != nil {
		t.Fatal(err)
	}
	var objects []struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal(data, &objects); err != nil {
		t.Fatal(err)
	}
	cas := map[string]bool{}
	entries := map[string]*bucket.ActionResult{}
	for _, o := range objects {
		body, err := os.ReadFile(filepath.Join(dir, "objects", filepath.FromSlash(o.Name)))
		if err != nil {
			t.Fatal(err)
		}
		kind, hash, ok := strings.Cut(o.Name, "/")
		if !ok {
			t.Fatalf("object %s has no kind/hash name", o.Name)
		}
		s3Name := kind + "/" + hash[:2] + "/" + hash
		switch kind {
		case "cas":
			if got := bucket.Shared.CAS(hash); got != s3Name {
				t.Errorf("Shared.CAS(%s) = %s, and bazel-remote's S3 proxy names it %s", hash, got, s3Name)
			}
			if got := bucket.Scratch.CAS(hash); got != "scratch/"+s3Name {
				t.Errorf("Scratch.CAS(%s) = %s, want scratch/%s", hash, got, s3Name)
			}
			sum := sha256.Sum256(body)
			if hex.EncodeToString(sum[:]) != hash {
				t.Errorf("blob %s holds bytes whose SHA-256 is %x", o.Name, sum)
			}
			cas[hash] = true
		case "ac":
			if got := bucket.Shared.AC(hash); got != s3Name {
				t.Errorf("Shared.AC(%s) = %s, and bazel-remote's S3 proxy names it %s", hash, got, s3Name)
			}
			if got := bucket.Scratch.AC(hash); got != "scratch/"+s3Name {
				t.Errorf("Scratch.AC(%s) = %s, want scratch/%s", hash, got, s3Name)
			}
			a, err := bucket.ParseActionResult(body)
			if err != nil {
				t.Fatalf("entry %s: %v", o.Name, err)
			}
			entries[o.Name] = a
		default:
			t.Errorf("object %s is neither ac/ nor cas/", o.Name)
		}
	}
	if len(entries) == 0 || len(cas) == 0 {
		t.Fatalf("the fixture holds %d entries and %d blobs", len(entries), len(cas))
	}
	for name, a := range entries {
		var named []bucket.Digest
		for _, f := range a.Files {
			named = append(named, f.Digest)
		}
		for _, d := range a.Directories {
			named = append(named, d.TreeDigest)
		}
		for _, d := range []*bucket.Digest{a.StdoutDigest, a.StderrDigest} {
			if d != nil {
				named = append(named, *d)
			}
		}
		for _, d := range named {
			if d.Hash != execlog.EmptySHA256 && !cas[d.Hash] {
				t.Errorf("entry %s names the blob %s, which bazel-remote did not write", name, d.Hash)
			}
		}
	}
}

// expireTags are the tags of an object the lifecycle rules delete.
var expireTags = map[string]string{bucket.ExpireTag: "yes"}

// TestConditionalCreateRefusesAPassOverAFailure is the write rule through the S3 client: a
// failure written over an entry stays when a pass is then created for the same digest, and the
// create answers ErrExists (S3's 412 to If-None-Match: *) and writes nothing. The pass carries the
// expire tag and the failure, which replaced it, none.
func TestConditionalCreateRefusesAPassOverAFailure(t *testing.T) {
	ctx := context.Background()
	fake, b := startBucket(t)
	name := bucket.Shared.AC(strings.Repeat("ab", 32))
	pass := []byte("a pass entry")
	failure := bucket.FailureEntry(1)

	if err := b.Create(ctx, name, bucket.Bytes(pass), bucket.Meta{Kind: bucket.KindPass, Run: 1, Attempt: 1, Expire: true}); err != nil {
		t.Fatalf("create of the first pass: %v", err)
	}
	if first, _ := fake.Object(name); !maps.Equal(first.Tags, expireTags) {
		t.Errorf("the pass carries the tags %v, want %v", first.Tags, expireTags)
	}
	if err := b.Put(ctx, name, bucket.Bytes(failure), bucket.Meta{Kind: bucket.KindFailure, Run: 2, Attempt: 2}); err != nil {
		t.Fatalf("the failure over the pass: %v", err)
	}
	before, ok := fake.Object(name)
	if !ok || !bytes.Equal(before.Data, failure) {
		t.Fatalf("after the failure the entry holds %q, want the failure entry", before.Data)
	}
	err := b.Create(ctx, name, bucket.Bytes(pass), bucket.Meta{Kind: bucket.KindPass, Run: 3, Attempt: 1, Expire: true})
	if !errors.Is(err, bucket.ErrExists) {
		t.Fatalf("the create of a pass over the failure answered %v, want ErrExists", err)
	}
	after, _ := fake.Object(name)
	if !bytes.Equal(after.Data, failure) || after.Seq != before.Seq {
		t.Errorf("the pass changed the entry: %q at write %d, was the failure at %d", after.Data, after.Seq, before.Seq)
	}
	if after.Metadata[bucket.MetaKind] != string(bucket.KindFailure) || len(after.Tags) != 0 {
		t.Errorf("the entry's metadata %v and tags %v, want a failure's with no tag", after.Metadata, after.Tags)
	}
	a, err := bucket.ParseActionResult(after.Data)
	if err != nil || a.ExitCode != 1 || len(a.Paths()) != 0 {
		t.Errorf("the failure entry reads as %+v (%v), want exit code 1 and no output", a, err)
	}
}

// Attrs reads back what a write set (HeadObject): the size, the content type and the metadata
// that are the bucket's write log; a listing names each object with its size.
func TestAttrsReadTheWritesMetadata(t *testing.T) {
	ctx := context.Background()
	_, b := startBucket(t)
	name := bucket.Shared.CAS(strings.Repeat("cd", 32))
	data := []byte("a blob's bytes")
	if err := b.Create(ctx, name, bucket.Bytes(data), bucket.Meta{Kind: bucket.KindBlob, Run: 41, Attempt: 1, Expire: true}); err != nil {
		t.Fatal(err)
	}
	a, err := b.Attrs(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{bucket.MetaKind: "blob", bucket.MetaRun: "41", bucket.MetaAttempt: "1"}
	if a.Name != name || a.Size != int64(len(data)) || a.ContentType != "application/octet-stream" || !maps.Equal(a.Metadata, want) || a.Modified.IsZero() {
		t.Errorf("Attrs = %+v, want %s of %d bytes, application/octet-stream, metadata %v and a time", a, name, len(data), want)
	}
	got, err := b.Read(ctx, name)
	if err != nil || !bytes.Equal(got, data) {
		t.Errorf("Read = %q (%v), want %q", got, err, data)
	}
	list, err := b.List(ctx, "cas/")
	if err != nil || len(list) != 1 || list[0].Name != name || list[0].Size != int64(len(data)) {
		t.Errorf("List = %+v (%v), want %s of %d bytes", list, err, name, len(data))
	}
}

// A blob copied onto itself (CopyOntoItself) is a new object to the lifecycle rules, created now,
// with its bytes, its own content type and metadata and its tags; S3 refuses a copy of an object
// onto itself that changes nothing, which is why the copy replaces the metadata with its own.
func TestCopyOntoItselfKeepsTagsAndMetadata(t *testing.T) {
	ctx := context.Background()
	fake, b := startBucket(t)
	name := bucket.Shared.CAS(strings.Repeat("ef", 32))
	data := []byte("an old blob")
	metadata := bucket.Meta{Kind: bucket.KindBlob, Run: 7, Attempt: 1}.Metadata()
	old := time.Now().Add(-20 * 24 * time.Hour).UTC().Truncate(time.Second)
	seq := fake.Put(name, data, metadata, expireTags, old)

	_, err := rawClient(t, fake).CopyObject(ctx, &s3.CopyObjectInput{Bucket: aws.String(testBucket), Key: aws.String(name), CopySource: aws.String(testBucket + "/" + name)})
	var api smithy.APIError
	if !errors.As(err, &api) || api.ErrorCode() != "InvalidRequest" {
		t.Errorf("a copy onto itself that changes nothing answered %v, want S3's InvalidRequest", err)
	}
	if o, _ := fake.Object(name); o.Seq != seq || !o.Created.Equal(old) {
		t.Errorf("the refused copy wrote the object: write %d created %s, was %d at %s", o.Seq, o.Created, seq, old)
	}

	a, err := b.Attrs(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.CopyOntoItself(ctx, a); err != nil {
		t.Fatalf("CopyOntoItself: %v", err)
	}
	o, _ := fake.Object(name)
	if o.Seq == seq || !o.Created.After(old.Add(19*24*time.Hour)) {
		t.Errorf("the copy left the object at write %d created %s, want a new write created now", o.Seq, o.Created)
	}
	if !bytes.Equal(o.Data, data) || !maps.Equal(o.Metadata, metadata) || !maps.Equal(o.Tags, expireTags) || o.ContentType != "application/octet-stream" {
		t.Errorf("the copy holds %q, metadata %v, tags %v and type %q, want the blob's own", o.Data, o.Metadata, o.Tags, o.ContentType)
	}
	if w := fake.Writes(); len(w) != 1 || w[0].Op != "copy" || w[0].Name != name || w[0].Kind != bucket.KindBlob {
		t.Errorf("the write log is %+v, want the one copy of %s", w, name)
	}
}

// Each call answers ErrNotExist for a key the bucket does not hold: a read (S3's NoSuchKey), an
// attributes read (a HEAD's bare 404) and a copy onto itself (NoSuchKey of the copy's source).
func TestAMissingKeyIsErrNotExist(t *testing.T) {
	ctx := context.Background()
	_, b := startBucket(t)
	name := bucket.Shared.AC(strings.Repeat("01", 32))
	if _, err := b.Read(ctx, name); !errors.Is(err, bucket.ErrNotExist) {
		t.Errorf("Read of a missing key answered %v", err)
	}
	if _, err := b.Attrs(ctx, name); !errors.Is(err, bucket.ErrNotExist) {
		t.Errorf("Attrs of a missing key answered %v", err)
	}
	if err := b.CopyOntoItself(ctx, bucket.Attrs{Name: name, ContentType: "application/octet-stream"}); !errors.Is(err, bucket.ErrNotExist) {
		t.Errorf("CopyOntoItself of a missing key answered %v", err)
	}
}

// A list reads each page S3 gives (1,000 keys a page) and nothing outside its prefix.
func TestListReadsEveryPage(t *testing.T) {
	fake, b := startBucket(t)
	prefix := bucket.Shared.IndexKey(strings.Repeat("9", 64))
	var want []string
	for i := range 1001 {
		name := fmt.Sprintf("%sd/%04d.json", prefix, i)
		fake.Put(name, []byte("{}"), nil, nil, time.Time{})
		want = append(want, name)
	}
	fake.Put(bucket.Shared.IndexKey(strings.Repeat("8", 64))+"d/0.json", []byte("{}"), nil, nil, time.Time{})
	list, err := b.List(context.Background(), prefix)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, a := range list {
		got = append(got, a.Name)
	}
	if !slices.Equal(got, want) {
		t.Errorf("List gave %d names, want the %d under %s", len(got), len(want), prefix)
	}
	if lists := len(fake.Requests()); lists != 2 {
		t.Errorf("the list took %d requests, want 2 pages", lists)
	}
}

// The client signs each request with the credentials aws-actions/configure-aws-credentials leaves
// in the environment, its session token among them, and refuses to start without them, and
// without a session token: keys with no token are long-lived, and a job gets a role's session.
func TestEnvironmentCredentialsSignEachRequest(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")
	t.Setenv("AWS_SESSION_TOKEN", "")
	if _, err := bucket.EnvironmentCredentials(); err == nil || !strings.Contains(err.Error(), "AWS_ACCESS_KEY_ID") {
		t.Errorf("EnvironmentCredentials with none set answered %v, want a refusal that names AWS_ACCESS_KEY_ID", err)
	}
	t.Setenv("AWS_ACCESS_KEY_ID", testAccessKey)
	t.Setenv("AWS_SECRET_ACCESS_KEY", testSecretKey)
	if _, err := bucket.EnvironmentCredentials(); err == nil || !strings.Contains(err.Error(), "AWS_SESSION_TOKEN") {
		t.Errorf("EnvironmentCredentials with keys and no session token answered %v, want a refusal that names AWS_SESSION_TOKEN", err)
	}
	t.Setenv("AWS_SESSION_TOKEN", testSessionToken)
	creds, err := bucket.EnvironmentCredentials()
	if err != nil {
		t.Fatal(err)
	}
	fake := bucketfake.New(testBucket)
	var signed []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		signed = append(signed, r.Header.Get("Authorization")+" token="+r.Header.Get("X-Amz-Security-Token"))
		fake.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	b := bucket.NewS3(bucket.S3Options{Bucket: testBucket, Region: testRegion, Endpoint: srv.URL, Credentials: creds, HTTPClient: srv.Client()})
	if err := b.Put(context.Background(), bucket.Shared.Marker(1, 1), bucket.Bytes([]byte("{}\n")), bucket.Meta{Kind: bucket.KindMarker, Run: 1, Attempt: 1}); err != nil {
		t.Fatal(err)
	}
	scope := "Credential=" + testAccessKey + "/" + time.Now().UTC().Format("20060102") + "/" + testRegion + "/s3/aws4_request"
	if len(signed) != 1 || !strings.HasPrefix(signed[0], "AWS4-HMAC-SHA256 ") || !strings.Contains(signed[0], scope) || !strings.HasSuffix(signed[0], " token="+testSessionToken) {
		t.Errorf("the requests carried %q, want a SigV4 signature of %s and the session token", signed, scope)
	}
}

// S3 answers a request whose body stopped arriving for a while with 400 and the code
// RequestTimeout (https://docs.aws.amazon.com/AmazonS3/latest/API/ErrorResponses.html). Another try
// can succeed, so the write is tried again within the caller's deadline and succeeds; another
// 400, InvalidArgument, ends the write at once.
func TestARequestTimeoutIsTriedAgain(t *testing.T) {
	fake := bucketfake.New(testBucket)
	var puts []string
	answer := func(code string) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut {
				puts = append(puts, r.URL.Path)
				if len(puts) == 1 {
					_, _ = io.Copy(io.Discard, r.Body)
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusBadRequest)
					_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?>`+"\n"+`<Error><Code>%s</Code><Message>the answer of the case's first write</Message><RequestId>CASE</RequestId></Error>`, code)
					return
				}
			}
			fake.ServeHTTP(w, r)
		})
	}
	retry := bucket.Retry{Initial: 10 * time.Millisecond, Max: 10 * time.Millisecond, TryTimeout: 10 * time.Second}
	name := bucket.Shared.AC(strings.Repeat("12", 32))

	srv := httptest.NewServer(answer("RequestTimeout"))
	t.Cleanup(srv.Close)
	b := bucket.WithRetry(bucket.NewS3(bucket.S3Options{Bucket: testBucket, Region: testRegion, Endpoint: srv.URL, Credentials: testCredentials(), HTTPClient: srv.Client()}), retry)
	if err := b.Put(context.Background(), name, bucket.Bytes(bucket.FailureEntry(1)), bucket.Meta{Kind: bucket.KindFailure, Run: 1, Attempt: 1}); err != nil {
		t.Fatalf("the write after a RequestTimeout answered %v, want a second try that succeeds", err)
	}
	if _, ok := fake.Object(name); !ok || len(puts) != 2 {
		t.Errorf("the write took %d tries and the stand-in holds the object: %v, want 2 tries and the object", len(puts), ok)
	}

	puts = nil
	other := httptest.NewServer(answer("InvalidArgument"))
	t.Cleanup(other.Close)
	b = bucket.WithRetry(bucket.NewS3(bucket.S3Options{Bucket: testBucket, Region: testRegion, Endpoint: other.URL, Credentials: testCredentials(), HTTPClient: other.Client()}), retry)
	var status *bucket.HTTPError
	if err := b.Put(context.Background(), name, bucket.Bytes(bucket.FailureEntry(1)), bucket.Meta{Kind: bucket.KindFailure, Run: 1, Attempt: 1}); !errors.As(err, &status) || status.Code != http.StatusBadRequest || len(puts) != 1 {
		t.Errorf("a write answered 400 InvalidArgument returned %v after %d tries, want that answer after one", err, len(puts))
	}
}

// slowBucket is a bucket whose writes take wait to answer, or answer the try's end where that
// comes first; it counts the tries.
type slowBucket struct {
	bucket.Bucket
	wait  time.Duration
	tries int
}

func (s *slowBucket) Put(ctx context.Context, _ string, _ bucket.Body, _ bucket.Meta) error {
	s.tries++
	select {
	case <-time.After(s.wait):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// A write's try waits its time limit plus its bytes at the slowest rate a write may go, so a large
// blob that is only slow is not cut and started again: here a write of 2,000 bytes at 1,000 bytes a
// second gets 2 s more than the 100 ms a try with no bytes gets, and its first try, of 300 ms, is
// answered, where a write of no bytes is cut at 100 ms each try until its deadline.
func TestATrysTimeLimitGrowsWithTheWritesBytes(t *testing.T) {
	retry := bucket.Retry{Initial: 10 * time.Millisecond, Max: 10 * time.Millisecond, TryTimeout: 100 * time.Millisecond, Rate: 1000}
	slow := &slowBucket{wait: 300 * time.Millisecond}
	b := bucket.WithRetry(slow, retry)
	if err := b.Put(context.Background(), "cas/ab/large", bucket.Bytes(make([]byte, 2000)), bucket.Meta{}); err != nil || slow.tries != 1 {
		t.Errorf("a write of 2,000 bytes answered %v after %d tries, want success on its first", err, slow.tries)
	}
	slow.tries = 0
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := b.Put(ctx, "ac/ab/small", bucket.Bytes(nil), bucket.Meta{}); err == nil || slow.tries < 2 {
		t.Errorf("a write of no bytes answered %v after %d tries, want each try cut at 100 ms until the deadline", err, slow.tries)
	}
}

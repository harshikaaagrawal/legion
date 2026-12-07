package s3record_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/sjawhar/legion/tools/bazelci/s3record"
)

// The test's endpoint and bucket: no deployment's.
const (
	endpoint = "s3.us-east-1.amazonaws.com"
	bucket   = "example-bucket"
)

// served is one request the upstream answered, as its own log holds it: the expected record.
type served struct {
	method, host, path string
	tls                bool
	requestBytes       int64
	responseBytes      int64
	header             http.Header
}

// upstream is an HTTPS stand-in of S3 that logs each request it answers and the bytes it wrote.
type upstream struct {
	srv      *httptest.Server
	handlers sync.WaitGroup
	mu       sync.Mutex
	log      []served
}

// blobBytes is larger than any head of a body a record keeps, so the count is of the whole body.
const blobBytes = 100 << 10

func newUpstream(t *testing.T) *upstream {
	t.Helper()
	u := &upstream{}
	u.srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.handlers.Add(1)
		defer u.handlers.Done()
		n, _ := io.Copy(io.Discard, r.Body)
		cw := &countingWriter{ResponseWriter: w}
		answer(cw, r)
		u.mu.Lock()
		u.log = append(u.log, served{method: r.Method, host: r.Host, path: r.URL.RequestURI(), tls: r.TLS != nil, requestBytes: n, responseBytes: cw.n, header: r.Header.Clone()})
		u.mu.Unlock()
	}))
	t.Cleanup(u.srv.Close)
	return u
}

func (u *upstream) served() []served {
	// A client can finish reading its response before the handler appends the log entry.
	u.handlers.Wait()
	u.mu.Lock()
	defer u.mu.Unlock()
	return slices.Clone(u.log)
}

// answer answers as S3 does for the keys the tests read and write.
func answer(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Path
	switch {
	case r.Method == http.MethodDelete:
		w.WriteHeader(http.StatusNoContent)
	case r.Header.Get("X-Amz-Copy-Source") != "":
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><CopyObjectResult><LastModified>2026-12-01T00:00:00.000Z</LastModified><ETag>"e"</ETag></CopyObjectResult>`)
	case r.Method == http.MethodPut && r.Header.Get("If-None-Match") == "*":
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusPreconditionFailed)
		fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>PreconditionFailed</Code><Message>At least one of the pre-conditions you specified did not hold</Message><Condition>If-None-Match</Condition></Error>`)
	case r.Method == http.MethodPut:
		w.Header().Set("ETag", `"e"`)
	case strings.HasSuffix(key, "/missing"):
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusNotFound)
		if r.Method != http.MethodHead {
			fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>`)
		}
	case r.URL.Query().Has("list-type"):
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><KeyCount>0</KeyCount></ListBucketResult>`)
	default:
		w.Header().Set("Content-Length", fmt.Sprint(blobBytes))
		if r.Method != http.MethodHead {
			_, _ = w.Write(bytes.Repeat([]byte{'b'}, blobBytes))
		}
	}
}

type countingWriter struct {
	http.ResponseWriter
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.ResponseWriter.Write(p)
	c.n += int64(n)
	return n, err
}

// redirecting is a transport that reaches the upstream whatever host a request names, and takes
// its certificate for that host: the S3 endpoint the requests name stands for the upstream.
func (u *upstream) redirecting() *http.Transport {
	pool := x509.NewCertPool()
	pool.AddCert(u.srv.Certificate())
	addr := u.srv.Listener.Addr().String()
	return &http.Transport{
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, addr)
		},
		// httptest's certificate names example.com.
		TLSClientConfig:    &tls.Config{RootCAs: pool, ServerName: "example.com"},
		DisableCompression: true,
	}
}

// do sends a request and reads its answer to the end.
func do(t *testing.T, c *http.Client, method, rawURL string, body []byte, header map[string]string) *http.Response {
	t.Helper()
	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, rawURL, r)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := c.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, rawURL, err)
	}
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		t.Fatal(err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatal(err)
	}
	return resp
}

func openRecorder(t *testing.T, name string) (*s3record.Recorder, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "s3-requests")
	rec, err := s3record.Open(dir, name)
	if err != nil {
		t.Fatal(err)
	}
	return rec, dir
}

func readRecords(t *testing.T, rec *s3record.Recorder, dir string) []s3record.Record {
	t.Helper()
	if err := rec.Close(); err != nil {
		t.Fatal(err)
	}
	records, files, err := s3record.ReadDir(dir)
	if err != nil || files != 1 {
		t.Fatalf("%d record files: %v", files, err)
	}
	return records
}

// requireSameRequests holds the record to the upstream's own log, request by request: the same
// method, the same bytes each way, and the same order.
func requireSameRequests(t *testing.T, records []s3record.Record, log []served) {
	t.Helper()
	if len(records) != len(log) {
		t.Fatalf("%d records, and the upstream answered %d requests: %+v", len(records), len(log), records)
	}
	for i, s := range log {
		r := records[i]
		if r.Method != s.method || r.ResponseBytes != s.responseBytes || r.RequestBytes != s.requestBytes {
			t.Errorf("record %d: %s, %d bytes sent and %d answered; the upstream logged %s %s, %d and %d",
				i, r.Method, r.RequestBytes, r.ResponseBytes, s.method, s.path, s.requestBytes, s.responseBytes)
		}
	}
}

// sequence is the requests a job's S3 client sends: a blob read whole and its HEAD, a lookup that
// misses, a conditional create refused, a write with its tag, a copy onto itself, a list and a
// delete. base is the bucket's address, path-style or virtual-hosted.
func sequence(t *testing.T, c *http.Client, base string) {
	t.Helper()
	do(t, c, http.MethodGet, base+"/cas/aa/blob", nil, nil)
	do(t, c, http.MethodHead, base+"/cas/aa/blob", nil, nil)
	do(t, c, http.MethodGet, base+"/ac/aa/missing", nil, nil)
	do(t, c, http.MethodHead, base+"/ac/aa/missing", nil, nil)
	do(t, c, http.MethodPut, base+"/ac/aa/entry?x-id=PutObject", []byte("action result"), map[string]string{"If-None-Match": "*", "X-Amz-Tagging": "legion-expire=yes"})
	do(t, c, http.MethodPut, base+"/cas/aa/new?x-id=PutObject", bytes.Repeat([]byte{'n'}, 3000), map[string]string{"X-Amz-Tagging": "legion-expire=yes"})
	do(t, c, http.MethodPut, base+"/cas/aa/blob?x-id=CopyObject", nil, map[string]string{"X-Amz-Copy-Source": "/" + bucket + "/cas/aa/blob", "X-Amz-Metadata-Directive": "REPLACE"})
	do(t, c, http.MethodGet, base+"?list-type=2&prefix=index%2F", nil, nil)
	do(t, c, http.MethodDelete, base+"/scratch/ac/aa/entry?x-id=DeleteObject", nil, nil)
}

// requireSequenceFacts holds what each record of sequence says besides its method and bytes.
func requireSequenceFacts(t *testing.T, records []s3record.Record) {
	t.Helper()
	want := []struct {
		key, errorCode, tagging, copySource string
		status                              int
		query                               []string
		class                               s3record.Class
	}{
		{key: "cas/aa/blob", status: 200, class: s3record.ClassGet},
		{key: "cas/aa/blob", status: 200, class: s3record.ClassGet},
		{key: "ac/aa/missing", status: 404, errorCode: "NoSuchKey", class: s3record.ClassGet},
		{key: "ac/aa/missing", status: 404, class: s3record.ClassGet},
		{key: "ac/aa/entry", status: 412, errorCode: "PreconditionFailed", tagging: "legion-expire=yes", query: []string{"x-id"}, class: s3record.ClassPut},
		{key: "cas/aa/new", status: 200, tagging: "legion-expire=yes", query: []string{"x-id"}, class: s3record.ClassPut},
		{key: "cas/aa/blob", status: 200, copySource: "cas/aa/blob", query: []string{"x-id"}, class: s3record.ClassPut},
		{key: "", status: 200, query: []string{"list-type", "prefix"}, class: s3record.ClassPut},
		{key: "scratch/ac/aa/entry", status: 204, query: []string{"x-id"}, class: s3record.ClassFree},
	}
	if len(records) != len(want) {
		t.Fatalf("%d records, want %d", len(records), len(want))
	}
	for i, w := range want {
		r := records[i]
		if r.Key != w.key || r.Status != w.status || r.ErrorCode != w.errorCode || r.Tagging != w.tagging || r.CopySource != w.copySource || !slices.Equal(r.Query, w.query) || r.Class() != w.class || !r.Billed() || r.Time.IsZero() || r.Error != "" {
			t.Errorf("record %d: %+v (class %v, billed %v), want %+v", i, r, r.Class(), r.Billed(), w)
		}
	}
	for _, r := range records {
		if strings.Contains(fmt.Sprint(r), bucket) {
			t.Errorf("record %+v names the bucket", r)
		}
	}
}

func TestTheTransportRecordsWhatTheUpstreamServed(t *testing.T) {
	u := newUpstream(t)
	rec, dir := openRecorder(t, "bazel-cache")
	c := &http.Client{Transport: s3record.Transport(u.redirecting(), rec)}
	// Virtual-hosted, as the AWS SDK addresses a bucket on AWS's endpoint.
	sequence(t, c, "https://"+bucket+"."+endpoint)
	records := readRecords(t, rec, dir)
	requireSameRequests(t, records, u.served())
	requireSequenceFacts(t, records)
}

func TestTheTransportReadsAPathStyleBucket(t *testing.T) {
	// The upload's tests reach their stand-in at a loopback address, path-style.
	u := newUpstream(t)
	rec, dir := openRecorder(t, "bazel-cache")
	c := &http.Client{Transport: s3record.Transport(u.srv.Client().Transport, rec)}
	sequence(t, c, u.srv.URL+"/"+bucket)
	records := readRecords(t, rec, dir)
	requireSameRequests(t, records, u.served())
	requireSequenceFacts(t, records)
}

func TestTheTransportRecordsTheObjectSizeOfAChunkedUpload(t *testing.T) {
	// The AWS SDK sends a checksummed upload as aws-chunked: its body holds chunk headers and a
	// trailer beside the object's bytes, which x-amz-decoded-content-length gives.
	u := newUpstream(t)
	rec, dir := openRecorder(t, "bazel-cache")
	c := &http.Client{Transport: s3record.Transport(u.redirecting(), rec)}
	body := "5;chunk-signature=x\r\nhello\r\n0;chunk-signature=y\r\nx-amz-checksum-crc32:AAAAAA==\r\n\r\n"
	do(t, c, http.MethodPut, "https://"+bucket+"."+endpoint+"/cas/aa/hello?x-id=PutObject", []byte(body), map[string]string{"X-Amz-Decoded-Content-Length": "5", "Content-Encoding": "aws-chunked"})
	records := readRecords(t, rec, dir)
	requireSameRequests(t, records, u.served())
	if r := records[0]; r.DecodedLength == nil || *r.DecodedLength != 5 || r.ObjectSize() != 5 || r.RequestBytes != int64(len(body)) {
		t.Errorf("%+v: want a decoded length of 5 bytes and the body's %d bytes sent", r, len(body))
	}
}

func TestTheTransportRecordsARequestThatGotNoAnswer(t *testing.T) {
	rec, dir := openRecorder(t, "bazel-cache")
	refused := roundTripper(func(r *http.Request) (*http.Response, error) {
		return nil, fmt.Errorf("dial tcp: lookup %s: no such host", r.URL.Hostname())
	})
	c := &http.Client{Transport: s3record.Transport(refused, rec)}
	if _, err := c.Get("https://" + bucket + "." + endpoint + "/ac/aa/x"); err == nil {
		t.Fatal("the request got an answer")
	}
	records := readRecords(t, rec, dir)
	// The error names the host, and so the bucket; the record names neither.
	if len(records) != 1 || records[0].Status != 0 || records[0].Error != "dial tcp: lookup <host>: no such host" || records[0].Billed() {
		t.Errorf("%+v: want one record with no status, its error with the host taken out, and no charge", records)
	}
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func startProxy(t *testing.T, u *upstream) (*http.Client, *s3record.Recorder, string, *bytes.Buffer) {
	t.Helper()
	rec, dir := openRecorder(t, "bazel-remote")
	var log bytes.Buffer
	proxy := httptest.NewServer(s3record.NewProxy(s3record.ProxyOptions{Endpoint: endpoint, Bucket: bucket, Upstream: u.redirecting(), Recorder: rec, Log: &log}))
	t.Cleanup(proxy.Close)
	proxyURL, err := url.Parse(proxy.URL)
	if err != nil {
		t.Fatal(err)
	}
	// bazel-remote's client with HTTP_PROXY set and --s3.disable_ssl: plain HTTP to the proxy.
	return &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)}}, rec, dir, &log
}

func TestTheProxyForwardsOverHTTPSAndRecordsWhatTheUpstreamServed(t *testing.T) {
	u := newUpstream(t)
	c, rec, dir, _ := startProxy(t, u)
	// The signature's parts pass unchanged: the Host it covers and its own headers.
	signed := map[string]string{
		"Authorization":        "AWS4-HMAC-SHA256 Credential=EXAMPLE/20261201/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=abc",
		"X-Amz-Date":           "20261201T000000Z",
		"X-Amz-Content-Sha256": "UNSIGNED-PAYLOAD",
	}
	do(t, c, http.MethodGet, "http://"+bucket+"."+endpoint+"/cas/aa/signed", nil, signed)
	sequence(t, c, "http://"+bucket+"."+endpoint)
	// Path-style on the endpoint itself.
	do(t, c, http.MethodGet, "http://"+endpoint+"/"+bucket+"/cas/aa/blob", nil, nil)
	records := readRecords(t, rec, dir)
	log := u.served()
	if len(log) != 11 {
		t.Fatalf("the upstream answered %d requests, and the proxy was sent 11", len(log))
	}
	requireSameRequests(t, records, log)
	requireSequenceFacts(t, records[1:len(records)-1])
	for _, s := range log {
		if !s.tls {
			t.Errorf("%s %s reached the upstream without TLS", s.method, s.path)
		}
		if s.host != bucket+"."+endpoint && s.host != endpoint {
			t.Errorf("%s %s reached the upstream with the Host %q", s.method, s.path, s.host)
		}
		if v := s.header.Get("X-Forwarded-For"); v != "" {
			t.Errorf("the proxy added X-Forwarded-For: %s", v)
		}
	}
	for k, v := range signed {
		if got := log[0].header.Get(k); got != v {
			t.Errorf("%s reached the upstream as %q, sent as %q", k, got, v)
		}
	}
	if records[len(records)-1].Key != "cas/aa/blob" {
		t.Errorf("the path-style request's record names the key %q", records[len(records)-1].Key)
	}
}

func TestTheProxyRefusesEveryOtherHost(t *testing.T) {
	u := newUpstream(t)
	c, rec, dir, log := startProxy(t, u)
	for _, target := range []string{
		"http://example.org/cas/aa/blob",
		"http://other-bucket." + endpoint + "/cas/aa/blob",
		"http://" + endpoint + ".example.org/cas/aa/blob",
		"http://" + endpoint + ":8080/" + bucket + "/cas/aa/blob",
		"http://s3.us-west-2.amazonaws.com/" + bucket + "/cas/aa/blob",
	} {
		if resp := do(t, c, http.MethodGet, target, nil, nil); resp.StatusCode != http.StatusForbidden {
			t.Errorf("%s: %s, want 403", target, resp.Status)
		}
	}
	// A tunnel would carry requests the proxy cannot read, so it refuses CONNECT.
	if _, err := c.Get("https://" + bucket + "." + endpoint + "/cas/aa/blob"); err == nil {
		t.Error("the proxy opened a tunnel")
	}
	if got := u.served(); len(got) != 0 {
		t.Errorf("the upstream answered %d refused requests: %+v", len(got), got)
	}
	if records := readRecords(t, rec, dir); len(records) != 0 {
		t.Errorf("the refused requests left records: %+v", records)
	}
	if n := strings.Count(log.String(), "refused"); n != 6 {
		t.Errorf("the proxy logged %d refusals, want 6:\n%s", n, log)
	}
}

func TestReadDirRefusesATornLine(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "bazel-remote.jsonl"), []byte(`{"time":"2026-12-01T00:00:00Z","method":"GET","key":"a","status":200,"request_bytes":0,"response_bytes":1}`+"\n"+`{"time":"2026-12-01T00:0`), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s3record.ReadDir(dir); err == nil || !strings.Contains(err.Error(), "bazel-remote.jsonl") {
		t.Errorf("a torn last line: %v, want an error naming the file", err)
	}
	empty := t.TempDir()
	if records, files, err := s3record.ReadDir(empty); err != nil || files != 0 || len(records) != 0 {
		t.Errorf("a directory with no record: %d records in %d files, %v", len(records), files, err)
	}
}

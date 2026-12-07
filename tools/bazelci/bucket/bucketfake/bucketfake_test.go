package bucketfake_test

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/legion/tools/bazelci/bucket/bucketfake"
)

// A body in aws-chunked encoding is stored decoded, as S3 stores it: minio-go, the client of
// bazel-remote's S3 proxy, sends each write over plain HTTP with a streaming signature, one
// signature a chunk, and a client may send unsigned chunks with a trailing checksum
// (https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-streaming.html). A body whose encoding
// does not parse, or that names a chunk over the 16 MiB the stand-in reads, is refused with S3's
// IncompleteBody, and nothing is written.
func TestAnAWSChunkedBodyIsStoredDecoded(t *testing.T) {
	fake := bucketfake.New("legion-cache-test")
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)
	cases := []struct {
		key, payload, body string
		status             int
	}{
		{"signed", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", "6;chunk-signature=ab12\r\nhello \r\n5;chunk-signature=cd34\r\nworld\r\n0;chunk-signature=ef56\r\n\r\n", http.StatusOK},
		{"trailer", "STREAMING-UNSIGNED-PAYLOAD-TRAILER", "b\r\nhello world\r\n0\r\nx-amz-checksum-crc32:DUoRhQ==\r\n\r\n", http.StatusOK},
		{"cut", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", "6;chunk-signature=ab12\r\nhello \r\nzz;chunk-signature=cd34\r\n", http.StatusBadRequest},
		{"oversize", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", "2000000;chunk-signature=ab12\r\nhello world\r\n0;chunk-signature=ef56\r\n\r\n", http.StatusBadRequest},
	}
	for _, c := range cases {
		req, err := http.NewRequest(http.MethodPut, srv.URL+"/legion-cache-test/"+c.key, strings.NewReader(c.body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Amz-Content-Sha256", c.payload)
		req.Header.Set("X-Amz-Decoded-Content-Length", strconv.Itoa(len("hello world")))
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		o, ok := fake.Object(c.key)
		switch {
		case resp.StatusCode != c.status:
			t.Errorf("%s: the write answered %d, want %d", c.key, resp.StatusCode, c.status)
		case c.status == http.StatusOK && string(o.Data) != "hello world":
			t.Errorf("%s: the stand-in stored %q, want the decoded %q", c.key, o.Data, "hello world")
		case c.status != http.StatusOK && ok:
			t.Errorf("%s: a malformed body was stored as %q", c.key, o.Data)
		}
	}
	r := fake.Requests()
	if len(r) != len(cases) {
		t.Fatalf("the stand-in recorded %d requests, want %d", len(r), len(cases))
	}
	for i, c := range cases {
		if c.status != http.StatusOK && r[i].ErrorCode != "IncompleteBody" {
			t.Errorf("%s: the write's error code is %q, want IncompleteBody", c.key, r[i].ErrorCode)
		}
	}
}

// A list with max-keys=0, which bucket.S3 never sends, is refused as a parameter the stand-in does
// not implement, with 501 NotImplemented. Taken as a page of no key, a key under the prefix made
// the list index the name before its first: a panic while the stand-in held its lock, after which
// its record of the request waited for that lock, and the list was never answered.
func TestAListOfMaxKeysZeroIsRefused(t *testing.T) {
	fake := bucketfake.New("legion-cache-test")
	fake.Put("index/v1/a", []byte("x"), nil, nil, time.Time{})
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)
	resp, err := srv.Client().Get(srv.URL + "/legion-cache-test?list-type=2&prefix=index/&max-keys=0")
	if err != nil {
		t.Fatalf("the list got no answer: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotImplemented {
		t.Errorf("the list answered %d, want 501", resp.StatusCode)
	}
	if r := fake.Requests(); len(r) != 1 || r[0].ErrorCode != "NotImplemented" {
		t.Errorf("the requests are %+v, want the list refused with NotImplemented", r)
	}
}

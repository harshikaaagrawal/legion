package main

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/legion/tools/bazelci/s3record"
)

// lockedBuffer is the command's stderr, which its server's goroutines write.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// The command as a job runs it: it prints the address it listens on, makes its record file at
// once, refuses a host that is not the endpoint's without forwarding it, and ends at its signal.
// The forwarding itself is s3record's TestTheProxyForwardsOverHTTPSAndRecordsWhatTheUpstreamServed.
func TestTheProxyBootsRefusesAnotherHostAndEndsAtItsSignal(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "s3-requests")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out, outW := io.Pipe()
	var stderr lockedBuffer
	done := make(chan int, 1)
	go func() {
		done <- execute(ctx, []string{"--endpoint", "s3.us-east-1.amazonaws.com", "--bucket", "example-bucket", "--records", dir}, outW, &stderr)
		_ = outW.Close()
	}()
	lines := bufio.NewReader(out)
	line, err := lines.ReadString('\n')
	if err != nil {
		t.Fatalf("no first line: %v; stderr:\n%s", err, stderr.String())
	}
	go func() { _, _ = io.Copy(io.Discard, lines) }()
	address, ok := strings.CutPrefix(strings.TrimSpace(line), "bazel-s3proxy listening on ")
	if !ok {
		t.Fatalf("the first line is %q", line)
	}
	proxyURL, err := url.Parse(address)
	if err != nil || proxyURL.Scheme != "http" || !strings.HasPrefix(proxyURL.Host, "127.0.0.1:") {
		t.Fatalf("the address %q: %v", address, err)
	}
	c := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)}}
	resp, err := c.Get("http://example.org/cas/aa/blob")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("a request for example.org: %s, want 403", resp.Status)
	}
	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Errorf("exit %d at its signal; stderr:\n%s", code, stderr.String())
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the proxy did not end within 30 s of its signal")
	}
	records, files, err := s3record.ReadDir(dir)
	if err != nil || files != 1 || len(records) != 0 {
		t.Errorf("%d record files holding %+v (%v), want one empty file", files, records, err)
	}
	if !strings.Contains(stderr.String(), "refused GET example.org") {
		t.Errorf("stderr names no refusal:\n%s", stderr.String())
	}
}

func TestTheProxyNeedsItsEndpointBucketAndRecords(t *testing.T) {
	for _, args := range [][]string{
		{"--bucket", "b", "--records", "r"},
		{"--endpoint", "e", "--records", "r"},
		{"--endpoint", "e", "--bucket", "b"},
		{"--endpoint", "e", "--bucket", "b", "--records", "r", "extra"},
		{"--no-such-flag"},
	} {
		var stdout, stderr bytes.Buffer
		if code := execute(context.Background(), args, &stdout, &stderr); code != 2 {
			t.Errorf("%q: exit %d, want 2 (a usage error); stderr: %s", args, code, stderr.String())
		}
	}
}

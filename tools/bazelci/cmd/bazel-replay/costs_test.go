package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/legion/tools/bazelci/s3record"
)

func TestEgressIsBilledPastTheWindowsShareOfTheFreeGB(t *testing.T) {
	// A week of December 2026: 168 of its 744 hours, so 100 x 168/744 GB of the month's free
	// egress; 50 GB downloaded leaves the rest billed at $0.09 a GB.
	since := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	u := Usage{Since: since, Until: since.Add(168 * time.Hour), DownloadedBytes: 50 << 30, PutRequests: 2000, GetRequests: 30000}
	per := perMerged(u, 2)
	free := 100 * 168.0 / 744
	if want := (50 - free) * 0.09 / 2; math.Abs(per.EgressDollars-want) > 1e-12 {
		t.Errorf("egress $%v per merged change, want $%v", per.EgressDollars, want)
	}
	if want := (2000*0.005/1000 + 30000*0.0004/1000) / 2; math.Abs(per.RequestDollars-want) > 1e-12 {
		t.Errorf("requests $%v per merged change, want $%v", per.RequestDollars, want)
	}
	if under := perMerged(Usage{Since: since, Until: since.Add(168 * time.Hour), DownloadedBytes: 20 << 30}, 1); under.EgressDollars != 0 {
		t.Errorf("20 GB in a week costs $%v of egress, and the week's free share is %.2f GB", under.EgressDollars, free)
	}
}

// jobRecords writes one job's request records the way a job does: through s3record's Transport
// to an S3 stand-in, which answers a blob read, a lookup that misses and a tagged write.
func jobRecords(t *testing.T, dir string) []s3record.Record {
	t.Helper()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		switch {
		case r.Method == http.MethodPut:
		case strings.HasSuffix(r.URL.Path, "/missing"):
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, `<Error><Code>NoSuchKey</Code></Error>`)
		default:
			_, _ = w.Write(bytes.Repeat([]byte{'b'}, 5000))
		}
	}))
	defer srv.Close()
	rec, err := s3record.Open(dir, "bazel-remote")
	if err != nil {
		t.Fatal(err)
	}
	c := &http.Client{Transport: s3record.Transport(srv.Client().Transport, rec)}
	for _, req := range []struct{ method, key, body string }{
		{http.MethodGet, "cas/aa/blob", ""},
		{http.MethodGet, "ac/aa/missing", ""},
		{http.MethodPut, "cas/aa/new", strings.Repeat("n", 3000)},
	} {
		r, err := http.NewRequest(req.method, srv.URL+"/example-bucket/"+req.key, strings.NewReader(req.body))
		if err != nil {
			t.Fatal(err)
		}
		if req.method == http.MethodPut {
			r.Header.Set("X-Amz-Tagging", "legion-expire=yes")
		}
		resp, err := c.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
	if err := rec.Close(); err != nil {
		t.Fatal(err)
	}
	records, _, err := s3record.ReadDir(dir)
	if err != nil || len(records) != 3 {
		t.Fatalf("%d records: %v", len(records), err)
	}
	return records
}

func writeFile(t *testing.T, path, text string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
}

// c-times' negative control: a job whose artifact GitHub deleted, and a job that left no request
// record, each print as UNKNOWN with their id, and the sums are the read job's alone.
func TestTheCostReadingNamesEachJobItCouldNotRead(t *testing.T) {
	root := t.TempDir()
	records := jobRecords(t, filepath.Join(root, "jobs", "101"))
	if err := os.MkdirAll(filepath.Join(root, "jobs", "102"), 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(root, "jobs.txt"), "# id, then its records\n101 jobs/101\n102 jobs/102\n103 jobs/103\n")
	since := records[0].Time.Truncate(time.Hour)
	until := since.Add(2 * time.Hour)
	writeFile(t, filepath.Join(root, "start.json"), `{}`)
	writeFile(t, filepath.Join(root, "artifact-lists.txt"), "201 artifacts-201.json\n")
	writeFile(t, filepath.Join(root, "artifacts-201.json"), `{"total_count":0,"artifacts":[]}`)
	// The end listing holds the write, at S3's own time of it.
	writeFile(t, filepath.Join(root, "end.json"), fmt.Sprintf(`{"Contents": [{"Key": "cas/aa/new", "LastModified": %q, "Size": 3000, "StorageClass": "STANDARD", "TagSet": [{"Key": "legion-expire", "Value": "yes"}]}]}`, records[2].Time.Format(time.RFC3339Nano)))
	var est Estimate
	est.Since, est.Until, est.Merged = since, until, 3
	est.Paths = map[string]CostPerChange{pathLabel(pathUpload): {PutRequests: 7, GetRequests: 11, DownloadedBytes: 1234}}
	if err := writeEstimate(filepath.Join(root, "estimate.json"), est); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	code := execute(context.Background(), []string{"bazel-replay", "costs",
		"--since", since.Format(time.RFC3339), "--until", until.Format(time.RFC3339), "--merged", "2",
		"--jobs", filepath.Join(root, "jobs.txt"), "--start-listing", filepath.Join(root, "start.json"), "--end-listing", filepath.Join(root, "end.json"),
		"--artifact-lists", filepath.Join(root, "artifact-lists.txt"), "--estimate", filepath.Join(root, "estimate.json")}, &stdout, &stderr)
	out := stdout.String()
	if code != 0 {
		t.Fatalf("exit %d; stderr: %s\nstdout:\n%s", code, stderr.String(), out)
	}
	stored := float64(3000) * until.Sub(records[2].Time).Hours()
	for _, line := range []string{
		"jobs: 3 listed, 1 read with 3 S3 request records, 2 UNKNOWN (the sums leave them out)\n",
		"UNKNOWN 102: no request record in " + filepath.Join(root, "jobs", "102") + "\n",
		"UNKNOWN 103: its records directory " + filepath.Join(root, "jobs", "103") + " is gone\n",
		"  GET     2 requests, 0 bytes sent, 5037 bytes answered\n",
		"  PUT     1 requests, 3000 bytes sent, 0 bytes answered\n",
		"S3 requests billed, by price class: PUT, COPY, POST and LIST 1; GET and others 2; DELETE (free) 0\n",
		"  4xx answers, billed: 404 NoSuchKey 1\n",
		"downloaded bytes: 5037 (the bodies of every answer)\n",
		"writes the storage reading takes: 1 puts, 0 copies, 0 deletes; 0 writes it cannot read",
		fmt.Sprintf("storage: %.0f byte-hours", stored),
		"over 1 objects; 0 expired by a rule inside the window; 0 that the end listing holds and no record wrote; 0 gone at the end",
		fmt.Sprintf("  %-48s %16.0f", "measured", stored/2),
		fmt.Sprintf("  %-48s %16.0f %10.6f %12.1f %12.1f %16.0f", "replay estimate, warm, upload job", 0.0, 0.0, 7.0, 11.0, 1234.0),
	} {
		if !strings.Contains(out, line) {
			t.Errorf("the output holds no %q:\n%s", line, out)
		}
	}
	// The measured row: 1 PUT-class and 2 GET-class requests and 5,037 bytes over 2 changes.
	if !strings.Contains(out, fmt.Sprintf("%12.1f %12.1f %16.0f", 0.5, 1.0, 2518.5)) {
		t.Errorf("the measured row is not the read job's sums over 2 merged changes:\n%s", out)
	}
}

func TestTheCostReadingNeedsItsInputs(t *testing.T) {
	for _, args := range [][]string{
		{"costs", "--until", "2026-12-08T00:00:00Z", "--merged", "1", "--jobs", "j", "--start-listing", "s", "--end-listing", "e", "--artifact-lists", "a"},
		{"costs", "--since", "2026-12-01T00:00:00Z", "--until", "2026-12-08T00:00:00Z", "--jobs", "j", "--start-listing", "s", "--end-listing", "e", "--artifact-lists", "a"},
		{"costs", "--since", "2026-12-01T00:00:00Z", "--until", "2026-12-08T00:00:00Z", "--merged", "1", "--start-listing", "s", "--end-listing", "e", "--artifact-lists", "a"},
		{"costs", "--since", "2026-12-01T00:00:00Z", "--until", "2026-12-08T00:00:00Z", "--merged", "1", "--jobs", "j", "--start-listing", "s", "--end-listing", "e"},
		{"costs", "--since", "2026-12-08T00:00:00Z", "--until", "2026-12-01T00:00:00Z", "--merged", "1", "--jobs", "j", "--start-listing", "s", "--end-listing", "e", "--artifact-lists", "a"},
		{"costs", "extra"},
	} {
		var stdout, stderr bytes.Buffer
		if code := execute(context.Background(), append([]string{"bazel-replay"}, args...), &stdout, &stderr); code != 2 {
			t.Errorf("%q: exit %d, want 2; stderr: %s", args, code, stderr.String())
		}
	}
}

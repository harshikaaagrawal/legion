package main

// The cost reading: what the cache cost over a window, from what the jobs recorded, printed per
// merged change beside the replay's estimate, and GitHub artifact storage accrued inside that
// window. Artifact window accrual is separate from the replay's lifetime forecast.
//
//	bazel-replay costs --since <start> --until <end> --merged <n> --jobs <file> \
//	  --start-listing <file> --end-listing <file> --artifact-lists <file> \
//	  [--lifecycle <file>] [--estimate <file>] [--repo <owner/name>]
//
// --jobs lists every job of the window, build and test jobs and upload jobs alike, one a line: the
// job's id and the directory its artifact's request records were downloaded to (the files
// tools/bazelci/s3record writes), relative to the list's own directory. It sums the records of
// all of them by method with their bytes, bills each by S3's price class, and takes the bytes of
// every answer as downloaded. A job whose directory is gone (GitHub deleted its artifact) or holds
// no record file (a cancelled job that left none) prints as `UNKNOWN <id>` with the reason, and
// the sums leave it out; a job is never left out without its line.
//
// Storage is the byte-hours of tools/bazelci/bytehours: the writes that the records hold (every
// PutObject, CopyObject and DeleteObject the bucket answered with success), the bucket's object
// listings saved at the window's start and read at its end with the check role (each as
// `aws s3api list-objects-v2` prints it, with each object's TagSet beside it), and the bucket's
// lifecycle configuration (--lifecycle, as get-bucket-lifecycle-configuration answers it;
// tools/bazelci/bytehours/lifecycle.json by default).
//
// --artifact-lists lists ci.yaml runs, one a line: the run's id and the file of its artifact list,
// relative to the list's own directory. Include prior runs: query every UTC day from since minus
// 90 days through until, including both endpoint days, for all events. For each day, read:
//
//	gh api --paginate 'repos/<owner/name>/actions/workflows/ci.yaml/runs?created=<day start>..<next day start>&per_page=100' --jq '.workflow_runs[].id'
//
// Use UTC midnights for the day bounds. GitHub lists at most 1,000 runs per created filter.
// Count the raw printed ids. If a query returns 1,000 ids, split it into shorter intervals.
// Then deduplicate ids at inclusive query boundaries for the final input. The 90-day lookback
// bounds run discovery; artifacts of older runs not supplied, including later reruns, remain
// unmeasured. Run ids alone cannot prove coverage.
// At or after until, save each run's artifact list with:
//
//	gh api --paginate 'repos/<owner/name>/actions/runs/<run id>/artifacts?per_page=100' > <file>
//
// The reading counts each bazel-results-* and bazel-cache-* artifact's size_in_bytes only over
// [max(created_at, since), min(expires_at, until)). It counts no hours after until, even when the
// artifact's retention extends beyond it. GB-hours are divided by the full hours of each UTC
// calendar month, not a fixed 30-day month. A page saved twice counts once.
// A missing or invalid list, another run's artifact, conflicting metadata for one artifact id,
// an artifact count other than total_count, or a member missing size, creation or expiry makes
// that run UNKNOWN, with its reason. The sums exclude it, not as a measured zero.
// GitHub's artifact lists have no deletion timestamps and cannot reconstruct artifacts deleted
// before the listing was captured. Lists captured at or after until establish a lower bound:
// the listed artifacts' overlapping kept hours. Deleted artifacts' hours and omitted runs remain
// unmeasured; an empty list does not establish zero historical accrual. Earlier lists cannot
// establish survival to until.
// --repo, cybermonklabs/legion by default, sets the price: $0 for that public repository, and
// unknown for any other. Downloads are not measured and print at $0 (artifacts.go says why).

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/sjawhar/legion/tools/bazelci/bytehours"
	"github.com/sjawhar/legion/tools/bazelci/s3record"
)

type costsOptions struct {
	since, until             string
	merged                   int
	jobs                     string
	startListing, endListing string
	lifecycle, estimate      string
	repo, artifactLists      string
}

func newCosts(stdout io.Writer) *cobra.Command {
	o := &costsOptions{}
	cmd := &cobra.Command{
		Use:   "costs",
		Short: "Read the cache's window cost from S3 records and listings, beside the replay estimate, and GitHub artifact window accrual with its supported bounds",
		Args:  noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return o.run(stdout)
		},
	}
	f := cmd.Flags()
	f.StringVar(&o.since, "since", "", "the window's start, RFC 3339")
	f.StringVar(&o.until, "until", "", "the window's end, RFC 3339")
	f.IntVar(&o.merged, "merged", 0, "the changes merged in the window")
	f.StringVar(&o.jobs, "jobs", "", "the window's jobs, one a line: <job id> <directory of its request records>, the directory relative to this file's")
	f.StringVar(&o.startListing, "start-listing", "", "the bucket's object listing at the window's start, each object with its TagSet")
	f.StringVar(&o.endListing, "end-listing", "", "the bucket's object listing at the window's end, each object with its TagSet")
	f.StringVar(&o.lifecycle, "lifecycle", "", "the bucket's lifecycle configuration, as get-bucket-lifecycle-configuration answers it (default: tools/bazelci/bytehours/lifecycle.json)")
	f.StringVar(&o.estimate, "estimate", "", "the replay's cost per merged change, the file its --cost-out wrote, printed beside the reading")
	f.StringVar(&o.repo, "repo", publicRepository, "the repository, whose visibility sets the price of its artifact storage")
	f.StringVar(&o.artifactLists, "artifact-lists", "", fmt.Sprintf("all ci.yaml runs from --since minus %d days through --until, all events; one line: <run id> <artifact-list file>, relative to this file; capture lists at or after --until (deleted history remains unmeasured)", resultsRetentionDays))
	return cmd
}

// listLine is one line of a list of ids and paths: --jobs, --artifact-lists.
type listLine struct {
	id, path string
}

// readList reads a list of one <id> <path> a line, each path relative to the list's own directory.
// what names an id in a refusal (a job, a run), and kind its path (a directory, a file).
func readList(path, what, kind string) ([]listLine, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	base := filepath.Dir(path)
	seen := map[string]bool{}
	var lines []listLine
	sc := bufio.NewScanner(bytes.NewReader(data))
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 2 {
			return nil, fmt.Errorf("%s:%d: %q, and a line is <%s id> <%s>", path, n, line, what, kind)
		}
		if seen[fields[0]] {
			return nil, fmt.Errorf("%s:%d: the %s %s is listed twice", path, n, what, fields[0])
		}
		seen[fields[0]] = true
		p := fields[1]
		if !filepath.IsAbs(p) {
			p = filepath.Join(base, p)
		}
		lines = append(lines, listLine{id: fields[0], path: p})
	}
	return lines, sc.Err()
}

// methodSum is the requests of one method and the bytes of their bodies.
type methodSum struct {
	requests, sent, answered int64
}

// recordSums is what the read jobs' records hold.
type recordSums struct {
	records  int64
	methods  map[string]*methodSum
	classes  [3]int64
	unbilled int64
	// clientErrors counts the billed 4xx answers by status and error code.
	clientErrors map[string]int64
	downloaded   int64
	writes       []bytehours.Write
	// puts, copies and deletes count writes; unread, the writes the meter cannot read.
	puts, copies, deletes, unread int64
}

func (s *recordSums) add(r s3record.Record) {
	s.records++
	m := s.methods[r.Method]
	if m == nil {
		m = &methodSum{}
		s.methods[r.Method] = m
	}
	m.requests++
	m.sent += r.RequestBytes
	m.answered += r.ResponseBytes
	s.downloaded += r.ResponseBytes
	if !r.Billed() {
		s.unbilled++
	} else {
		s.classes[r.Class()]++
		if r.Status >= 400 {
			s.clientErrors[strings.TrimSpace(fmt.Sprintf("%d %s", r.Status, r.ErrorCode))]++
		}
	}
	if r.Status < 200 || r.Status >= 300 || r.Key == "" && r.Method != http.MethodPost {
		return
	}
	plain := !slices.ContainsFunc(r.Query, func(q string) bool { return q != "x-id" })
	w := bytehours.Write{Key: r.Key, Time: r.Time}
	switch {
	case r.Method == http.MethodPut && plain && r.CopySource != "":
		w.Op, w.Source = bytehours.Copy, r.CopySource
		if r.TaggingDirective == "REPLACE" {
			w.ReplaceTags, w.Tags = true, tags(r.Tagging)
		}
		s.copies++
	case r.Method == http.MethodPut && plain:
		w.Op, w.Size, w.Tags = bytehours.Put, r.ObjectSize(), tags(r.Tagging)
		s.puts++
	case r.Method == http.MethodDelete && plain:
		w.Op = bytehours.Delete
		s.deletes++
	case r.Method == http.MethodPut || r.Method == http.MethodPost:
		// A part of a multipart upload, a change of tags alone, a delete of many keys: a write
		// whose effect on the objects the record does not hold.
		s.unread++
		return
	default:
		return
	}
	s.writes = append(s.writes, w)
}

// tags reads an x-amz-tagging value, a query string of keys and values.
func tags(v string) map[string]string {
	if v == "" {
		return nil
	}
	q, err := url.ParseQuery(v)
	if err != nil || len(q) == 0 {
		return nil
	}
	out := make(map[string]string, len(q))
	for k, vs := range q {
		out[k] = vs[0]
	}
	return out
}

func parseWindow(since, until string) (time.Time, time.Time, error) {
	var start, end time.Time
	for _, f := range []struct {
		name, value string
		into        *time.Time
	}{{"--since", since, &start}, {"--until", until, &end}} {
		if f.value == "" {
			return start, end, usageError{fmt.Errorf("%s is needed", f.name)}
		}
		t, err := time.Parse(time.RFC3339, f.value)
		if err != nil {
			return start, end, usageError{fmt.Errorf("%s: %w", f.name, err)}
		}
		*f.into = t.UTC()
	}
	if !start.Before(end) {
		return start, end, usageError{fmt.Errorf("the window %s .. %s is empty", start.Format(time.RFC3339), end.Format(time.RFC3339))}
	}
	return start, end, nil
}

func readListing(path string) ([]bytehours.Object, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	objects, err := bytehours.ParseListing(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return objects, nil
}

func (o *costsOptions) run(stdout io.Writer) error {
	since, until, err := parseWindow(o.since, o.until)
	if err != nil {
		return err
	}
	for _, f := range []struct{ name, value string }{{"--jobs", o.jobs}, {"--start-listing", o.startListing}, {"--end-listing", o.endListing}, {"--artifact-lists", o.artifactLists}} {
		if f.value == "" {
			return usageError{fmt.Errorf("%s is needed", f.name)}
		}
	}
	if o.merged <= 0 {
		return usageError{errors.New("--merged is needed: the changes merged in the window, at least one")}
	}
	rules := bytehours.SpecRules()
	if o.lifecycle != "" {
		data, err := os.ReadFile(o.lifecycle)
		if err != nil {
			return err
		}
		if rules, err = bytehours.ParseLifecycle(data); err != nil {
			return fmt.Errorf("%s: %w", o.lifecycle, err)
		}
	}
	var estimate *Estimate
	if o.estimate != "" {
		e, err := readEstimate(o.estimate)
		if err != nil {
			return err
		}
		estimate = &e
	}
	jobs, err := readList(o.jobs, "job", "directory")
	if err != nil {
		return err
	}
	start, err := readListing(o.startListing)
	if err != nil {
		return err
	}
	end, err := readListing(o.endListing)
	if err != nil {
		return err
	}
	artifactRuns, err := readArtifactRuns(o.artifactLists)
	if err != nil {
		return err
	}

	sums := &recordSums{methods: map[string]*methodSum{}, clientErrors: map[string]int64{}}
	var unknown []string
	for _, j := range jobs {
		records, files, err := s3record.ReadDir(j.path)
		switch {
		case errors.Is(err, os.ErrNotExist):
			unknown = append(unknown, fmt.Sprintf("UNKNOWN %s: its records directory %s is gone", j.id, j.path))
			continue
		case err != nil:
			unknown = append(unknown, fmt.Sprintf("UNKNOWN %s: %v", j.id, err))
			continue
		case files == 0:
			unknown = append(unknown, fmt.Sprintf("UNKNOWN %s: no request record in %s", j.id, j.path))
			continue
		}
		for _, r := range records {
			sums.add(r)
		}
	}
	storage := bytehours.Compute(since, until, rules, start, sums.writes, end)

	fmt.Fprintf(stdout, "cost reading of the window %s .. %s, over %d merged changes\n", since.Format(time.RFC3339), until.Format(time.RFC3339), o.merged)
	fmt.Fprintf(stdout, "jobs: %d listed, %d read with %d S3 request records, %d UNKNOWN (the sums leave them out)\n", len(jobs), len(jobs)-len(unknown), sums.records, len(unknown))
	for _, line := range unknown {
		fmt.Fprintln(stdout, line)
	}
	fmt.Fprintln(stdout, "S3 requests by method, with the bytes of their bodies:")
	methods := slices.Sorted(maps.Keys(sums.methods))
	for _, m := range methods {
		s := sums.methods[m]
		fmt.Fprintf(stdout, "  %-7s %d requests, %d bytes sent, %d bytes answered\n", m, s.requests, s.sent, s.answered)
	}
	fmt.Fprintf(stdout, "S3 requests billed, by price class: %s %d; %s %d; %s %d\n",
		s3record.ClassPut, sums.classes[s3record.ClassPut], s3record.ClassGet, sums.classes[s3record.ClassGet], s3record.ClassFree, sums.classes[s3record.ClassFree])
	fmt.Fprintf(stdout, "  not billed (no answer, or a 3xx or 5xx answer): %d\n", sums.unbilled)
	codes := slices.Sorted(maps.Keys(sums.clientErrors))
	parts := make([]string, 0, len(codes))
	for _, c := range codes {
		parts = append(parts, fmt.Sprintf("%s %d", c, sums.clientErrors[c]))
	}
	if len(parts) == 0 {
		parts = append(parts, "none")
	}
	fmt.Fprintf(stdout, "  4xx answers, billed: %s\n", strings.Join(parts, ", "))
	fmt.Fprintf(stdout, "downloaded bytes: %d (the bodies of every answer)\n", sums.downloaded)
	fmt.Fprintf(stdout, "writes the storage reading takes: %d puts, %d copies, %d deletes; %d writes it cannot read (a part of a multipart upload, a change of tags alone, a delete of many keys)\n",
		sums.puts, sums.copies, sums.deletes, sums.unread)
	fmt.Fprintf(stdout, "storage: %.0f byte-hours (%.6f GB-months) over %d objects; %d expired by a rule inside the window; %d that the end listing holds and no record wrote; %d gone at the end that nothing explains, counted to the window's end; %d copies of an unknown size, counted as 0 bytes; %d end-listing objects older than their key's last recorded write\n",
		storage.ByteHours, storage.GBMonths, storage.Objects, storage.Expired, storage.Unrecorded, storage.Unexplained, storage.UnknownCopies, storage.Conflicts)

	u := Usage{Since: since, Until: until, Storage: storage, PutRequests: sums.classes[s3record.ClassPut], GetRequests: sums.classes[s3record.ClassGet], DownloadedBytes: sums.downloaded}
	rows := []costRow{{"measured", perMerged(u, o.merged)}}
	if estimate != nil {
		for _, p := range []writePath{pathCold, pathUpload, pathPerTest} {
			if c, ok := estimate.Paths[pathLabel(p)]; ok {
				rows = append(rows, costRow{"replay estimate, " + pathLabel(p), c})
			}
		}
	}
	fmt.Fprintf(stdout, "per merged change:\n")
	printCostRows(stdout, rows)
	printPrices(stdout)
	if estimate != nil {
		if !estimate.Complete {
			fmt.Fprintf(stdout, "  replay estimate is incomplete; %d missing inputs (older estimates without a completeness field are not certified)\n", len(estimate.Missing))
		}
		fmt.Fprintf(stdout, "  the replay's estimate: the window %s .. %s, over %d merged changes\n", estimate.Since.Format(time.RFC3339), estimate.Until.Format(time.RFC3339), estimate.Merged)
	}
	fmt.Fprintln(stdout)
	readArtifactStorage(artifactRuns, since, until).print(stdout, o.repo, o.merged)
	return nil
}

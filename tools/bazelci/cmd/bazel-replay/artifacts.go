package main

// GitHub's storage of the jobs' artifacts. Each job attempt of ci.yaml keeps two artifacts
// (tools/bazelci/github, ParseMember): bazel-results-<job>-<attempt> for 90 days and
// bazel-cache-<job>-<attempt> for 30 (ci.yaml's retention-days). The replay makes a lifetime forecast
// from the artifact sizes of the change's own full run (--prototype-run), whose newest artifacts'
// metadata must show that nominal retention. The cost reading measures window accrual from the
// listed artifacts of current and prior runs (costs --artifact-lists), with its coverage and
// deletion-history bounds. Each prints that storage apart from the bucket's cost, since GitHub prices it, not AWS.
//
// GitHub bills artifact storage in GB-months: a GB is 2^30 bytes, and the GB-hours of a month
// are divided by the hours of that month (bytehours.Months does the same). It bills that storage
// for private repositories only, and it bills no unit for an artifact's download (githubBilling).
// So neither reading counts downloads: each prints their quantity as "not measured" and their price
// as $0, with that rule. bazel-cache-* is an artifact, priced as artifact storage, and not the
// Actions cache, which GitHub prices apart.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/sjawhar/legion/tools/bazelci/bytehours"
	"github.com/sjawhar/legion/tools/bazelci/github"
)

const (
	// resultsRetentionDays is the results family's nominal retention and the run-discovery lookback.
	resultsRetentionDays = 90
	// githubRead is the day GitHub's billing page and publicRepository's visibility were read.
	githubRead = "2026-12-06"
	// githubBilling is GitHub's page of what Actions bills: its "Storage measurement units" and
	// the storage it bills "For private repositories".
	githubBilling = "https://docs.github.com/en/billing/concepts/product-billing/github-actions"
	// publicRepository is the one repository whose visibility was read: `gh api
	// repos/cybermonklabs/legion` answered "visibility": "public" and "private": false on
	// githubRead.
	publicRepository = "cybermonklabs/legion"
)

// artifactFamily is one artifact family of a ci.yaml job, and days, the nominal retention of each
// of its artifacts: the retention-days of its upload in ci.yaml.
type artifactFamily struct {
	prefix string
	days   int
}

var artifactFamilies = [2]artifactFamily{{github.ResultsPrefix, resultsRetentionDays}, {github.CachePrefix, 30}}

// String is the family's label: its prefix and a wildcard (bazel-results-*).
func (f artifactFamily) String() string { return f.prefix + "*" }

// stampAllowance is the symmetric allowance for recognizing nominal retention from independently
// stamped creation and expiry: expires_at must be within one hour of created_at plus retention-days.
const stampAllowance = time.Hour

// showsRetention says a's metadata shows f's nominal retention: a's expires_at, stamped apart
// from its created_at, is its created_at plus f.days, to within stampAllowance.
func (f artifactFamily) showsRetention(a github.Artifact) bool {
	return a.ExpiresAt.Sub(a.CreatedAt.AddDate(0, 0, f.days)).Abs() <= stampAllowance
}

// daysText writes d, a positive duration, as whole days and the rest: 30 days, 89 days 23h59m57s.
func daysText(d time.Duration) string {
	const day = 24 * time.Hour
	text := fmt.Sprintf("%d days", int64(d/day))
	if rest := d % day; rest != 0 {
		text += " " + rest.String()
	}
	return text
}

// familyOf is the index in artifactFamilies of the family a is a member of, or -1.
func familyOf(a github.Artifact) int {
	for i, f := range artifactFamilies {
		if _, ok := github.ParseMember(a, f.prefix); ok {
			return i
		}
	}
	return -1
}

// takesFamilyPrefix says name begins with a family's prefix. An artifact so named that is no
// member has no <job>-<attempt> suffix.
func takesFamilyPrefix(name string) bool {
	for _, f := range artifactFamilies {
		if strings.HasPrefix(name, f.prefix) {
			return true
		}
	}
	return false
}

// artifactsPage is one page of GitHub's list of a run's artifacts.
type artifactsPage struct {
	TotalCount *int             `json:"total_count"`
	Artifacts  []listedArtifact `json:"artifacts"`
}

// listedArtifact is one artifact as GitHub's list gives it. Each field but Expired is a pointer, so
// a field the list lacks reads as nil, not as zero: artifact refuses an artifact with no id, name
// or workflow_run.id, and a member of a family with no size, creation or expiry.
type listedArtifact struct {
	ID          *int64     `json:"id"`
	Name        *string    `json:"name"`
	SizeInBytes *int64     `json:"size_in_bytes"`
	Expired     bool       `json:"expired"`
	CreatedAt   *time.Time `json:"created_at"`
	ExpiresAt   *time.Time `json:"expires_at"`
	WorkflowRun *struct {
		ID *int64 `json:"id"`
	} `json:"workflow_run"`
}

// artifact is e as a github.Artifact. Every artifact needs its id, its name and its run; a member
// of a family also needs its size, its creation and an expiry after its creation, which its
// storage is counted from.
func (e listedArtifact) artifact() (github.Artifact, error) {
	if e.ID == nil || e.Name == nil || e.WorkflowRun == nil || e.WorkflowRun.ID == nil {
		return github.Artifact{}, errors.New("an artifact with no id, name or workflow_run.id")
	}
	a := github.Artifact{ID: *e.ID, Name: *e.Name, Expired: e.Expired}
	a.WorkflowRun.ID = *e.WorkflowRun.ID
	if e.SizeInBytes != nil {
		a.SizeInBytes = *e.SizeInBytes
	}
	if e.CreatedAt != nil {
		a.CreatedAt = e.CreatedAt.UTC()
	}
	if e.ExpiresAt != nil {
		a.ExpiresAt = e.ExpiresAt.UTC()
	}
	if familyOf(a) < 0 {
		return a, nil
	}
	switch {
	case e.SizeInBytes == nil || a.SizeInBytes < 0:
		return a, fmt.Errorf("%s (%d) has no size_in_bytes", a.Name, a.ID)
	case e.CreatedAt == nil:
		return a, fmt.Errorf("%s (%d) has no created_at", a.Name, a.ID)
	case e.ExpiresAt == nil:
		return a, fmt.Errorf("%s (%d) has no expires_at", a.Name, a.ID)
	case !a.ExpiresAt.After(a.CreatedAt):
		return a, fmt.Errorf("%s (%d) expires at %s, not after its creation at %s", a.Name, a.ID, github.Stamp(a.ExpiresAt), github.Stamp(a.CreatedAt))
	}
	return a, nil
}

// readArtifactPages reads what `gh api --paginate` prints for a run's artifacts: one or more pages
// of GitHub's list-artifacts answer ({"total_count": n, "artifacts": [...]}), one after another.
// It keeps each artifact once, by its id, so a page saved twice counts once. An artifact never
// changes what it is billed for, so it refuses an id listed twice with another name, size,
// creation, expiry or run, and it refuses a list whose count of artifacts is other than GitHub's
// total_count, more or fewer, since such a list is not the list GitHub counted.
func readArtifactPages(r io.Reader) ([]github.Artifact, error) {
	dec := json.NewDecoder(r)
	total := -1
	seen := map[int64]github.Artifact{}
	var out []github.Artifact
	for page := 0; ; page++ {
		var p artifactsPage
		if err := dec.Decode(&p); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, fmt.Errorf("page %d: %w", page, err)
		}
		switch {
		case p.TotalCount == nil:
			return nil, fmt.Errorf("page %d: no total_count, so it is no page of GitHub's list of artifacts", page)
		case total >= 0 && *p.TotalCount != total:
			return nil, fmt.Errorf("page %d: total_count %d, and an earlier page gives %d", page, *p.TotalCount, total)
		}
		total = *p.TotalCount
		for _, e := range p.Artifacts {
			a, err := e.artifact()
			if err != nil {
				return nil, fmt.Errorf("page %d: %w", page, err)
			}
			if old, ok := seen[a.ID]; ok {
				if !sameBilling(old, a) {
					return nil, fmt.Errorf("page %d: artifact %d is listed twice, as %s and as %s", page, a.ID, billing(old), billing(a))
				}
				continue
			}
			seen[a.ID] = a
			out = append(out, a)
		}
	}
	switch {
	case total < 0:
		return nil, errors.New("no page of GitHub's list of artifacts")
	case len(out) != total:
		return nil, fmt.Errorf("it lists %d artifacts, and GitHub's total_count is %d", len(out), total)
	}
	return out, nil
}

// sameBilling says a and b agree on what GitHub bills an artifact for: its name, its size, its
// creation, its expiry and its run.
func sameBilling(a, b github.Artifact) bool {
	return a.Name == b.Name && a.SizeInBytes == b.SizeInBytes && a.CreatedAt.Equal(b.CreatedAt) && a.ExpiresAt.Equal(b.ExpiresAt) && a.WorkflowRun.ID == b.WorkflowRun.ID
}

// billing writes what sameBilling compares.
func billing(a github.Artifact) string {
	return fmt.Sprintf("%s of run %d, %d bytes, created %s, expiring %s", a.Name, a.WorkflowRun.ID, a.SizeInBytes, github.Stamp(a.CreatedAt), github.Stamp(a.ExpiresAt))
}

// artifactUsage is the storage of one family's artifacts.
type artifactUsage struct {
	Artifacts int
	// Bytes is the artifacts' size_in_bytes, each artifact counted once.
	Bytes int64
	// ByteHours is each artifact's bytes times the hours it was kept; GBMonths, the same over
	// 2^30 bytes and over the hours of each hour's calendar month (UTC).
	ByteHours, GBMonths float64
}

// keep adds size bytes kept over [from, to).
func (u *artifactUsage) keep(size int64, from, to time.Time) {
	u.Bytes += size
	u.ByteHours += float64(size) * to.Sub(from).Hours()
	u.GBMonths += float64(size) / bytehours.GB * bytehours.Months(from, to)
}

// artifactStoragePrice is the price of a GB-month of repo's artifact storage, and the rule and
// source that give it. known is false for a repository whose visibility was not read: GitHub
// bills a private repository's storage, and this command holds no price for it.
func artifactStoragePrice(repo string) (price float64, known bool, rule string) {
	if repo == publicRepository {
		return 0, true, fmt.Sprintf("$0 a GB-month: GitHub bills artifact storage for private repositories only, and %s is public (gh api repos/%s, read %s); a GB is 2^30 bytes and a month the hours of its calendar month (%s, read %s)",
			repo, repo, githubRead, githubBilling, githubRead)
	}
	return 0, false, fmt.Sprintf("unknown: GitHub bills artifact storage for private repositories only, and the visibility of %s was not read, so no price is given (%s, read %s)",
		repo, githubBilling, githubRead)
}

// printArtifactRows writes each family's storage per merged change with its price, then the
// artifacts' downloads and the price's rule.
func printArtifactRows(w io.Writer, repo string, use [2]artifactUsage, merged int) {
	price, known, rule := artifactStoragePrice(repo)
	if merged <= 0 {
		fmt.Fprintln(w, "  no change merged in the window, so no figure per merged change")
	} else {
		n := float64(merged)
		fmt.Fprintf(w, "  %-28s %10s %16s %18s %10s %12s %10s\n", "", "artifacts", "stored bytes", "byte-hours", "GB-months", "$ a GB-month", "storage $")
		for i, f := range artifactFamilies {
			u := use[i]
			perGB, dollars := "unknown", "unknown"
			if known {
				perGB, dollars = fmt.Sprintf("%g", price), fmt.Sprintf("%.6f", u.GBMonths*price/n)
			}
			fmt.Fprintf(w, "  %-28s %10.1f %16.0f %18.0f %10.6f %12s %10s\n", f, float64(u.Artifacts)/n, float64(u.Bytes)/n, u.ByteHours/n, u.GBMonths/n, perGB, dollars)
		}
	}
	fmt.Fprintf(w, "  artifact downloads: not measured, $0: GitHub bills no unit for an artifact's download, since its billing page bills Actions compute and storage alone (%s, read %s)\n", githubBilling, githubRead)
	fmt.Fprintf(w, "  artifact storage price: %s; bazel-cache-* is an artifact, not the Actions cache, which GitHub prices apart\n", rule)
}

// artifactPrototype is what one full run stored of each family: for each job a full run starts,
// the pair of artifacts of its newest attempt.
type artifactPrototype struct {
	run       int64
	jobs      int
	bytes     [2]int64
	artifacts [2]int
	// older counts the members of a job's earlier attempts, left out.
	older int
}

// producers is the job of each pair of artifacts that a full run of jobs uploads (ci.yaml): the
// changes job, each entry of the shard plan, and browser-report.
func producers(jobs []Job) []string {
	out := make([]string, 0, len(jobs)+2)
	out = append(out, "changes")
	for _, j := range jobs {
		out = append(out, j.Artifact)
	}
	return append(out, "browser-report")
}

// newPrototype reads arts as a full run of the jobs that expected names. Each job's newest
// attempt over both families must hold both artifacts, whose metadata must show their families'
// nominal retention. An earlier attempt never supplies a missing artifact or proves retention.
// Missing, unexpected or repeated expected producers refuse the run, named.
func newPrototype(run int64, arts []github.Artifact, expected []string) (artifactPrototype, error) {
	p := artifactPrototype{run: run}
	type jobAttempt struct {
		job     string
		attempt int
	}
	pairs := map[jobAttempt][2]*github.Artifact{}
	newest := map[string]int{}
	members := 0
	for ai := range arts {
		a := &arts[ai]
		for i, f := range artifactFamilies {
			m, ok := github.ParseMember(*a, f.prefix)
			if !ok {
				continue
			}
			key := jobAttempt{m.Job, m.Attempt}
			pair := pairs[key]
			if pair[i] != nil {
				return p, fmt.Errorf("run %d holds two artifacts named %s (%d and %d)", run, a.Name, pair[i].ID, a.ID)
			}
			pair[i] = a
			pairs[key] = pair
			newest[m.Job] = max(newest[m.Job], m.Attempt)
			members++
			break
		}
	}
	var gaps, retention []string
	want := map[string]bool{}
	for _, job := range expected {
		if want[job] {
			return p, fmt.Errorf("run %d has duplicate expected producer %s", run, job)
		}
		want[job] = true
		attempt, ok := newest[job]
		if !ok {
			gaps = append(gaps, job+": no artifact")
			continue
		}
		pair := pairs[jobAttempt{job, attempt}]
		for i, f := range artifactFamilies {
			a := pair[i]
			if a == nil {
				gaps = append(gaps, fmt.Sprintf("%s attempt %d: no %s artifact", job, attempt, f))
				continue
			}
			if !f.showsRetention(*a) {
				retention = append(retention, fmt.Sprintf("job %s artifact %s (%d): created_at %s and expires_at %s give %s; metadata cannot establish the required %d days (stamp allowance %s)",
					job, a.Name, a.ID, github.Stamp(a.CreatedAt), github.Stamp(a.ExpiresAt), daysText(a.ExpiresAt.Sub(a.CreatedAt)), f.days, stampAllowance))
			}
			p.bytes[i] += a.SizeInBytes
			p.artifacts[i]++
		}
	}
	for _, job := range slices.Sorted(maps.Keys(newest)) {
		if !want[job] {
			gaps = append(gaps, job+": no job of the shard plan")
		}
	}
	if len(gaps) > 0 {
		return p, fmt.Errorf("run %d is no complete full run of the jobs: %s", run, strings.Join(gaps, "; "))
	}
	if len(retention) > 0 {
		return p, fmt.Errorf("run %d cannot establish prototype retention: %s", run, strings.Join(retention, "; "))
	}
	p.jobs = len(want)
	selected := 0
	for _, count := range p.artifacts {
		selected += count
	}
	p.older = members - selected
	return p, nil
}

// readPrototypeArtifacts reads the artifact list of the run id: the saved pages of file, or else
// what gh api reads, written to save where it is not "".
func readPrototypeArtifacts(ctx context.Context, repo string, run int64, file, save string, stderr io.Writer) ([]github.Artifact, error) {
	source := file
	var data []byte
	var err error
	if file != "" {
		data, err = os.ReadFile(file)
	} else {
		source = fmt.Sprintf("repos/%s/actions/runs/%d/artifacts?per_page=100", repo, run)
		data, err = gh(ctx, stderr, "api", "--paginate", source)
	}
	if err != nil {
		return nil, err
	}
	arts, err := runArtifacts(data, source, run)
	if err != nil {
		return nil, err
	}
	if save != "" {
		if err := os.WriteFile(save, data, 0o644); err != nil {
			return nil, err
		}
	}
	return arts, nil
}

// runArtifacts reads data, the artifact list pages that source names, each of whose artifacts
// must be of the run.
func runArtifacts(data []byte, source string, run int64) ([]github.Artifact, error) {
	arts, err := readArtifactPages(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", source, err)
	}
	for _, a := range arts {
		if a.WorkflowRun.ID != run {
			return nil, fmt.Errorf("%s lists artifact %s (%d) of run %d", source, a.Name, a.ID, a.WorkflowRun.ID)
		}
	}
	return arts, nil
}

// forecastArtifacts is the storage of runs' artifacts: each run stores what p's run stored, each
// artifact kept from the run's start for its family's days.
func forecastArtifacts(p artifactPrototype, runs []Run) [2]artifactUsage {
	var use [2]artifactUsage
	for ri := range runs {
		start := runs[ri].Start
		for i, f := range artifactFamilies {
			use[i].Artifacts += p.artifacts[i]
			use[i].keep(p.bytes[i], start, start.AddDate(0, 0, f.days))
		}
	}
	return use
}

// printArtifactForecast writes the lifetime forecast of GitHub's storage of the runs' artifacts
// per merged change, with the assumptions it takes. Retention may extend past the replay window.
func printArtifactForecast(w io.Writer, repo string, p artifactPrototype, runs []Run, merged int) {
	cancelled, forks := 0, 0
	for i := range runs {
		if runs[i].Cancelled() {
			cancelled++
		}
		if runs[i].Fork {
			forks++
		}
	}
	fmt.Fprintf(w, "GitHub's storage of the jobs' artifacts per merged change (over %d merged changes), a lifetime forecast apart from the bucket's cost:\n", merged)
	fmt.Fprintf(w, "  assumed: each of the window's %d pull-request runs and merge-group builds (%d of them cancelled, %d from forks) stores what run %d, the change's own full run, stored for its %d jobs (changes, each entry of the shard plan, browser-report), each job's newest attempt with both its artifacts:",
		len(runs), cancelled, forks, p.run, p.jobs)
	for i, f := range artifactFamilies {
		fmt.Fprintf(w, " %s %d artifacts, %d bytes in all;", f, p.artifacts[i], p.bytes[i])
	}
	fmt.Fprintf(w, " %d artifacts of a job's earlier attempts left out\n", p.older)
	fmt.Fprint(w, "  assumed: GitHub keeps each artifact from its run's start for its family's retention-days in ci.yaml:")
	for _, f := range artifactFamilies {
		fmt.Fprintf(w, " %s %d days;", f, f.days)
	}
	fmt.Fprintf(w, " the selected prototype artifacts' independently stamped created_at and expires_at show those nominal retentions within %s; the window's scheduled and dispatched runs are not counted\n", stampAllowance)
	printArtifactRows(w, repo, forecastArtifacts(p, runs), merged)
}

// artifactRun is one line of --artifact-lists: a run and the file of its saved artifact list.
type artifactRun struct {
	id   int64
	file string
}

func readArtifactRuns(path string) ([]artifactRun, error) {
	lines, err := readList(path, "run", "file")
	if err != nil {
		return nil, err
	}
	runs := make([]artifactRun, 0, len(lines))
	for _, l := range lines {
		id, err := strconv.ParseInt(l.id, 10, 64)
		if err != nil || id <= 0 {
			return nil, fmt.Errorf("%s: the run %q is no run id", path, l.id)
		}
		runs = append(runs, artifactRun{id: id, file: l.path})
	}
	return runs, nil
}

// readRunArtifacts reads run's saved artifact list, each of whose artifacts must be the run's.
func readRunArtifacts(run artifactRun) ([]github.Artifact, error) {
	data, err := os.ReadFile(run.file)
	if errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("its artifact list %s is gone", run.file)
	}
	if err != nil {
		return nil, err
	}
	return runArtifacts(data, run.file, run.id)
}

// artifactReading is the window accrual of the listed artifacts that survive in captured lists.
// Missing runs and deletion history prevent it from establishing the whole window's consumption.
type artifactReading struct {
	use          [2]artifactUsage
	since, until time.Time
	// read counts the runs whose lists were read; unknown holds a line for each run whose list
	// was not, which the sums leave out.
	read    int
	unknown []string
	// outside counts the members kept only outside the window; other, the artifacts of no family;
	// strays names each artifact that takes a family's prefix but is no member.
	outside, other int
	strays         []string
}

// readArtifactStorage counts each listed member's bytes over the overlap of [since, until) with
// [created_at, expires_at). It schedules no future consumption. A run whose metadata cannot be
// read is UNKNOWN, with the reason. Empty lists prove no listed accrual, not zero historical use:
// GitHub's artifact lists provide no deletion timestamps and omit artifacts deleted before capture.
func readArtifactStorage(runs []artifactRun, since, until time.Time) artifactReading {
	r := artifactReading{since: since.UTC(), until: until.UTC()}
	for _, run := range runs {
		arts, err := readRunArtifacts(run)
		if err != nil {
			r.unknown = append(r.unknown, fmt.Sprintf("UNKNOWN run %d: %v", run.id, err))
			continue
		}
		r.read++
		for _, a := range arts {
			i := familyOf(a)
			if i < 0 {
				if takesFamilyPrefix(a.Name) {
					r.strays = append(r.strays, fmt.Sprintf("run %d artifact %s (%d)", run.id, a.Name, a.ID))
				} else {
					r.other++
				}
				continue
			}
			from, to := a.CreatedAt, a.ExpiresAt
			if from.Before(since) {
				from = since
			}
			if to.After(until) {
				to = until
			}
			if !to.After(from) {
				r.outside++
				continue
			}
			r.use[i].Artifacts++
			r.use[i].keep(a.SizeInBytes, from, to)
		}
	}
	return r
}

// print writes window accrual per merged change, its calendar-month divisors and supported bounds.
func (r artifactReading) print(w io.Writer, repo string, merged int) {
	fmt.Fprintf(w, "GitHub's storage of the jobs' artifacts: window accrual [%s, %s), from the runs' artifact lists, apart from the bucket's cost:\n",
		github.Stamp(r.since), github.Stamp(r.until))
	fmt.Fprintf(w, "  required input coverage: all ci.yaml runs created from %s through %s (%d-day lookback, all events); run IDs alone cannot verify that coverage\n",
		github.Stamp(r.since.AddDate(0, 0, -resultsRetentionDays)), github.Stamp(r.until), resultsRetentionDays)
	fmt.Fprintln(w, "  supported lower bound: kept hours of artifacts in lists captured at or after the window's end; an earlier capture cannot establish survival to that end")
	fmt.Fprintln(w, "  UNMEASURED: artifacts deleted before capture, their kept hours and any omitted runs, including later reruns of runs created before the discovery lookback; the lists provide no deletion timestamps, so empty lists do not establish zero historical accrual")
	fmt.Fprintf(w, "runs: %d listed, %d read, %d UNKNOWN (the sums leave them out)\n", r.read+len(r.unknown), r.read, len(r.unknown))
	for _, line := range r.unknown {
		fmt.Fprintln(w, line)
	}
	fmt.Fprintln(w, "  GB-month conversion: divide each month's GB-hours by its full UTC calendar-month hours (1 GB = 2^30 bytes):")
	fmt.Fprintf(w, "  %-7s %18s\n", "month", "hours per GB-month")
	month := time.Date(r.since.Year(), r.since.Month(), 1, 0, 0, 0, 0, time.UTC)
	for month.Before(r.until) {
		next := month.AddDate(0, 1, 0)
		fmt.Fprintf(w, "  %-7s %18.0f\n", month.Format("2006-01"), next.Sub(month).Hours())
		month = next
	}
	fmt.Fprint(w, "  each listed artifact counts only from max(created_at, since) to min(expires_at, until):")
	for i, f := range artifactFamilies {
		fmt.Fprintf(w, " %s %d artifacts;", f, r.use[i].Artifacts)
	}
	fmt.Fprintf(w, " %d listed members with no window overlap and %d of other names, excluded\n", r.outside, r.other)
	for _, s := range r.strays {
		fmt.Fprintf(w, "  not charged: %s takes a family's prefix but has no <job>-<attempt> suffix\n", s)
	}
	fmt.Fprintf(w, "per merged change (over %d merged changes):\n", merged)
	printArtifactRows(w, repo, r.use, merged)
}

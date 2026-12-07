package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/sjawhar/legion/tools/bazelci/github"
)

// The sweep: every ten minutes it brings to the bucket each upload of a ci.yaml run's attempt that
// did not succeed, while that attempt keeps its results artifacts, by starting a new run of the
// upload workflow on refs/heads/main with only the run and the attempt as inputs, and waits for it
// within its own limit. It writes nothing itself: the upload workflow's one writer identity does
// every write.
//
//  1. It lists the upload workflow's runs on main of the last 90 days that ended failure,
//     cancelled, timed_out or startup_failure, and reads each one's source run and attempt from its
//     title (the upload's run-name, "cache upload of run <id> attempt <n>"). A failed run whose
//     title names no run and attempt fails the sweep, named. GitHub records a startup failure of a
//     run that workflow_run started under a workflow of its own, named by the file's path, which
//     this listing never holds: the sweep cannot see that run, and sees only the upload runs that
//     started.
//  2. It leaves a source an upload run of which succeeded after its latest failure, or is queued
//     or running. Such a success is a dispatched run: the upload workflow_run starts is each
//     attempt's first upload run, so it never comes after one of the same source.
//  3. It reads the source run and its attempt, and never dispatches an input the upload refuses
//     whole, by the rule the upload calls itself (github.Client.Source): a run GitHub does not
//     have, another workflow's run, a fork's run, an attempt the run does not have, each named
//     once and left, and an attempt that has not ended, left for a later sweep.
//  4. It reads the source run's artifacts: a source is brought while its attempt keeps an
//     unexpired bazel-results-* artifact, since the failure records come from the results alone; the
//     bazel-cache-* artifacts' state is read and printed apart, and decides nothing.
//  5. It dispatches the upload of each source, then reads the upload workflow's dispatched runs
//     once a poll until each dispatched run ends or its limit comes; it prints its start and each
//     dispatched run's dispatch, start and end.
//  6. It fails, naming each upload that did not succeed within its limit.
//
// Each list of runs is read in windows of creation time that GitHub's cap of 1,000 runs a query
// leaves whole (github.Client.WorkflowRuns).

// uploadTitle is the title of an upload run, which names its source.
var uploadTitle = regexp.MustCompile(`^cache upload of run ([0-9]+) attempt ([0-9]+)$`)

// The conclusions of an upload run the sweep brings again, and the statuses of one that may still
// succeed.
var (
	failedConclusions = []string{"failure", "cancelled", "timed_out", "startup_failure"}
	liveStatuses      = []string{"queued", "in_progress", "waiting", "requested", "pending"}
)

// source is the run and attempt an upload uploads.
type source struct {
	run     int64
	attempt int
}

func (s source) String() string { return fmt.Sprintf("run %d attempt %d", s.run, s.attempt) }

func (s source) title() string { return "cache upload of " + s.String() }

func compareSources(a, b source) int {
	return cmp.Or(cmp.Compare(a.run, b.run), cmp.Compare(a.attempt, b.attempt))
}

func parseTitle(title string) (source, bool) {
	m := uploadTitle.FindStringSubmatch(title)
	if m == nil {
		return source{}, false
	}
	run, err := strconv.ParseInt(m[1], 10, 64)
	attempt, aerr := strconv.Atoi(m[2])
	return source{run: run, attempt: attempt}, err == nil && aerr == nil && run > 0 && attempt > 0
}

type sweepOptions struct {
	repository string
	githubAPI  string
	workflow   string
	ref        string
	limit      time.Duration
	poll       time.Duration
	since      time.Duration
}

func newSweep(stdout io.Writer) *cobra.Command {
	var o sweepOptions
	cmd := &cobra.Command{
		Use:   "bazel-sweep",
		Short: "Bring to the bucket each upload of a ci.yaml run that did not succeed, while its results artifacts last",
		Long: "Start a new run of the upload workflow on refs/heads/<--ref>, with only the run and the attempt, for each upload of the last 90 days that did not succeed and has no later success or live retry, while its attempt keeps a bazel-results-* artifact and is no input the upload refuses whole; wait for each within --limit, and fail naming each that did not succeed and each failed upload run whose title names no run and attempt.\n" +
			"GITHUB_TOKEN reads the runs and their artifacts and dispatches the upload (actions: write).",
		SilenceUsage:  true,
		SilenceErrors: true,
		Args:          usageArgs(cobra.NoArgs),
		RunE: func(cmd *cobra.Command, _ []string) error {
			if o.repository == "" || o.limit <= 0 || o.poll <= 0 {
				return usageError{errors.New("--repository is required, and --limit and --poll are positive")}
			}
			return o.sweep(cmd.Context(), stdout)
		},
	}
	cmd.SetFlagErrorFunc(func(_ *cobra.Command, err error) error { return usageError{err} })
	cmd.CompletionOptions.DisableDefaultCmd = true
	f := cmd.Flags()
	f.StringVar(&o.repository, "repository", os.Getenv("GITHUB_REPOSITORY"), "the repository (owner/name)")
	f.StringVar(&o.githubAPI, "github-api", github.DefaultAPI(), "GitHub's REST API")
	f.StringVar(&o.workflow, "workflow", "cache-upload.yaml", "the upload workflow's file")
	f.StringVar(&o.ref, "ref", "main", "the branch whose upload runs the sweep reads, and whose ref, refs/heads/<branch>, it dispatches the upload on")
	// 27 minutes: the sweep job's timeout-minutes is 30 (the upload's 20 and a runner's wait for
	// it), and the checkout and the build take the rest; the listings count against it.
	f.DurationVar(&o.limit, "limit", 27*time.Minute, "the sweep's own limit, from its start: it stops at it and names each upload that has not succeeded")
	f.DurationVar(&o.poll, "poll", 15*time.Second, "the wait between two reads of the dispatched runs")
	f.DurationVar(&o.since, "since", 90*24*time.Hour, "how far back the sweep lists failed uploads")
	_ = f.MarkHidden("poll")
	return cmd
}

// pending is one upload the sweep dispatched.
type pending struct {
	source     source
	dispatched time.Time
	run        *github.Run
	err        error
	ended      bool
}

// counts are a source attempt's artifacts of one family, by their state.
type counts struct {
	unexpired, expired int
}

func (o sweepOptions) sweep(ctx context.Context, out io.Writer) error {
	logf := func(format string, args ...any) { fmt.Fprintf(out, format+"\n", args...) }
	start := time.Now().UTC()
	logf("sweep started at %s", github.Stamp(start))
	ctx, cancel := context.WithDeadline(ctx, start.Add(o.limit))
	defer cancel()
	gh := github.NewClient(o.githubAPI, o.repository, os.Getenv("GITHUB_TOKEN"))

	since := start.Add(-o.since)
	latest := map[source]time.Time{}
	seen := map[int64]bool{}
	var unnamed []string
	for _, conclusion := range failedConclusions {
		runs, err := gh.WorkflowRuns(ctx, o.workflow, url.Values{"status": {conclusion}, "branch": {o.ref}}, since, time.Now())
		if err != nil {
			return err
		}
		for _, r := range runs {
			seen[r.ID] = true
			if r.HeadBranch != o.ref || r.CreatedAt.Before(since) {
				continue
			}
			s, ok := parseTitle(r.DisplayTitle)
			if !ok {
				unnamed = append(unnamed, fmt.Sprintf("upload run %d (%s) is titled %q, which names no run and attempt", r.ID, conclusion, r.DisplayTitle))
				continue
			}
			if r.CreatedAt.After(latest[s]) {
				latest[s] = r.CreatedAt
			}
		}
	}
	slices.Sort(unnamed)
	for _, u := range unnamed {
		logf("%s: the sweep cannot bring it", u)
	}
	if len(latest) == 0 {
		logf("no upload on %s that names its source failed since %s: nothing to bring", o.ref, github.Stamp(since))
		return failure(unnamed, nil)
	}
	earliest := start
	for _, at := range latest {
		if at.Before(earliest) {
			earliest = at
		}
	}
	later := map[source][]github.Run{}
	queries := []url.Values{{"status": {"success"}, "event": {"workflow_dispatch"}, "branch": {o.ref}}}
	for _, status := range liveStatuses {
		queries = append(queries, url.Values{"status": {status}, "branch": {o.ref}})
	}
	for _, q := range queries {
		runs, err := gh.WorkflowRuns(ctx, o.workflow, q, earliest, time.Now())
		if err != nil {
			return err
		}
		for _, r := range runs {
			seen[r.ID] = true
			if s, ok := parseTitle(r.DisplayTitle); ok && r.HeadBranch == o.ref {
				later[s] = append(later[s], r)
			}
		}
	}
	var todo []source
	for _, s := range slices.SortedFunc(maps.Keys(latest), compareSources) {
		if o.recovered(logf, s, latest[s], later[s]) {
			continue
		}
		dispatchable, err := o.dispatchable(ctx, gh, logf, s)
		if err != nil {
			return err
		}
		if !dispatchable {
			continue
		}
		artifacts, err := gh.Artifacts(ctx, s.run)
		if err != nil {
			return err
		}
		var results, caches counts
		for _, a := range artifacts {
			for family, c := range map[string]*counts{github.ResultsPrefix: &results, github.CachePrefix: &caches} {
				if m, ok := github.ParseMember(a, family); ok && m.Attempt == s.attempt {
					if a.Expired {
						c.expired++
					} else {
						c.unexpired++
					}
				}
			}
		}
		logf("%s: %d results artifacts unexpired, %d expired; %d cache artifacts unexpired, %d expired", s, results.unexpired, results.expired, caches.unexpired, caches.expired)
		switch {
		case results.unexpired > 0:
			todo = append(todo, s)
		case results.expired > 0:
			logf("%s: its results artifacts have expired: no failure record of it is left to bring", s)
		default:
			logf("%s: it has no results artifact: nothing to upload", s)
		}
	}
	if len(todo) == 0 {
		logf("nothing to bring")
		return failure(unnamed, nil)
	}

	var dispatched []*pending
	for _, s := range todo {
		p := &pending{source: s, dispatched: time.Now().UTC()}
		p.err = gh.Dispatch(ctx, o.workflow, "refs/heads/"+o.ref, map[string]string{"run_id": strconv.FormatInt(s.run, 10), "attempt": strconv.Itoa(s.attempt)})
		if p.err != nil {
			logf("the dispatch of the upload of %s failed: %v", s, p.err)
		} else {
			logf("dispatched the upload of %s at %s", s, github.Stamp(p.dispatched))
		}
		dispatched = append(dispatched, p)
	}
	o.wait(ctx, gh, logf, dispatched, seen)

	var failed []string
	for _, p := range dispatched {
		switch {
		case p.err != nil:
			failed = append(failed, fmt.Sprintf("%s: its dispatch failed: %v", p.source.title(), p.err))
		case p.run == nil:
			failed = append(failed, fmt.Sprintf("%s (no upload run of the dispatch seen) did not end within the sweep's limit of %s", p.source.title(), o.limit))
		case !p.ended:
			failed = append(failed, fmt.Sprintf("%s (upload run %d, %s) did not end within the sweep's limit of %s", p.source.title(), p.run.ID, p.run.Status, o.limit))
		case p.run.Conclusion != "success":
			failed = append(failed, fmt.Sprintf("%s (upload run %d: %s)", p.source.title(), p.run.ID, p.run.Conclusion))
		}
	}
	if err := failure(unnamed, failed); err != nil {
		return err
	}
	logf("the sweep brought %d uploads to the bucket", len(dispatched))
	return nil
}

// failure is the sweep's failure that names each failed upload run whose title names no source
// and each upload it could not bring, or nil where there is neither.
func failure(unnamed, failed []string) error {
	var parts []string
	if len(unnamed) > 0 {
		parts = append(parts, fmt.Sprintf("%d failed upload run(s) name no run and attempt, so the sweep cannot bring them:\n  %s", len(unnamed), strings.Join(unnamed, "\n  ")))
	}
	if len(failed) > 0 {
		parts = append(parts, fmt.Sprintf("the sweep could not bring %d upload(s) to the bucket:\n  %s", len(failed), strings.Join(failed, "\n  ")))
	}
	if len(parts) == 0 {
		return nil
	}
	return errors.New(strings.Join(parts, "\n"))
}

// dispatchable reads the source run and its attempt, and says whether the upload takes a dispatch
// of it, by the upload's own rule (github.Client.Source): it names once and leaves an input the
// upload refuses whole, and leaves an attempt that has not ended to a later sweep. It answers an
// error where GitHub did not answer, or answered with another error.
func (o sweepOptions) dispatchable(ctx context.Context, gh *github.Client, logf func(string, ...any), s source) (bool, error) {
	_, _, err := gh.Source(ctx, s.run, s.attempt)
	var refusal *github.Refusal
	switch {
	case errors.As(err, &refusal) && refusal.Unended:
		logf("%s: %s: left for a later sweep", s, refusal.Why)
	case errors.As(err, &refusal):
		logf("%s: %s: never dispatched", s, refusal.Why)
	case err != nil:
		return false, err
	}
	return err == nil, nil
}

// recovered says a source needs no new upload: an upload run of it succeeded after its latest
// failure, or one is queued or running.
func (o sweepOptions) recovered(logf func(string, ...any), s source, failedAt time.Time, later []github.Run) bool {
	for _, r := range later {
		switch {
		case r.Status != "completed":
			logf("%s: upload run %d of it is %s: left to it", s, r.ID, r.Status)
			return true
		case r.Conclusion == "success" && r.CreatedAt.After(failedAt):
			logf("%s: recovered by upload run %d, which succeeded after the failure of %s", s, r.ID, github.Stamp(failedAt))
			return true
		}
	}
	return false
}

// wait reads the dispatched uploads until each ended or the context ends.
func (o sweepOptions) wait(ctx context.Context, gh *github.Client, logf func(string, ...any), dispatched []*pending, seen map[int64]bool) {
	var first time.Time
	for _, p := range dispatched {
		if p.err == nil && (first.IsZero() || p.dispatched.Before(first)) {
			first = p.dispatched
		}
	}
	for {
		open := false
		for _, p := range dispatched {
			open = open || p.err == nil && !p.ended
		}
		if !open {
			return
		}
		o.read(ctx, gh, logf, dispatched, seen, first)
		timer := time.NewTimer(o.poll)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// read lists the upload workflow's dispatched runs once: it finds the run of each dispatch that
// has none yet, the earliest dispatched run with its title that the sweep had not seen before, and
// takes each found run's state from the same list.
func (o sweepOptions) read(ctx context.Context, gh *github.Client, logf func(string, ...any), dispatched []*pending, seen map[int64]bool, first time.Time) {
	runs, err := gh.WorkflowRuns(ctx, o.workflow, url.Values{"event": {"workflow_dispatch"}, "branch": {o.ref}}, first.Add(-time.Minute), time.Now())
	if err != nil {
		if ctx.Err() == nil {
			logf("the list of dispatched upload runs failed, read again later: %v", err)
		}
		return
	}
	slices.SortFunc(runs, func(a, b github.Run) int { return cmp.Compare(a.ID, b.ID) })
	for _, p := range dispatched {
		if p.err != nil || p.ended {
			continue
		}
		var run *github.Run
		for i := range runs {
			r := &runs[i]
			switch {
			case p.run != nil && r.ID == p.run.ID:
				run = r
			case p.run == nil && !seen[r.ID] && r.DisplayTitle == p.source.title() && !r.CreatedAt.Before(p.dispatched.Add(-time.Minute)):
				seen[r.ID] = true
				run = r
				started := r.RunStartedAt
				if started.IsZero() {
					started = r.CreatedAt
				}
				logf("upload run %d of %s started at %s", r.ID, p.source, github.Stamp(started))
			default:
				continue
			}
			break
		}
		if run == nil {
			continue
		}
		p.run = run
		if run.Status == "completed" {
			p.ended = true
			logf("upload run %d of %s ended at %s: %s", run.ID, p.source, github.Stamp(run.UpdatedAt), run.Conclusion)
		}
	}
}

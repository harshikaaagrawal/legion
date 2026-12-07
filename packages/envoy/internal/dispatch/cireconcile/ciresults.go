package cireconcile

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/delivery"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/githubreads"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/specresults"
)

// CIResultsRetention is how far back the listing of the runs of the two CI-results workflows from
// its watermark reaches at most, the watermark's floor (readRunsOf): the 7 days each job of
// ci-results.yaml keeps its report artifact after it uploads it, past which a read of a run no
// attempt re-ran finds no report to record.
const CIResultsRetention = 7 * 24 * time.Hour

// CIResultsRerunLimit is how long after a run's creation GitHub lets it be re-run: "You can re-run
// a workflow run, all failed jobs in a workflow run, or specific jobs in a workflow run up to 30
// days after its initial run" (GitHub's Re-running workflows and jobs). The listing filters runs
// by their creation time, which a re-run keeps, and the re-run uploads a fresh report, kept
// CIResultsRetention from that upload, so a run re-run on its eighth day has a report to record
// that no listing of CIResultsRetention lists: a sweep lists it (CIResultsSweepReach).
const CIResultsRerunLimit = 30 * 24 * time.Hour

// CIResultsRunTimeLimit is the longest one attempt of a run can last: GitHub's Actions limits give
// a workflow run's run time as "35 days / workflow run. If a workflow run reaches this limit, the
// workflow run is cancelled. This period includes execution duration, and time spent on waiting
// and approval." They do not say whether a re-run attempt starts that period again, so the sweep
// takes the worst case: an attempt ends, and its jobs upload their reports, up to this long after
// it starts, a re-run started on the last day of its run's CIResultsRerunLimit among them
// (CIResultsSweepReach).
const CIResultsRunTimeLimit = 35 * 24 * time.Hour

// CIResultsSweepReach is how far back a sweep lists those runs (readRunsOf): the longest a run can
// hold a fresh report after its creation. A re-run starts up to CIResultsRerunLimit after the
// run's creation and ends up to CIResultsRunTimeLimit after it starts, and each of its jobs'
// reports is kept CIResultsRetention after its upload, so a run can hold a report to record until
// 72 days after its creation, which only a sweep lists where the attempt's workflow_run event was
// lost. A sweep of CIResultsRerunLimit alone would never list a re-run that started just before
// that limit and completed after it, and would lose one it saw running once its resume position
// fell behind that limit.
const CIResultsSweepReach = CIResultsRerunLimit + CIResultsRunTimeLimit + CIResultsRetention

// CIResultsReadsPerPass is the most CI-results runs one pass reads from GitHub (readRun): a read is
// several requests, so the first pass after a restart, which sweeps CIResultsSweepReach of runs no
// read may be recorded of, would spend the App's shared budget on them alone. A run whose read is
// recorded costs no request and is not counted. The runs the cap leaves are the next pass's: the
// watermark, and a sweep's resume position, stop at the first of them (readRunsOf).
const CIResultsReadsPerPass = 100

// CIResultsSweepInterval is how often a listing sweeps, starting at CIResultsSweepReach ago rather
// than at its watermark (readRunsOf): a re-run of a run keeps the run's creation time, so a later
// attempt of a run created before the watermark, whose workflow_run event was lost, is listed only
// by such a sweep, for as long as the attempt's report can be fresh. A process's first listing of
// each workflow of each repository is one, and the interval runs from the pass in which a sweep
// finished its range.
const CIResultsSweepInterval = 24 * time.Hour

// ciResultsRunsPerWindow is the most runs one window of a listing holds before the listing halves
// it (delivery.ListWorkflowRuns's maxRuns): one page of the listing. A small window keeps the
// listing's newest window, from whose start the next pass lists where this one read every run
// (readRunsOf), a page or so, so a pass lists little more than the runs created since the pass
// before; the cost is a page for each window the first listing of a process halves.
const ciResultsRunsPerWindow = 10

// ciResultsPaths is the two workflow files a pass lists the runs of, in the order it lists them.
var ciResultsPaths = [...]string{contracts.CIResultsPushPath, contracts.CIResultsPath}

// errRunsEnded ends a listing's walk (delivery.ListWorkflowRuns) where the pass's bound or a rate
// limit ended the pass: before a page, or at a run the visit reached. errRunsCapped ends it after
// the window in which CIResultsReadsPerPass first left a run unread.
var (
	errRunsEnded  = errors.New("the CI reconcile pass ended in a listing of CI-results runs")
	errRunsCapped = errors.New("the CI reconcile pass read as many CI-results runs as one pass reads")
)

// ciRunsKey is one workflow's runs of one repository, whose listing a pass keeps the state of
// (Reconciler.ciRuns).
type ciRunsKey struct {
	repository, path string
}

// ciRunsListing is what a process keeps of the listings of one workflow's runs of one repository:
// from, the watermark, the creation time the next listing starts at outside a sweep (advance);
// resume, the creation time an unfinished sweep goes on from (sweepTo), zero where none is
// unfinished; and sweptAt, when a sweep last finished its range (CIResultsSweepInterval), zero
// before the process's first has.
type ciRunsListing struct {
	from, resume, sweptAt time.Time
}

// readCIResultsRuns reads each CI-results run an event missed, once the pass has taken up its heads.
// For each repository a project defaults to (projectDefaults), under the name it has now, by the
// rename pairs the reader of CI-results runs was built with (delivery.CIResults.Renames), it lists
// the runs of each of the two CI-results workflows created at or after that listing's watermark,
// never before CIResultsRetention ago, or, once each CIResultsSweepInterval, from
// CIResultsSweepReach ago, the longest a run can hold a fresh report after its creation, a sweep a
// later pass goes on with from where it stopped (readRunsOf), and reads each completed run whose
// latest attempt no read is recorded of (specresults.ReadOf) with that reader
// (delivery.CIResults.Read), for the first project by key that defaults to the repository
// (specresults.DefaultRepositoryProjects), asked under the same pairs: the read refuses a run of a
// repository two projects default to, naming them. It reads at most CIResultsReadsPerPass runs,
// and lists nothing more once it has.
//
// Each page of a listing and each read is held as a head's read is: the pass's bound ends it where
// it stands (cutShort), a limit in force on the App before it, or one GitHub answers it with, ends
// the pass at the listing or the run it reached, and the pass leaves its pace before each (pace). A
// run it did not reach is the next pass's. A listing or a read that fails otherwise is named at WARN
// and noted on the pass's attempt (githubreads), and the pass goes on with the next. It answers the
// limit that ended the pass, with where.
func (r *Reconciler) readCIResultsRuns(ctx context.Context, c *counts) (*stop, string) {
	if r.CIResults == nil {
		return nil, ""
	}
	defaults, err := projectDefaults(ctx, r)
	if err != nil {
		if !r.cutShort(ctx, c) {
			r.Logger.Warn("ci reconcile read no default repositories to list the CI-results runs of", "error", err)
		}
		return nil, ""
	}
	renames := r.CIResults.Renames()
	until := r.clock()
	for _, repository := range namesNow(renames, defaults) {
		projects, err := specresults.DefaultRepositoryProjects(ctx, r.Pool, renames, repository)
		if err != nil {
			if !r.cutShort(ctx, c) {
				r.Logger.Warn("ci reconcile read no projects to read the CI-results runs of a repository for", "repository", repository, "error", err)
			}
			return nil, ""
		}
		if len(projects) == 0 {
			continue
		}
		owner, name, err := refs.SplitGitHubRepo(repository)
		if err != nil {
			r.Logger.Warn("ci reconcile lists no CI-results runs of a repository whose name GitHub does not allow", "repository", repository, "error", err)
			continue
		}
		for _, path := range ciResultsPaths {
			if c.runsRead >= CIResultsReadsPerPass {
				return nil, ""
			}
			if at, where, ended := r.readRunsOf(ctx, c, projects[0], owner, name, path, until); ended {
				return at, where
			}
		}
	}
	return nil, ""
}

// namesNow is each of defaults, the repositories projects default to as their rows store them,
// under the name its repository has now (renames), lowercased, each once, in order: a row a build
// before the rename pass stored under an old name lists the repository's runs under its new one,
// once.
func namesNow(renames refs.Renames, defaults []string) []string {
	names := make([]string, 0, len(defaults))
	for _, repository := range defaults {
		names = append(names, strings.ToLower(renames.Canonical(repository)))
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// readRunsOf lists the runs of path of owner/name created from the listing's watermark, or from
// CIResultsRetention before until where the watermark is earlier or the process has none, to
// until, and reads each completed one whose latest attempt no read is recorded of, for project
// (readCIResultsRuns); a sweep starts the listing earlier (below). ended reports that the pass ends
// here: at its bound, or at the limit at, where.
//
// The listing walks its windows oldest first (delivery.ListWorkflowRuns), and reads each window's
// runs oldest first, so the runs a pass did not reach are all newer than those it read. After each
// window it finished it moves the watermark on (advance): to the creation time of the oldest run it
// has seen that it did not finish, one not completed, one whose read was pending or failed, or one
// CIResultsReadsPerPass left unread, so the next pass lists that run again; and where it finished
// every run it has seen, to the start of the window it just finished, so the next pass lists the
// newest window again and a run GitHub lists late in it is not missed. A window the pass's bound or
// a rate limit cut short moves nothing, so the next pass goes on from the last window this one
// finished; the window in which CIResultsReadsPerPass first left a run unread is the last it lists,
// so the watermark stops at that run, the oldest the cap left.
//
// A sweep lists from earlier, once each CIResultsSweepInterval: from CIResultsSweepReach before
// until, since a later attempt of a run created before the watermark keeps that run's creation
// time, so it is listed by a sweep alone, and its read is the latest attempt's; a re-run started
// on the last day GitHub lets the run be re-run, CIResultsRerunLimit after its creation, can
// complete and upload a fresh report up to CIResultsRunTimeLimit after it starts, and the report
// is kept CIResultsRetention from then. After each window it finished the sweep moves its own
// resume position on (sweepTo), to the oldest run it saw and did not finish, as the watermark
// moves, or to the end of that window where it finished every run it saw, never back and never
// before CIResultsSweepReach ago, so a sweep that saw such an attempt running lists it again until
// it completes. The sweep is done only once that position reaches where the listing from the
// watermark started, the runs from there on being the watermark's; the interval to the next sweep
// runs from then. Until then each pass's listing starts at the position, so a sweep the pass's
// bound, a rate limit or the cap cut short, or one that left a run pending or unread after a
// failed read, goes on from where it stopped before the runs from the watermark. The watermark,
// the position and the sweep's time are held in memory alone: a process's first listing, a new
// holder of the lease's among them, is a sweep, and lists every run of CIResultsSweepReach again.
func (r *Reconciler) readRunsOf(ctx context.Context, c *counts, project, owner, name, path string, until time.Time) (at *stop, where string, ended bool) {
	repository := owner + "/" + name
	listing := "the listing of the " + path + " runs of " + repository
	key := ciRunsKey{repository: repository, path: path}
	state := r.ciRuns[key]
	// ordinary is where the listing starts outside a sweep, and where a sweep's range ends: the
	// watermark, never before CIResultsRetention ago. A sweep starts before it, at its resume
	// position or, for a new one, at CIResultsSweepReach ago, and never before that.
	ordinary := laterOf(state.from, until.Add(-CIResultsRetention))
	sweep := !state.resume.IsZero() || state.sweptAt.IsZero() || until.Sub(state.sweptAt) >= CIResultsSweepInterval
	since := ordinary
	if sweep {
		since = laterOf(state.resume, until.Add(-CIResultsSweepReach))
	}
	// windowStart is the start of the window the listing visits next: since for the first, and for
	// each window after it the end of the window before, which is a second before the window's own
	// start (walkWindowed starts each window a second after the one before ends), so the watermark
	// never passes a run of the window.
	windowStart := since
	// open is the creation time of the oldest run the listing has seen and not finished, zero for
	// none. capped is how many runs the cap had left before this listing.
	var open time.Time
	capped := c.runsCapped
	err := delivery.ListWorkflowRuns(ctx, r.GitHub, owner, name, path, since, until, ciResultsRunsPerWindow, func() error {
		if r.cutShort(ctx, c) {
			ended = true
			return errRunsEnded
		}
		if limit := r.limited(ctx, githubapp.AppScope); limit != nil {
			at, where, ended = limit, listing, true
			return errRunsEnded
		}
		r.pace(ctx, c)
		c.runCalls++
		c.runPages++
		return nil
	}, func(windowUntil time.Time, runs []delivery.FetchedRun) error {
		slices.SortStableFunc(runs, func(a, b delivery.FetchedRun) int { return a.CreatedAt.Compare(b.CreatedAt) })
		for _, run := range runs {
			if run.Status != "completed" {
				open = earlierOf(open, run.CreatedAt)
				continue
			}
			c.runsListed++
			// GitHub names every run's attempt; one it named none of is its first.
			attempt := int64(1)
			if run.RunAttempt != nil {
				attempt = int64(*run.RunAttempt)
			}
			finished, limit, runWhere, stopped := r.readRun(ctx, c, project, specresults.RunKey{Repository: repository, RunID: run.RunID, Attempt: attempt})
			if stopped {
				at, where, ended = limit, runWhere, true
				return errRunsEnded
			}
			if !finished {
				open = earlierOf(open, run.CreatedAt)
			}
		}
		r.advance(key, since, open, windowStart)
		if sweep {
			sweep = !r.sweepTo(key, ordinary, open, windowUntil, until)
		}
		if c.runsCapped > capped {
			return errRunsCapped
		}
		windowStart = windowUntil
		return nil
	})
	if err == nil || errors.Is(err, errRunsEnded) || errors.Is(err, errRunsCapped) {
		return at, where, ended
	}
	if limit := r.stopAt(err, githubapp.AppScope); limit != nil {
		return limit, listing, true
	}
	if r.cutShort(ctx, c) {
		return nil, "", true
	}
	if noRunsListed(err) {
		return nil, "", false
	}
	githubreads.NoteFailure(ctx, err)
	r.Logger.Warn("ci reconcile listed no CI-results runs of a workflow", "repository", repository, "path", path, "error", err)
	return nil, "", false
}

// advance moves key's watermark on after a listing from since finished a window (readRunsOf): to
// open, the creation time of the oldest run the listing saw and did not finish, or to windowStart,
// the start of the window it finished, where it finished every run it saw. It never moves the
// watermark back, nor below since, where the listing started.
func (r *Reconciler) advance(key ciRunsKey, since, open, windowStart time.Time) {
	from := windowStart
	if !open.IsZero() {
		from = open
	}
	from = laterOf(from, since)
	if state := r.ciRuns[key]; from.After(state.from) {
		state.from = from
		remember(&r.ciRuns, key, state)
	}
}

// sweepTo moves key's sweep on after its listing finished a window that ends at windowUntil
// (readRunsOf): its resume position goes to open, the creation time of the oldest run the listing
// saw and did not finish, or, where it finished every run it saw, to windowUntil. Neither is
// before the listing's start, the position it resumed from or CIResultsSweepReach before now,
// whichever is later, so the position never moves back and never before the sweep's reach. Once
// the position reaches ordinary, where the listing from the watermark started, the sweep has
// finished its range: it holds no position and is recorded as swept at now, and sweepTo answers
// that it has.
func (r *Reconciler) sweepTo(key ciRunsKey, ordinary, open, windowUntil, now time.Time) (finished bool) {
	resume := windowUntil
	if !open.IsZero() {
		resume = open
	}
	state := r.ciRuns[key]
	if finished = !resume.Before(ordinary); finished {
		state.resume, state.sweptAt = time.Time{}, now
	} else {
		state.resume = resume
	}
	remember(&r.ciRuns, key, state)
	return finished
}

// laterOf is the later of a and b.
func laterOf(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// earlierOf is the earlier of a and b, where a zero a is none.
func earlierOf(a, b time.Time) time.Time {
	if a.IsZero() || b.Before(a) {
		return b
	}
	return a
}

// noRunsListed reports whether err, a listing's failure, says the repository has no run of the
// workflow to list, which is no failure of the pass: GitHub's 404, its answer for a workflow file
// the repository does not hold, as every repository a project defaults to but one whose CI runs the
// two workflows does not, and the App installed on no repository of its owner
// (githubapp.ErrNoInstallation), which checkApp names at WARN once an hour.
func noRunsListed(err error) bool {
	var status *githubapp.StatusError
	return errors.Is(err, githubapp.ErrNoInstallation) || errors.As(err, &status) && status.Status == http.StatusNotFound
}

// readRun reads the latest attempt key names of one listed run for project, unless a read of it
// is recorded already (specresults.ReadOf), which costs no request, or the pass has read
// CIResultsReadsPerPass runs already, which leaves it to the next pass; and it counts what the read
// did. finished reports that the run needs no later read: its read is recorded, before or by this
// one. stopped reports that the pass ends at the run: at its bound, or at the limit at, where.
func (r *Reconciler) readRun(ctx context.Context, c *counts, project string, key specresults.RunKey) (finished bool, at *stop, where string, stopped bool) {
	_, found, err := specresults.ReadOf(ctx, r.Pool, key)
	switch {
	case err != nil:
		if r.cutShort(ctx, c) {
			return false, nil, "", true
		}
		c.runsFailed++
		r.Logger.Warn("ci reconcile did not read whether a CI-results run's read is recorded",
			"repository", key.Repository, "run_id", key.RunID, "attempt", key.Attempt, "error", err)
		return false, nil, "", false
	case found:
		return true, nil, "", false
	case c.runsRead >= CIResultsReadsPerPass:
		c.runsCapped++
		return false, nil, "", false
	}
	run := fmt.Sprintf("run %d attempt %d of %s", key.RunID, key.Attempt, key.Repository)
	if r.cutShort(ctx, c) {
		return false, nil, "", true
	}
	if at := r.limited(ctx, githubapp.AppScope); at != nil {
		return false, at, run, true
	}
	r.pace(ctx, c)
	c.runCalls++
	read, err := r.CIResults.Read(ctx, project, key)
	if err != nil {
		if at := r.stopAt(err, githubapp.AppScope); at != nil {
			return false, at, run, true
		}
		if r.cutShort(ctx, c) {
			return false, nil, "", true
		}
		c.runsRead++
		c.runsFailed++
		githubreads.NoteFailure(ctx, err)
		r.Logger.Warn("ci reconcile did not read a CI-results run; the next pass reads it again",
			"repository", key.Repository, "run_id", key.RunID, "attempt", key.Attempt, "project", project, "error", err)
		return false, nil, "", false
	}
	c.runsRead++
	switch read.Outcome {
	case specresults.ReadRecorded:
		c.runsRecorded++
	case specresults.ReadRefused:
		c.runsRefused++
	case delivery.CIRunPending:
		c.runsPending++
		return false, nil, "", false
	}
	return true, nil, "", false
}

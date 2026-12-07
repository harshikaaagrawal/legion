package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/sjawhar/legion/tools/bazelci/internal/shell"
)

// Run is one recorded ci.yaml run: a pull-request run or a merge-group build.
type Run struct {
	ID      int64
	Event   string
	Attempt int
	HeadSHA string
	// BaseSHA is the commit a merge-group build builds on, the last part of its head branch
	// (gh-readonly-queue/<branch>/pr-<number>-<base>): main's head or the build ahead's head.
	BaseSHA string
	// PR is the pull request: a merge-group build's from its head branch, a pull-request run's
	// from pull_requests (0 where GitHub gives none).
	PR int
	// Start is run_started_at (the latest attempt's start) and End is updated_at.
	Start, End time.Time
	Status     string
	Conclusion string
	// Fork says the head is in another repository: the run has no remote cache, so it neither
	// reads nor writes the cache.
	Fork bool

	// The rest comes from git (mapRuns), or from a test.

	// Mapped says Base, Tree and Change are known.
	Mapped bool
	// Merged says a merge-group build's head is a commit of main.
	Merged bool
	// Base is the tree of the main commit the run's tree starts from, which the runs of that
	// commit share; nil is the window's base.
	Base *Tree
	// Tree holds the run's own files over Base: each path whose content differs, with its blob
	// ("" where the run's tree has no file there). A path in neither holds the window's base's.
	Tree map[string]string
	// Change is the run's own change: a pull request's files against its merge base, a
	// merge-group build's files against its base.
	Change []string
}

// Tree is a main commit's tree: each path whose content differs from the window's base, with
// its blob ("" where the commit has no file there).
type Tree struct {
	Commit string
	Files  map[string]string
}

const (
	eventPullRequest = "pull_request"
	eventMergeGroup  = "merge_group"
)

// Cancelled says the run stopped at its recorded end.
func (r *Run) Cancelled() bool { return r.Conclusion == "cancelled" }

type runsPage struct {
	TotalCount   *int        `json:"total_count"`
	WorkflowRuns []githubRun `json:"workflow_runs"`
}

type githubRun struct {
	ID           int64     `json:"id"`
	Event        string    `json:"event"`
	RunAttempt   int       `json:"run_attempt"`
	HeadSHA      string    `json:"head_sha"`
	HeadBranch   string    `json:"head_branch"`
	Status       string    `json:"status"`
	Conclusion   *string   `json:"conclusion"`
	CreatedAt    time.Time `json:"created_at"`
	RunStartedAt time.Time `json:"run_started_at"`
	UpdatedAt    time.Time `json:"updated_at"`
	PullRequests []struct {
		Number int `json:"number"`
	} `json:"pull_requests"`
	Repository struct {
		FullName string `json:"full_name"`
	} `json:"repository"`
	HeadRepository *struct {
		FullName string `json:"full_name"`
	} `json:"head_repository"`
}

// ReadRunPages reads what `gh api --paginate` prints for a workflow's runs: one or more pages
// of GitHub's list-runs answer ({"total_count": n, "workflow_runs": [...]}), one after another.
func ReadRunPages(r io.Reader) ([]Run, error) {
	dec := json.NewDecoder(r)
	var runs []Run
	for page := 0; ; page++ {
		var p runsPage
		if err := dec.Decode(&p); err != nil {
			if errors.Is(err, io.EOF) {
				return runs, nil
			}
			return nil, fmt.Errorf("page %d: %w", page, err)
		}
		if p.TotalCount == nil {
			return nil, fmt.Errorf("page %d: no total_count, so it is no page of GitHub's list of workflow runs", page)
		}
		for _, g := range p.WorkflowRuns {
			run, err := g.run()
			if err != nil {
				return nil, fmt.Errorf("page %d: run %d: %w", page, g.ID, err)
			}
			runs = append(runs, run)
		}
	}
}

func (g githubRun) run() (Run, error) {
	r := Run{ID: g.ID, Event: g.Event, Attempt: g.RunAttempt, HeadSHA: g.HeadSHA, Start: g.RunStartedAt, End: g.UpdatedAt, Status: g.Status}
	if r.Start.IsZero() {
		r.Start = g.CreatedAt
	}
	if g.Conclusion != nil {
		r.Conclusion = *g.Conclusion
	}
	if g.HeadRepository != nil && g.HeadRepository.FullName != g.Repository.FullName {
		r.Fork = true
	}
	switch r.Event {
	case eventMergeGroup:
		pr, base, err := queueBranch(g.HeadBranch)
		if err != nil {
			return Run{}, err
		}
		r.PR, r.BaseSHA = pr, base
	case eventPullRequest:
		if len(g.PullRequests) > 0 {
			r.PR = g.PullRequests[0].Number
		}
	}
	return r, nil
}

// queueBranch reads a merge-group build's head branch, gh-readonly-queue/<branch>/pr-<n>-<base>.
func queueBranch(b string) (pr int, base string, err error) {
	i := strings.LastIndex(b, "/pr-")
	if !strings.HasPrefix(b, "gh-readonly-queue/") || i < 0 {
		return 0, "", fmt.Errorf("head branch %q is no merge queue branch (gh-readonly-queue/<branch>/pr-<number>-<base>)", b)
	}
	num, sha, ok := strings.Cut(b[i+len("/pr-"):], "-")
	n, perr := strconv.Atoi(num)
	if !ok || perr != nil || len(sha) != 40 {
		return 0, "", fmt.Errorf("head branch %q is no merge queue branch (gh-readonly-queue/<branch>/pr-<number>-<base>)", b)
	}
	return n, sha, nil
}

// ReadRunFiles reads saved pages from each file.
func ReadRunFiles(paths []string) ([]Run, error) {
	var runs []Run
	for _, p := range paths {
		f, err := os.Open(p)
		if err != nil {
			return nil, err
		}
		rs, err := ReadRunPages(f)
		f.Close()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
		runs = append(runs, rs...)
	}
	return runs, nil
}

// runsURL is the list of the workflow's runs of one event created in [from, to), perPage a page.
func runsURL(repo, workflow, event string, from, to time.Time, perPage int) string {
	return fmt.Sprintf("repos/%s/actions/workflows/%s/runs?event=%s&created=%s..%s&per_page=%d",
		repo, workflow, event, from.UTC().Format(time.RFC3339), to.Add(-time.Second).UTC().Format(time.RFC3339), perPage)
}

// listLimit is the most runs GitHub lists for a filter by created; the rest it drops unsaid.
const listLimit = 1000

func gh(ctx context.Context, stderr io.Writer, args ...string) ([]byte, error) {
	quoted := make([]string, len(args))
	for i, a := range args {
		quoted[i] = shell.Quote(a)
	}
	fmt.Fprintf(stderr, "gh %s\n", strings.Join(quoted, " "))
	var out, errOut bytes.Buffer
	cmd := exec.CommandContext(ctx, "gh", args...)
	cmd.Stdout, cmd.Stderr = &out, &errOut
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("gh %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(errOut.String()))
	}
	return out.Bytes(), nil
}

// FetchRuns reads the runs of each event with `gh api`, a day at a time. GitHub lists at most
// 1,000 runs for a filter by created, and a day can hold more pull-request runs, so it first
// reads a window's total_count (one run a page, one call) and halves a window that holds 1,000
// or more; a window under that it reads whole, 100 a page, with --paginate. Where save is not
// nil, it writes there each page as GitHub gave it, which --runs reads back.
func FetchRuns(ctx context.Context, repo, workflow string, since, until time.Time, save, stderr io.Writer) ([]Run, error) {
	var runs []Run
	var window func(event string, from, to time.Time) error
	window = func(event string, from, to time.Time) error {
		out, err := gh(ctx, stderr, "api", runsURL(repo, workflow, event, from, to, 1), "--jq", ".total_count")
		if err != nil {
			return err
		}
		total, err := strconv.Atoi(strings.TrimSpace(string(out)))
		if err != nil {
			return fmt.Errorf("total_count %q: %w", out, err)
		}
		if total >= listLimit && to.Sub(from) > 2*time.Second {
			mid := from.Add(to.Sub(from) / 2).Truncate(time.Second)
			if err := window(event, from, mid); err != nil {
				return err
			}
			return window(event, mid, to)
		}
		if total == 0 {
			return nil
		}
		url := runsURL(repo, workflow, event, from, to, 100)
		if out, err = gh(ctx, stderr, "api", "--paginate", url); err != nil {
			return err
		}
		rs, err := ReadRunPages(bytes.NewReader(out))
		if err != nil {
			return fmt.Errorf("gh api %s: %w", url, err)
		}
		if len(rs) >= listLimit {
			return fmt.Errorf("gh api %s: %d runs, and GitHub lists at most %d for a filter by created: some are missing", url, len(rs), listLimit)
		}
		if save != nil {
			if _, err := save.Write(out); err != nil {
				return err
			}
		}
		runs = append(runs, rs...)
		return nil
	}
	for _, event := range []string{eventPullRequest, eventMergeGroup} {
		for from := since; from.Before(until); from = from.Add(24 * time.Hour) {
			to := from.Add(24 * time.Hour)
			if to.After(until) {
				to = until
			}
			if err := window(event, from, to); err != nil {
				return nil, err
			}
		}
	}
	return runs, nil
}

// selectRuns keeps the completed pull-request runs and merge-group builds that started in
// [since, until), once each, ordered by start; it returns the count of each kind it dropped.
func selectRuns(all []Run, since, until time.Time) (runs []Run, otherEvent, notCompleted, outside int) {
	seen := map[int64]bool{}
	for _, r := range all {
		switch {
		case seen[r.ID]:
			continue
		case r.Event != eventPullRequest && r.Event != eventMergeGroup:
			otherEvent++
		case r.Status != "completed":
			notCompleted++
		case !since.IsZero() && r.Start.Before(since) || !until.IsZero() && !r.Start.Before(until):
			outside++
		default:
			runs = append(runs, r)
		}
		seen[r.ID] = true
	}
	slices.SortStableFunc(runs, func(a, b Run) int {
		if c := a.Start.Compare(b.Start); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return runs, otherEvent, notCompleted, outside
}

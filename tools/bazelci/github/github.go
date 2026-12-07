// Package github reads and dispatches repository workflows through GitHub's REST API.
// It provides workflow runs, attempts, artifacts, downloads and commit comparisons, with shared
// artifact metadata and name/time helpers for CI tools. Client.Source applies the shared rule
// for refusing a source run or attempt before an upload.
// tools/bazelci/testdata/github holds GitHub's own answers.
package github

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// DefaultAPI is the REST API the job's GITHUB_API_URL names, else GitHub's own.
func DefaultAPI() string {
	if api := os.Getenv("GITHUB_API_URL"); api != "" {
		return api
	}
	return "https://api.github.com"
}

// Stamp is t as GitHub's API writes a time and as its created filter takes one: RFC 3339, in UTC,
// to the second.
func Stamp(t time.Time) string { return t.UTC().Format(time.RFC3339) }

// CIWorkflow is the path of the one workflow whose runs the upload takes.
const CIWorkflow = ".github/workflows/ci.yaml"

// Repository is a run's repository or its head repository.
type Repository struct {
	ID       int64  `json:"id"`
	FullName string `json:"full_name"`
}

// Run is a workflow run (GET /repos/{owner}/{repo}/actions/runs/{run_id}), or one of its attempts
// (…/runs/{run_id}/attempts/{attempt_number}: the run's resource as that attempt left it).
type Run struct {
	ID   int64  `json:"id"`
	Path string `json:"path"`
	// DisplayTitle is the run's title: an upload run's run-name, which names its source.
	DisplayTitle string    `json:"display_title"`
	CreatedAt    time.Time `json:"created_at"`
	Event        string    `json:"event"`
	HeadBranch   string    `json:"head_branch"`
	HeadSHA      string    `json:"head_sha"`
	Status       string    `json:"status"`
	// Conclusion is empty while the attempt runs (null).
	Conclusion     string      `json:"conclusion"`
	RunStartedAt   time.Time   `json:"run_started_at"`
	UpdatedAt      time.Time   `json:"updated_at"`
	Repository     Repository  `json:"repository"`
	HeadRepository *Repository `json:"head_repository"`
}

// Fork says the run's head repository is another than the repository's own, by id and by name,
// or GitHub names none.
func (r *Run) Fork() bool {
	return r.HeadRepository == nil || r.HeadRepository.ID != r.Repository.ID || r.HeadRepository.FullName != r.Repository.FullName
}

// Artifact is one artifact of a run (…/runs/{run_id}/artifacts).
type Artifact struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
	// SizeInBytes is the size of the artifact's zip archive, the bytes its download sends.
	SizeInBytes int64     `json:"size_in_bytes"`
	Expired     bool      `json:"expired"`
	CreatedAt   time.Time `json:"created_at"`
	// ExpiresAt is the end of the artifact's retention, when GitHub expires it.
	ExpiresAt   time.Time `json:"expires_at"`
	WorkflowRun struct {
		ID int64 `json:"id"`
	} `json:"workflow_run"`
}

// ErrNotFound is the API's 404.
var ErrNotFound = errors.New("not found")

// Client reads and dispatches one repository's runs through the REST API.
type Client struct {
	base  string
	repo  string
	token string
	http  *http.Client
}

// NewClient is a client of the repository repo (owner/name) at the REST API base, whose requests
// carry token; an empty token sends none.
func NewClient(base, repo, token string) *Client {
	return &Client{base: strings.TrimSuffix(base, "/"), repo: repo, token: token, http: &http.Client{}}
}

// newRequest is a request of the repository's path, with the API's headers.
func (c *Client) newRequest(ctx context.Context, method, path string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.base+"/repos/"+c.repo+path, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	return req, nil
}

// get reads the repository's path, refusing an answer other than 200: a 404 is ErrNotFound.
func (c *Client) get(ctx context.Context, path string) (*http.Response, error) {
	req, err := c.newRequest(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusNotFound {
		resp.Body.Close()
		return nil, fmt.Errorf("GET /repos/%s%s: %w", c.repo, path, ErrNotFound)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		resp.Body.Close()
		return nil, fmt.Errorf("GET /repos/%s%s: %s: %s", c.repo, path, resp.Status, body)
	}
	return resp, nil
}

func (c *Client) getJSON(ctx context.Context, path string, v any) error {
	resp, err := c.get(ctx, path)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(v); err != nil {
		return fmt.Errorf("GET /repos/%s%s: %w", c.repo, path, err)
	}
	return nil
}

// Run reads the run id.
func (c *Client) Run(ctx context.Context, id int64) (*Run, error) {
	var run Run
	if err := c.getJSON(ctx, "/actions/runs/"+strconv.FormatInt(id, 10), &run); err != nil {
		return nil, err
	}
	return &run, nil
}

// Attempt reads the run id as its attempt left it.
func (c *Client) Attempt(ctx context.Context, id int64, attempt int) (*Run, error) {
	var run Run
	if err := c.getJSON(ctx, fmt.Sprintf("/actions/runs/%d/attempts/%d", id, attempt), &run); err != nil {
		return nil, err
	}
	return &run, nil
}

// Refusal is why the upload takes no upload of a run's attempt at all, whoever asks for it: the
// upload refuses such an input, and the sweep never dispatches one.
type Refusal struct {
	// Why names the run and what the upload refuses of it, on one line.
	Why string
	// Fork says the run is a fork's, of which the upload copies nothing.
	Fork bool
	// Unended says the attempt has not ended, so a later read can find it ended.
	Unended bool
}

func (r *Refusal) Error() string { return r.Why }

// Source reads the run id and its attempt as the upload takes them, and answers a *Refusal for an
// input the upload refuses whole: a run GitHub does not have, a run of another workflow than
// CIWorkflow, a fork's run, an attempt the run does not have, and an attempt that has not ended.
// Any other error is a read GitHub did not answer, or answered with another error.
func (c *Client) Source(ctx context.Context, id int64, attempt int) (run, att *Run, err error) {
	run, err = c.Run(ctx, id)
	if errors.Is(err, ErrNotFound) {
		return nil, nil, &Refusal{Why: fmt.Sprintf("%s has no run %d", c.repo, id)}
	}
	if err != nil {
		return nil, nil, err
	}
	switch {
	case run.Path != CIWorkflow:
		return nil, nil, &Refusal{Why: fmt.Sprintf("run %d is a run of %s, and the upload takes runs of %s alone", run.ID, run.Path, CIWorkflow)}
	case run.Fork():
		head := "none"
		if run.HeadRepository != nil {
			head = run.HeadRepository.FullName
		}
		return nil, nil, &Refusal{Why: fmt.Sprintf("run %d is a fork's run (head repository %s)", run.ID, head), Fork: true}
	}
	att, err = c.Attempt(ctx, id, attempt)
	if errors.Is(err, ErrNotFound) {
		return nil, nil, &Refusal{Why: fmt.Sprintf("run %d has no attempt %d", id, attempt)}
	}
	if err != nil {
		return nil, nil, err
	}
	if att.Status != "completed" {
		return nil, nil, &Refusal{Why: fmt.Sprintf("attempt %d of run %d is %s, not completed", attempt, id, att.Status), Unended: true}
	}
	return run, att, nil
}

// Artifacts lists every artifact of the run, of every attempt: GitHub lists them for the run.
func (c *Client) Artifacts(ctx context.Context, id int64) ([]Artifact, error) {
	var all []Artifact
	for page := 1; ; page++ {
		var list struct {
			TotalCount int        `json:"total_count"`
			Artifacts  []Artifact `json:"artifacts"`
		}
		if err := c.getJSON(ctx, fmt.Sprintf("/actions/runs/%d/artifacts?per_page=100&page=%d", id, page), &list); err != nil {
			return nil, err
		}
		all = append(all, list.Artifacts...)
		if len(list.Artifacts) == 0 || len(all) >= list.TotalCount {
			return all, nil
		}
	}
}

// Compare reads GitHub's comparison of the commit head with base (…/compare/{base}...{head}) and
// answers its status: identical, behind (head is an ancestor of base), ahead or diverged. It asks
// for one listed commit a page, since the status is all it reads.
func (c *Client) Compare(ctx context.Context, base, head string) (string, error) {
	var cmp struct {
		Status string `json:"status"`
	}
	path := "/compare/" + base + "..." + url.PathEscape(head) + "?per_page=1"
	if err := c.getJSON(ctx, path, &cmp); err != nil {
		return "", err
	}
	if cmp.Status == "" {
		return "", fmt.Errorf("GET /repos/%s%s: the answer has no status", c.repo, path)
	}
	return cmp.Status, nil
}

// listCap is the most runs GitHub lists for one query that filters a workflow's runs by status,
// event, branch or created (https://docs.github.com/en/rest/actions/workflow-runs): past it the
// pages are empty, although total_count counts every run.
const listCap = 1000

// WorkflowRuns lists the runs of a workflow file of the repository that query selects (status,
// event, branch: GitHub's filters) and that GitHub created from from to to, both included, every
// page of it. A window that holds listCap runs or more it lists as its two halves, and so on, so
// that GitHub's cap drops no run.
func (c *Client) WorkflowRuns(ctx context.Context, workflow string, query url.Values, from, to time.Time) ([]Run, error) {
	from, to = from.UTC().Truncate(time.Second), to.UTC().Truncate(time.Second)
	var all []Run
	for page := 1; ; page++ {
		q := maps.Clone(query)
		q.Set("created", Stamp(from)+".."+Stamp(to))
		q.Set("per_page", "100")
		q.Set("page", strconv.Itoa(page))
		var list struct {
			TotalCount   int   `json:"total_count"`
			WorkflowRuns []Run `json:"workflow_runs"`
		}
		if err := c.getJSON(ctx, "/actions/workflows/"+url.PathEscape(workflow)+"/runs?"+q.Encode(), &list); err != nil {
			return nil, err
		}
		if page == 1 && list.TotalCount >= listCap {
			if !to.After(from) {
				return nil, fmt.Errorf("%s: %d runs created at %s, and GitHub lists at most %d for one query", workflow, list.TotalCount, Stamp(from), listCap)
			}
			mid := from.Add(to.Sub(from) / 2).Truncate(time.Second)
			older, err := c.WorkflowRuns(ctx, workflow, query, from, mid)
			if err != nil {
				return nil, err
			}
			newer, err := c.WorkflowRuns(ctx, workflow, query, mid.Add(time.Second), to)
			if err != nil {
				return nil, err
			}
			return append(newer, older...), nil
		}
		all = append(all, list.WorkflowRuns...)
		if len(list.WorkflowRuns) == 0 || len(all) >= list.TotalCount {
			return all, nil
		}
	}
}

// Dispatch starts a workflow_dispatch run of the workflow file on ref with the inputs given;
// GitHub answers 204 and no run id.
func (c *Client) Dispatch(ctx context.Context, workflow, ref string, inputs map[string]string) error {
	body, err := json.Marshal(map[string]any{"ref": ref, "inputs": inputs})
	if err != nil {
		return err
	}
	path := "/actions/workflows/" + url.PathEscape(workflow) + "/dispatches"
	req, err := c.newRequest(ctx, http.MethodPost, path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		return fmt.Errorf("POST /repos/%s%s: %s: %s", c.repo, path, resp.Status, msg)
	}
	return nil
}

// Download writes the artifact's zip archive into the file dst. It takes exactly the SizeInBytes
// the listing gave: an archive longer than that fails, named, and so does one that ends short of
// it, a read of GitHub that did not complete, which a new read can change.
func (c *Client) Download(ctx context.Context, a Artifact, dst string) error {
	resp, err := c.get(ctx, fmt.Sprintf("/actions/artifacts/%d/zip", a.ID))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	f, err := os.Create(dst)
	if err != nil {
		return err
	}
	n, err := io.Copy(f, io.LimitReader(resp.Body, a.SizeInBytes+1))
	switch {
	case err != nil:
	case n > a.SizeInBytes:
		err = fmt.Errorf("its archive holds more than the %d bytes its listing gives", a.SizeInBytes)
	case n < a.SizeInBytes:
		err = fmt.Errorf("its download ended after %d of the %d bytes its listing gives", n, a.SizeInBytes)
	}
	if err != nil {
		f.Close()
		return fmt.Errorf("download of artifact %s (%d): %w", a.Name, a.ID, err)
	}
	return f.Close()
}

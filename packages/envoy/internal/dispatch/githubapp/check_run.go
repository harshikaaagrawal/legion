package githubapp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"
)

// CheckRun is one check run as GitHub names it: its id, its name and the commit it was made for.
// GitHub names the check run of a job after the job's name, the check run of each leg of a matrix
// job after the job's name with the leg's matrix values in parentheses, and the check run of a
// job of a called (reusable) workflow after the calling job's name, " / " and the name the called
// job's own check run would have. A name that ends in parentheses can be a job or a leg, and a
// name that holds " / " a called job, or a job or a leg whose own name or matrix values hold it,
// so the name alone does not say which job ran, whether it is a leg or whether it was called.
type CheckRun struct {
	ID      int64
	Name    string
	HeadSHA string
}

// CheckRun reads one check run of owner/repo by its id (`GET /repos/{owner}/{repo}/check-runs/{id}`,
// with an installation token that reads checks). A 403 or 404 is ErrRepositoryUnreadable, as every
// repository read's is (CheckRepositoryResponse). An answer that is not the run asked for, or that
// names no name or no whole commit, is an error and never a run, since a caller holds a result to
// exactly these facts.
func (c *Client) CheckRun(ctx context.Context, token, owner, repo string, id int64) (CheckRun, error) {
	if c == nil {
		return CheckRun{}, ErrNoAppKey
	}
	repoFull := owner + "/" + repo
	body, _, err := c.readRepositoryJSON(ctx, token, RepoPath(owner, repo)+"/check-runs/"+strconv.FormatInt(id, 10), repoFull)
	if err != nil {
		return CheckRun{}, err
	}
	var answer struct {
		ID      int64  `json:"id"`
		Name    string `json:"name"`
		HeadSHA string `json:"head_sha"`
	}
	if err := json.Unmarshal(body, &answer); err != nil {
		return CheckRun{}, fmt.Errorf("decode check run %d of %s: %w", id, repoFull, err)
	}
	if answer.ID != id || answer.Name == "" || !commitSHA.MatchString(answer.HeadSHA) {
		return CheckRun{}, fmt.Errorf("check run %d of %s: GitHub answered the run %d named %q at %q, not the run asked for with a name and a whole commit",
			id, repoFull, answer.ID, answer.Name, answer.HeadSHA)
	}
	return CheckRun{ID: answer.ID, Name: answer.Name, HeadSHA: answer.HeadSHA}, nil
}

// CheckRunPost is one completed check run the App posts: its name, its commit, its conclusion
// (success or failure), the title and summary of its output, and an external id the poster keys
// it by.
type CheckRunPost struct {
	Name, HeadSHA, Conclusion, Title, Summary, ExternalID string
}

// checkRunOutput is a check run's output as GitHub takes it.
type checkRunOutput struct {
	Title   string `json:"title"`
	Summary string `json:"summary"`
}

// CreateCheckRun posts run to owner/repo as a completed check run (`POST
// /repos/{owner}/{repo}/check-runs`, with an installation token that writes checks) and answers
// the id GitHub gave it. Anything but GitHub's 201 with an id is an error: a limit GitHub answered
// is its *RateLimitError, and every other refusal names its status.
func (c *Client) CreateCheckRun(ctx context.Context, token, owner, repo string, run CheckRunPost) (int64, error) {
	if c == nil {
		return 0, ErrNoAppKey
	}
	body, err := c.writeRepositoryJSON(ctx, token, http.MethodPost, RepoPath(owner, repo)+"/check-runs", http.StatusCreated, map[string]any{
		"name": run.Name, "head_sha": run.HeadSHA, "status": "completed", "conclusion": run.Conclusion,
		"completed_at": c.now().UTC().Format(time.RFC3339), "external_id": run.ExternalID,
		"output": checkRunOutput{Title: run.Title, Summary: run.Summary},
	})
	if err != nil {
		return 0, err
	}
	var answer struct {
		ID int64 `json:"id"`
	}
	if err := json.Unmarshal(body, &answer); err != nil || answer.ID == 0 {
		return 0, fmt.Errorf("check run %q of %s/%s at %s: GitHub answered 201 with no run id (%v)", run.Name, owner, repo, run.HeadSHA, err)
	}
	return answer.ID, nil
}

// UpdateCheckRunOutput replaces the output of check run id of owner/repo with title and summary,
// and nothing else of it (`PATCH /repos/{owner}/{repo}/check-runs/{id}`). Anything but GitHub's
// 200 is an error, as CreateCheckRun's are.
func (c *Client) UpdateCheckRunOutput(ctx context.Context, token, owner, repo string, id int64, title, summary string) error {
	if c == nil {
		return ErrNoAppKey
	}
	_, err := c.writeRepositoryJSON(ctx, token, http.MethodPatch, RepoPath(owner, repo)+"/check-runs/"+strconv.FormatInt(id, 10), http.StatusOK,
		map[string]any{"output": checkRunOutput{Title: title, Summary: summary}})
	return err
}

// writeRepositoryJSON sends payload as JSON to path with method under the token's installation
// scope, and answers the body of GitHub's want answer; a limit GitHub answered is its
// *RateLimitError, recorded as every REST call's is (request), and any other status an error
// naming it.
func (c *Client) writeRepositoryJSON(ctx context.Context, token, method, path string, want int, payload any) ([]byte, error) {
	encoded, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("encode %s %s: %w", method, path, err)
	}
	target := c.base + path
	body, status, header, err := c.request(ctx, c.TokenScope(token), method, target, "Bearer "+token, mediaTypeJSON, "", bytes.NewReader(encoded), responseLimit)
	if err != nil {
		return nil, err
	}
	if limited := rateLimitAt(status, header, body, c.limitNow()); limited != nil {
		return nil, limited
	}
	if status != want {
		return nil, fmt.Errorf("%s %s: %w", method, ShownBody(target), &StatusError{Status: status, Body: string(body)})
	}
	return body, nil
}

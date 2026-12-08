package githubapp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// IssueComment is a comment on a GitHub issue or pull request.
type IssueComment struct {
	ID        int64     `json:"id"`
	Body      string    `json:"body"`
	CreatedAt time.Time `json:"created_at"`
	HTMLURL   string    `json:"html_url"`
	UserLogin string    `json:"-"`
	AppID     int64     `json:"-"` // Zero when GitHub does not name an App.
}

// UnmarshalJSON reads the author from GitHub's nested user and App objects.
func (c *IssueComment) UnmarshalJSON(data []byte) error {
	type fields IssueComment
	var wire struct {
		fields
		User struct {
			Login string `json:"login"`
		} `json:"user"`
		App struct {
			ID int64 `json:"id"`
		} `json:"performed_via_github_app"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	*c = IssueComment(wire.fields)
	c.UserLogin, c.AppID = wire.User.Login, wire.App.ID
	return nil
}

// CreateIssueComment posts a comment on the pull request before Dispatch closes it.
// The caller supplies the repository's close token.
func (c *Client) CreateIssueComment(ctx context.Context, token, owner, repo string, number int, body string) (IssueComment, error) {
	if c == nil {
		return IssueComment{}, ErrNoAppKey
	}
	answer, err := c.writeRepositoryJSON(ctx, token, http.MethodPost, issueCommentsPath(owner, repo, number), http.StatusCreated,
		struct {
			Body string `json:"body"`
		}{body})
	if err != nil {
		return IssueComment{}, err
	}
	var comment IssueComment
	if err := json.Unmarshal(answer, &comment); err != nil {
		return IssueComment{}, fmt.Errorf("decode created issue comment: %w", ShownErr(err))
	}
	return comment, nil
}

// ListIssueCommentsSince reads every page of comments GitHub lists since the given time.
// The caller supplies an ordinary installation read token.
func (c *Client) ListIssueCommentsSince(ctx context.Context, token, owner, repo string, number int, since time.Time) ([]IssueComment, error) {
	if c == nil {
		return nil, ErrNoAppKey
	}
	target := c.base + issueCommentsPath(owner, repo, number) + "?since=" + url.QueryEscape(since.UTC().Format(time.RFC3339)) + "&per_page=100"
	scope, authorization := c.TokenScope(token), "Bearer "+token
	var comments []IssueComment
	for target != "" {
		body, status, header, err := c.do(ctx, scope, http.MethodGet, target, authorization)
		if err != nil {
			return nil, err
		}
		if err := checkResponseAt(status, header, body, c.limitNow()); err != nil {
			return nil, err
		}
		var page []IssueComment
		if err := json.Unmarshal(body, &page); err != nil {
			return nil, fmt.Errorf("decode issue comments: %w", ShownErr(err))
		}
		comments = append(comments, page...)
		target, err = nextLink(header.Get("Link"), c.base)
		if err != nil {
			return nil, err
		}
	}
	return comments, nil
}

func issueCommentsPath(owner, repo string, number int) string {
	return RepoPath(owner, repo) + "/issues/" + strconv.Itoa(number) + "/comments"
}

// ClosePullRequest sets the pull request's state to closed using the repository's close token.
func (c *Client) ClosePullRequest(ctx context.Context, token, owner, repo string, number int) error {
	if c == nil {
		return ErrNoAppKey
	}
	_, err := c.writeRepositoryJSON(ctx, token, http.MethodPatch, RepoPath(owner, repo)+"/pulls/"+strconv.Itoa(number), http.StatusOK,
		struct {
			State string `json:"state"`
		}{"closed"})
	return err
}

package githubapp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"
)

// IssueEvent is the part of a GitHub issue event that identifies its action, actor and time.
type IssueEvent struct {
	Event string `json:"event"`
	Actor struct {
		Login string `json:"login"`
		Type  string `json:"type"`
	} `json:"actor"`
	CreatedAt time.Time `json:"created_at"`
}

const issueCloseEventPageLimit = 10

// NewestIssueCloseEventSince returns the newest close event at or after since that match accepts.
// The caller supplies an ordinary installation read token. The first request finds the last page;
// the search then walks backwards until it finds a match, reaches an older event or runs out of
// pages. It refuses if it would read more than ten pages in total.
func (c *Client) NewestIssueCloseEventSince(ctx context.Context, token, owner, repo string, number int, since time.Time, match func(IssueEvent) bool) (IssueEvent, bool, error) {
	if c == nil {
		return IssueEvent{}, false, ErrNoAppKey
	}
	scope, authorization := c.TokenScope(token), "Bearer "+token
	pages := 0
	readPage := func(target string) ([]byte, string, error) {
		if pages == issueCloseEventPageLimit {
			return nil, "", fmt.Errorf("issue events exceed the %d-page limit", issueCloseEventPageLimit)
		}
		pages++
		body, status, header, err := c.do(ctx, scope, http.MethodGet, target, authorization)
		if err != nil {
			return nil, "", err
		}
		if err := checkResponseAt(status, header, body, c.limitNow()); err != nil {
			return nil, "", err
		}
		return body, header.Get("Link"), nil
	}
	initial := c.base + RepoPath(owner, repo) + "/issues/" + strconv.Itoa(number) + "/events?per_page=100"
	body, links, err := readPage(initial)
	if err != nil {
		return IssueEvent{}, false, err
	}
	last, err := pageLink(links, c.base, "last")
	if err != nil {
		return IssueEvent{}, false, err
	}
	var firstBody []byte
	if last != "" {
		firstBody = body
		body, links, err = readPage(last)
		if err != nil {
			return IssueEvent{}, false, err
		}
	} else if next, err := nextLink(links, c.base); err != nil {
		return IssueEvent{}, false, err
	} else if next != "" {
		return IssueEvent{}, false, fmt.Errorf("issue events link names a next page but no last page")
	}

	var page []IssueEvent
	for {
		if err := json.Unmarshal(body, &page); err != nil {
			return IssueEvent{}, false, fmt.Errorf("decode issue events: %w", ShownErr(err))
		}
		for i := len(page) - 1; i >= 0; i-- {
			event := &page[i]
			if event.CreatedAt.Before(since) {
				return IssueEvent{}, false, nil
			}
			if event.Event == "closed" && match(*event) {
				return *event, true, nil
			}
		}
		prev, err := pageLink(links, c.base, "prev")
		if err != nil {
			return IssueEvent{}, false, err
		}
		if prev == "" {
			return IssueEvent{}, false, nil
		}
		first, err := pageLink(links, c.base, "first")
		if err != nil {
			return IssueEvent{}, false, err
		}
		if firstBody != nil && prev == first {
			body, links = firstBody, ""
		} else {
			body, links, err = readPage(prev)
			if err != nil {
				return IssueEvent{}, false, err
			}
		}
		// JSON leaves absent fields alone when it reuses elements in a slice.
		clear(page)
	}
}

package githubapp

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"

	"github.com/sjawhar/envoy/internal/clock"
)

// ArtifactZip reads the zip of Actions artifact id of owner/repo with GitHub's download of it
// (`GET /repos/{owner}/{repo}/actions/artifacts/{id}/zip`, under an installation token that reads
// actions), which GitHub answers with a redirect to a URL of its storage that lasts a minute, on
// another host. The token goes to GitHub alone: this read follows no redirect through the client's
// http, which would, but asks storage for the location GitHub names with a request of its own that
// carries no Authorization header. Go drops the header on a redirect only to a host that is
// neither the first one nor a subdomain of it, and compares hosts without their ports
// (net/http's shouldCopyHeaderOnRedirect), so it would hand the token to a storage that shares
// GitHub's host, as a stand-in on the loopback address does.
//
// Where GitHub redirects, the answer is storage's: its body, read within limit (a body past limit
// is a *ResponseTooLargeError), at status 200, with its header. Any other status of storage's is
// an error, as is a redirect of storage's own. Where GitHub answers anything but a redirect, its
// answer is returned as Read returns one, body, status and header with no error, for the caller to
// read: GitHub answers 404 for an artifact it does not hold or a repository the installation
// cannot see, 410 for an artifact past its retention, and 403 for a refusal or a rate limit
// (RateLimit). A 2xx of GitHub's own is an error, since GitHub's download answers with a
// redirect, and so is a redirect that names no location.
//
// GitHub's request is sent and its answer read as request sends and reads a REST call
// (requestVia), as one round trip of the client's transport (oneTrip): under the token's shared
// limit, marked sent and its failures noted on the attempt ctx carries, its answer read for a
// limit. net/http's Client.Do would read the Location of GitHub's redirect before any CheckRedirect
// is asked, and fail on one that does not parse with an error that quotes it, which send would
// return and note; the round trip leaves the Location to this read, which parses it and names the
// artifact, never the location, where it does not parse. Storage's request is no API request: no
// shared limit holds it, it carries no token the rate reading counts, and it is noted nowhere. It
// is one round trip of the same transport (oneTrip), so a redirect of storage's own is an error
// that names its status alone, whatever its Location. Its errors name the artifact and never the
// location, whose query is the signature that grants the read.
func (c *Client) ArtifactZip(ctx context.Context, token, owner, repo string, id, limit int64) ([]byte, int, http.Header, error) {
	if c == nil {
		return nil, 0, nil, ErrNoAppKey
	}
	target := c.base + RepoPath(owner, repo) + "/actions/artifacts/" + strconv.FormatInt(id, 10) + "/zip"
	body, status, header, err := c.requestVia(ctx, c.oneTrip, c.TokenScope(token), http.MethodGet, target, "Bearer "+token, mediaTypeJSON, "", nil, responseLimit)
	if err != nil {
		return body, status, header, err
	}
	switch status / 100 {
	case 2:
		return nil, 0, nil, fmt.Errorf("GET %s: GitHub answered %s, not a redirect to the artifact's storage", ShownBody(target), StatusText(status, body))
	case 3:
	default:
		return body, status, header, nil
	}
	what := fmt.Sprintf("artifact %d of %s/%s", id, owner, repo)
	named := header.Get("Location")
	if named == "" {
		return nil, 0, nil, fmt.Errorf("GET %s: GitHub answered %s naming no location of the artifact's storage", ShownBody(target), StatusText(status, ""))
	}
	from, err := url.Parse(target)
	if err != nil {
		return nil, 0, nil, fmt.Errorf("GET %s: %w", ShownBody(target), ShownErr(err))
	}
	location, err := from.Parse(named)
	if err != nil {
		return nil, 0, nil, fmt.Errorf("GitHub named a storage location for %s that does not parse: %w", what, withoutLocation(err))
	}
	return c.fromStorage(ctx, what, location.String(), limit)
}

// fromStorage asks storage for location, where GitHub redirected the download of what, with a
// request that carries no Authorization header, bounded as send bounds a call (callTimeout), and
// answers its body within limit at status 200 with its header. The request is one round trip of
// the client's transport (oneTrip), which reads no Location of a redirect of storage's, so that
// redirect is an error as any status but 200 is, naming the artifact and the status. A body
// storage says is past limit is refused before it is read.
func (c *Client) fromStorage(ctx context.Context, what, location string, limit int64) ([]byte, int, http.Header, error) {
	bounded, cancel := c.requestDeadline.WithTimeout(clock.Real(), ctx, c.callTimeout())
	defer cancel()
	request, err := http.NewRequestWithContext(bounded, http.MethodGet, location, nil)
	if err != nil {
		return nil, 0, nil, fmt.Errorf("ask storage for %s: %w", what, withoutLocation(err))
	}
	response, err := c.oneTrip.Do(request)
	if err != nil {
		return nil, 0, nil, fmt.Errorf("ask storage for %s: %w", what, withoutLocation(err))
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, 0, nil, fmt.Errorf("ask storage for %s: storage answered %s", what, StatusText(response.StatusCode, ""))
	}
	if response.ContentLength > limit {
		return nil, 0, nil, fmt.Errorf("ask storage for %s: %w", what, &ResponseTooLargeError{Limit: limit})
	}
	var body bytes.Buffer
	if response.ContentLength > 0 {
		body.Grow(int(response.ContentLength) + bytes.MinRead)
	}
	if _, err := body.ReadFrom(io.LimitReader(response.Body, limit+1)); err != nil {
		return nil, 0, nil, fmt.Errorf("read storage's answer for %s: %w", what, withoutLocation(err))
	}
	if int64(body.Len()) > limit {
		return nil, 0, nil, fmt.Errorf("ask storage for %s: %w", what, &ResponseTooLargeError{Limit: limit})
	}
	return body.Bytes(), response.StatusCode, response.Header, nil
}

// withoutLocation is err as ShownErr shows it, less the URL a *url.Error quotes: a storage
// location's query is the signature that grants its read, and an error is logged, and noted where
// GET /healthz serves it to whoever reaches it.
func withoutLocation(err error) error {
	var located *url.Error
	if errors.As(err, &located) {
		return ShownErr(located.Err)
	}
	return ShownErr(err)
}

// roundTrip sends a request as one round trip of transport: it follows no redirect and reads no
// Location, as net/http's Client.Do reads a redirect's before it asks CheckRedirect. It carries no
// Timeout or Jar of a Client's, since New's http has neither and send and fromStorage bound each
// call by its context (callTimeout), and its errors are transport's own, which send names its
// request beside and fromStorage its artifact.
type roundTrip struct {
	transport http.RoundTripper
}

// Do is transport's round trip of request.
func (r *roundTrip) Do(request *http.Request) (*http.Response, error) {
	return r.transport.RoundTrip(request)
}

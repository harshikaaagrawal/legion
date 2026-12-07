package githubapp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type scopedRepository struct {
	ID       int64  `json:"id"`
	FullName string `json:"full_name"`
}

// ErrNoChecksWrite means the installation has not granted the merge window Checks write.
var ErrNoChecksWrite = errors.New("the installation lacks Checks: write")

// RepositoryContentsToken mints a token restricted to one repository and Contents read.
func (c *Client) RepositoryContentsToken(ctx context.Context, owner, repo string) (string, time.Time, error) {
	return c.repositoryScopedToken(ctx, owner, repo, "contents", "read", nil)
}

// RepositoryChecksToken mints the merge-window writer's token with Checks write on one
// repository. It never enters the ordinary installation token cache.
func (c *Client) RepositoryChecksToken(ctx context.Context, owner, repo string) (string, time.Time, error) {
	return c.repositoryScopedToken(ctx, owner, repo, "checks", "write", func(int64) error { return ErrNoChecksWrite })
}

// ScopedMintError is a repository-scoped token mint that failed once GitHub had named the
// installation covering the repository: InstallationID is that installation, and Err why the mint
// failed, whose text the error keeps. A mint whose installation lookup fails answers that failure
// alone, since no installation is known then.
type ScopedMintError struct {
	InstallationID int64
	Err            error
}

func (e *ScopedMintError) Error() string { return e.Err.Error() }

func (e *ScopedMintError) Unwrap() error { return e.Err }

// RepositoryInstallation resolves the repository's installation without minting a token.
// It shares the scoped token mint's installation cache.
func (c *Client) RepositoryInstallation(ctx context.Context, owner, repo string) (int64, error) {
	if c == nil {
		return 0, ErrNoAppKey
	}
	return c.repositories.get(ctx, owner+"/"+repo, installationLookupCalls, func(ctx context.Context) (int64, error) {
		installation, err := c.installation(ctx, owner, repo)
		return installation.ID, err
	})
}

// repositoryScopedToken mints a token restricted to owner/repo and permission at access, on the
// installation that covers the repository. Each failure after that installation is known is a
// *ScopedMintError naming it.
func (c *Client) repositoryScopedToken(ctx context.Context, owner, repo, permission, access string, missingGrant func(int64) error) (string, time.Time, error) {
	id, err := c.RepositoryInstallation(ctx, owner, repo)
	if err != nil {
		return "", time.Time{}, err
	}
	token, expires, err := c.installationScopedToken(ctx, id, owner, repo, permission, access, missingGrant)
	if err != nil {
		return "", time.Time{}, &ScopedMintError{InstallationID: id, Err: err}
	}
	return token, expires, nil
}

// installationScopedToken is repositoryScopedToken's mint on installation id.
func (c *Client) installationScopedToken(ctx context.Context, id int64, owner, repo, permission, access string, missingGrant func(int64) error) (string, time.Time, error) {
	jwt, err := c.appJWT()
	if err != nil {
		return "", time.Time{}, err
	}
	if access == "write" {
		granted, err := c.installationGrant(ctx, id, jwt)
		if err != nil {
			return "", time.Time{}, err
		}
		if granted[permission] != "write" {
			return "", time.Time{}, missingGrant(id)
		}
	}
	reader, err := c.Token(ctx, id)
	if err != nil {
		return "", time.Time{}, err
	}
	body, status, header, err := c.Read(ctx, reader, repoPath(owner, repo))
	if err != nil {
		return "", time.Time{}, err
	}
	if err := checkResponseAt(status, header, body, c.limitNow()); err != nil {
		return "", time.Time{}, fmt.Errorf("read repository for scoped mint: %w", err)
	}
	var intended scopedRepository
	if err := json.Unmarshal(body, &intended); err != nil || intended.ID <= 0 || !strings.EqualFold(intended.FullName, owner+"/"+repo) {
		return "", time.Time{}, errors.New("GitHub did not confirm the configured repository's identity")
	}
	payload, err := json.Marshal(map[string]any{"repository_ids": [1]int64{intended.ID}, "permissions": map[string]string{permission: access}})
	if err != nil {
		return "", time.Time{}, err
	}
	target := c.base + "/app/installations/" + strconv.FormatInt(id, 10) + "/access_tokens"
	body, status, header, err = c.request(ctx, AppScope, http.MethodPost, target, "Bearer "+jwt, mediaTypeJSON, "", bytes.NewReader(payload), responseLimit)
	if err != nil {
		return "", time.Time{}, err
	}
	if limited := rateLimitAt(status, header, body, c.limitNow()); limited != nil {
		return "", time.Time{}, limited
	}
	if status != http.StatusCreated {
		c.grants.forget(id)
		c.repositories.forget(owner + "/" + repo)
		return "", time.Time{}, fmt.Errorf("mint repository token: %w", &StatusError{Status: status, Body: string(body)})
	}
	var answer struct {
		Token        string             `json:"token"`
		Expires      time.Time          `json:"expires_at"`
		Permissions  map[string]string  `json:"permissions"`
		Repositories []scopedRepository `json:"repositories"`
		Selection    string             `json:"repository_selection"`
	}
	if err := json.Unmarshal(body, &answer); err != nil {
		return "", time.Time{}, fmt.Errorf("decode repository token: %w", ShownErr(err))
	}
	if answer.Token == "" || !answer.Expires.After(c.now()) || answer.Permissions[permission] != access {
		return "", time.Time{}, fmt.Errorf("repository token answer lacks a live token with %s: %s", permission, access)
	}
	for name, granted := range answer.Permissions {
		if name != permission && (name != "metadata" || granted != "read") {
			return "", time.Time{}, errors.New("repository token answer holds a permission beyond its request")
		}
	}
	if answer.Selection == "all" {
		return "", time.Time{}, errors.New("GitHub returned an unrestricted repository selection")
	}
	// The mint's repository list is optional. When it omits the list, read the
	// effective set under that token, bounded to two rows, before exposing it.
	repositories := answer.Repositories
	remember := func() {
		c.mu.Lock()
		c.rememberTokenLocked(answer.Token, id, answer.Expires)
		c.mu.Unlock()
	}
	if repositories == nil {
		// The repository check itself must count under the token's installation.
		remember()
		body, status, header, err := c.request(ctx, InstallationScope(id), http.MethodGet,
			c.base+"/installation/repositories?per_page=2", "Bearer "+answer.Token, mediaTypeJSON, "", nil, responseLimit)
		if err != nil {
			return "", time.Time{}, err
		}
		if err := checkResponseAt(status, header, body, c.limitNow()); err != nil {
			return "", time.Time{}, fmt.Errorf("read the scoped token's repositories: %w", err)
		}
		var visible struct {
			Total        int                `json:"total_count"`
			Repositories []scopedRepository `json:"repositories"`
		}
		if err := json.Unmarshal(body, &visible); err != nil || visible.Total != 1 {
			return "", time.Time{}, errors.New("GitHub did not confirm that the token covers one repository")
		}
		repositories = visible.Repositories
	}
	if len(repositories) != 1 || repositories[0].ID != intended.ID || !strings.EqualFold(repositories[0].FullName, intended.FullName) {
		return "", time.Time{}, errors.New("GitHub did not confirm that the token covers only the configured repository")
	}
	if answer.Repositories != nil {
		remember()
	}
	return answer.Token, answer.Expires, nil
}

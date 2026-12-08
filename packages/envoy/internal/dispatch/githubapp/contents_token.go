package githubapp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
)

type scopedRepository struct {
	ID       int64  `json:"id"`
	FullName string `json:"full_name"`
}

// scopedToken is a repository-scoped token GitHub minted and the mint's answer proved holds only
// what it asked for (mintScoped), with GitHub's expiry for it.
type scopedToken struct {
	token   string
	expires time.Time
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
	return c.installationID(ctx, owner, repo)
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
	body, status, header, err := c.Read(ctx, reader, RepoPath(owner, repo))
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
	minted, err := c.mintScoped(ctx, id, jwt, owner+"/"+repo, map[string]any{"repository_ids": [1]int64{intended.ID}}, map[string]string{permission: access}, intended)
	if err != nil {
		return "", time.Time{}, err
	}
	return minted.token, minted.expires, nil
}

// mintScoped posts a mint of installation id's token for one repository, which selector names,
// asking for asked (it adds "permissions": asked to selector), under the App's JWT, and proves
// GitHub's answer before it hands the token out: a live token holding exactly asked, with
// GitHub's implicit metadata: read beside it and nothing else, a selection other than all of the
// installation's repositories, and that one repository, intended. An answer that lists the
// token's repositories is read for it; one that omits the list has the token read its own,
// bounded to two rows, under the installation's scope. intended's ID of zero matches by name
// alone, for a mint that named the repository by its name and so read no ID. repository is the
// "owner/repo" the installation was resolved for: a mint GitHub refuses forgets that and the
// installation's grant, so the next mint reads both again. A token is registered with its
// installation (rememberTokenLocked) before its first use, the read of its repositories where the
// answer lists none, and forgotten again when that proof fails.
func (c *Client) mintScoped(ctx context.Context, id int64, jwt, repository string, selector map[string]any, asked map[string]string, intended scopedRepository) (scopedToken, error) {
	selector["permissions"] = asked
	encoded, err := json.Marshal(selector)
	if err != nil {
		return scopedToken{}, err
	}
	target := c.base + "/app/installations/" + strconv.FormatInt(id, 10) + "/access_tokens"
	body, status, header, err := c.request(ctx, c.appScope, http.MethodPost, target, "Bearer "+jwt, mediaTypeJSON, "", bytes.NewReader(encoded), responseLimit)
	if err != nil {
		return scopedToken{}, err
	}
	if limited := rateLimitAt(status, header, body, c.limitNow()); limited != nil {
		return scopedToken{}, limited
	}
	if status != http.StatusCreated {
		c.grants.forget(id)
		c.repositories.forget(repository)
		return scopedToken{}, fmt.Errorf("mint repository token: %w", &StatusError{Status: status, Body: string(body)})
	}
	var answer struct {
		Token        string             `json:"token"`
		Expires      time.Time          `json:"expires_at"`
		Permissions  map[string]string  `json:"permissions"`
		Repositories []scopedRepository `json:"repositories"`
		Selection    string             `json:"repository_selection"`
	}
	if err := json.Unmarshal(body, &answer); err != nil {
		return scopedToken{}, fmt.Errorf("decode repository token: %w", ShownErr(err))
	}
	live := answer.Token != "" && answer.Expires.After(c.now())
	for permission, access := range asked {
		live = live && answer.Permissions[permission] == access
	}
	if !live {
		return scopedToken{}, fmt.Errorf("repository token answer lacks a live token with %s", permissionList(asked))
	}
	for name, granted := range answer.Permissions {
		if asked[name] != granted && (name != "metadata" || granted != "read") {
			return scopedToken{}, errors.New("repository token answer holds a permission beyond its request")
		}
	}
	if answer.Selection == "all" {
		return scopedToken{}, errors.New("GitHub returned an unrestricted repository selection")
	}
	// The mint's repository list is optional. When it omits the list, read the
	// effective set under that token, bounded to two rows, before exposing it.
	repositories := answer.Repositories
	remember := func() {
		c.mu.Lock()
		c.rememberTokenLocked(answer.Token, id, answer.Expires)
		c.mu.Unlock()
	}
	forget := func() {
		c.mu.Lock()
		delete(c.installationOf, answer.Token)
		c.mu.Unlock()
	}
	if repositories == nil {
		// The repository check itself must count under the token's installation.
		remember()
		repositories, err = c.scopedTokenRepositories(ctx, id, answer.Token)
		if err != nil {
			forget()
			return scopedToken{}, err
		}
	}
	if len(repositories) != 1 || intended.ID != 0 && repositories[0].ID != intended.ID || !strings.EqualFold(repositories[0].FullName, intended.FullName) {
		forget()
		return scopedToken{}, errors.New("GitHub did not confirm that the token covers only the configured repository")
	}
	if answer.Repositories != nil {
		remember()
	}
	return scopedToken{token: answer.Token, expires: answer.Expires}, nil
}

// scopedTokenRepositories is the repositories token, a scoped token of installation id whose mint
// answered no list, reads as its own (GET /installation/repositories, two rows at most), when
// GitHub counts exactly one.
func (c *Client) scopedTokenRepositories(ctx context.Context, id int64, token string) ([]scopedRepository, error) {
	body, status, header, err := c.request(ctx, InstallationScope(id), http.MethodGet,
		c.base+"/installation/repositories?per_page=2", "Bearer "+token, mediaTypeJSON, "", nil, responseLimit)
	if err != nil {
		return nil, err
	}
	if err := checkResponseAt(status, header, body, c.limitNow()); err != nil {
		return nil, fmt.Errorf("read the scoped token's repositories: %w", err)
	}
	var visible struct {
		Total        int                `json:"total_count"`
		Repositories []scopedRepository `json:"repositories"`
	}
	if err := json.Unmarshal(body, &visible); err != nil || visible.Total != 1 {
		return nil, errors.New("GitHub did not confirm that the token covers one repository")
	}
	return visible.Repositories, nil
}

// permissionList is asked as "name: access" pairs in name order, for an error.
func permissionList(asked map[string]string) string {
	pairs := make([]string, 0, len(asked))
	for _, name := range slices.Sorted(maps.Keys(asked)) {
		pairs = append(pairs, name+": "+asked[name])
	}
	return strings.Join(pairs, ", ")
}

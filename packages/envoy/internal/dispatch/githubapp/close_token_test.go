package githubapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/auth"
	"github.com/sjawhar/envoy/internal/githubtest"
)

const (
	closeTestInstallationID = 7
	closeTestRepository     = 11
	closeTestReadToken      = "test-read-token"
	closeTestWriteToken     = "test-close-token"
)

type closeMintBody struct {
	RepositoryIDs []int64           `json:"repository_ids"`
	Permissions   map[string]string `json:"permissions"`
}

// Captures the grant and access_tokens request shapes used by the scoped mint.
func closeMintClient(t *testing.T, granted map[string]string, response map[string]any) (*Client, func() []closeMintBody) {
	t.Helper()
	var mu sync.Mutex
	var mints []closeMintBody
	server := githubtest.Serve(t, githubtest.Spec{Handle: func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /repos/acme/web/installation", "GET /app/installations/7":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": closeTestInstallationID, "permissions": granted})
		case "GET /repos/acme/web":
			if r.Header.Get("Authorization") != "Bearer "+closeTestReadToken {
				t.Error("repository identity read did not use the read token")
			}
			fmt.Fprint(w, `{"id":11,"full_name":"acme/web"}`)
		case "GET /installation/repositories":
			if r.Header.Get("Authorization") != "Bearer "+closeTestReadToken {
				t.Error("installation repository list did not use the read token")
			}
			fmt.Fprint(w, `{"total_count":1,"repositories":[{"id":11,"full_name":"acme/web"}]}`)
		case "POST /app/installations/7/access_tokens":
			var mint closeMintBody
			decoder := json.NewDecoder(r.Body)
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&mint); err != nil {
				t.Errorf("decode mint body: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			mu.Lock()
			mints = append(mints, mint)
			mu.Unlock()
			answer := map[string]any{"token": closeTestReadToken, "expires_at": time.Now().UTC().Add(time.Hour), "permissions": mint.Permissions}
			if len(mint.RepositoryIDs) != 0 {
				maps.Copy(answer, response)
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(answer)
		default:
			githubtest.Unexpected(t, w, r)
		}
	}})
	_, pem := testKeyPEM(t)
	client, err := New(&auth.AppConfig{ClientID: "Iv1.testclient", PEM: pem}, server.URL, WithHTTPClient(server.Client()))
	if err != nil {
		t.Fatal(err)
	}
	return client, func() []closeMintBody {
		mu.Lock()
		defer mu.Unlock()
		return append([]closeMintBody(nil), mints...)
	}
}

func closeMintAnswer() map[string]any {
	return map[string]any{
		"token": closeTestWriteToken, "permissions": map[string]string{"pull_requests": "write", "metadata": "read"},
		"repository_selection": "selected", "repositories": []map[string]any{{"id": closeTestRepository, "full_name": "acme/web"}},
	}
}

func TestTheCloseTokenAsksForPullRequestsWriteAlone(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name      string
		overrides map[string]any
		noGrant   bool
		warmRead  bool
	}{
		{name: "the body names one repository and pull_requests write"},
		{name: "an answer with contents write is refused", overrides: map[string]any{
			"permissions": map[string]string{"pull_requests": "write", "metadata": "read", "contents": "write"},
		}},
		{name: "an answer for all repositories is refused", overrides: map[string]any{"repository_selection": "all"}},
		{name: "an answer for another repository is refused", overrides: map[string]any{
			"repositories": []map[string]any{{"id": 22, "full_name": "acme/other"}},
		}},
		{name: "a grant without pull_requests write mints nothing", noGrant: true},
		{name: "the read token's cache is unchanged", warmRead: true},
	} {
		t.Run(row.name, func(t *testing.T) {
			grant := map[string]string{"contents": "write", "metadata": "read", "pull_requests": "write"}
			if row.noGrant {
				grant["pull_requests"] = "read"
			}
			answer := closeMintAnswer()
			maps.Copy(answer, row.overrides)
			client, mints := closeMintClient(t, grant, answer)
			ctx := t.Context()
			if row.warmRead {
				if got, err := client.Token(ctx, closeTestInstallationID); err != nil || got != closeTestReadToken {
					t.Fatalf("warm the read cache: token = %q, err = %v", got, err)
				}
			}
			token, expires, err := client.RepositoryPullRequestsToken(ctx, "acme", "web")
			if row.noGrant || row.overrides != nil {
				if err == nil || token != "" || !expires.IsZero() || client.TokenScope(closeTestWriteToken) != "" {
					t.Fatalf("refused token was returned or registered: token = %q, expires = %v, err = %v", token, expires, err)
				}
			} else if err != nil || token != closeTestWriteToken || !expires.After(time.Now()) || client.TokenScope(token) != InstallationScope(closeTestInstallationID) {
				t.Fatalf("close token = %q, expires = %v, err = %v, scope = %q", token, expires, err, client.TokenScope(token))
			}
			if row.warmRead {
				if got, err := client.Token(ctx, closeTestInstallationID); err != nil || got != closeTestReadToken {
					t.Fatalf("read token after close mint = %q, err = %v", got, err)
				}
			}
			if row.noGrant {
				if got := mints(); !errors.Is(err, ErrNoPullRequestsWrite) || len(got) != 0 {
					t.Fatalf("missing grant: err = %v, mints = %+v, want ErrNoPullRequestsWrite and no mint", err, got)
				}
				return
			}
			want := []closeMintBody{
				{Permissions: map[string]string{"contents": "read", "metadata": "read", "pull_requests": "read"}},
				{RepositoryIDs: []int64{closeTestRepository}, Permissions: map[string]string{"pull_requests": "write"}},
			}
			if got := mints(); !reflect.DeepEqual(got, want) {
				t.Errorf("mint bodies = %+v, want %+v", got, want)
			}
		})
	}
}

func TestDispatchMintsOnlyItsTokenSet(t *testing.T) {
	t.Parallel()
	// Classify every exported method, not just names containing Token: CheckSource and
	// ListInstallationRepositoriesByID mint indirectly, and a new method might do the same.
	nonMinters := map[string]bool{
		"AppIdentity": true, "ArtifactZip": true, "Branch": true, "CheckRun": true, "ClosePullRequest": true,
		"CommitCheckRuns": true, "CommitCheckSuites": true, "CommitOnBranch": true, "CommitStatuses": true,
		"CreateCheckRun": true, "CreateIssueComment": true, "DefaultBranch": true, "Deliveries": true, "DeliveryPermissions": true,
		"Dir": true, "DirFiles": true, "File": true, "GraphQL": true, "HasCommit": true,
		"Installation": true, "Installed": true, "ListInstallations": true, "ListIssueCommentsSince": true,
		"NewestIssueCloseEventSince": true, "OwnCalls": true, "RateBucket": true, "Read": true, "ReadConditionalWithin": true,
		"ReadInstallations": true, "ReadPastHold": true, "ReadWithin": true, "Redeliver": true,
		"Ref": true, "RepositoryInstallation": true, "RequestDeadline": true, "SecondaryUntil": true, "TokenScope": true, "UpdateCheckRunOutput": true,
	}
	minting := []struct {
		name               string
		permission, access string
		call               func(context.Context, *Client) error
	}{
		{"Token", "", "", func(ctx context.Context, c *Client) error {
			_, err := c.Token(ctx, closeTestInstallationID)
			return err
		}},
		{"RepositoryToken", "", "", func(ctx context.Context, c *Client) error {
			_, err := c.RepositoryToken(ctx, "acme", "web")
			return err
		}},
		{"RepositoryTokenWithStatuses", "", "", func(ctx context.Context, c *Client) error {
			_, _, err := c.RepositoryTokenWithStatuses(ctx, "acme", "web")
			return err
		}},
		{"RepositoryPullRequestsToken", "pull_requests", "write", func(ctx context.Context, c *Client) error {
			_, _, err := c.RepositoryPullRequestsToken(ctx, "acme", "web")
			return err
		}},
		{"RepositoryChecksToken", "checks", "write", func(ctx context.Context, c *Client) error {
			_, _, err := c.RepositoryChecksToken(ctx, "acme", "web")
			return err
		}},
		{"RepositoryContentsToken", "contents", "read", func(ctx context.Context, c *Client) error {
			_, _, err := c.RepositoryContentsToken(ctx, "acme", "web")
			return err
		}},
		{"CheckSource", "", "", func(ctx context.Context, c *Client) error {
			_, err := c.CheckSource(ctx, "acme", "web")
			return err
		}},
		{"ListInstallationRepositoriesByID", "", "", func(ctx context.Context, c *Client) error {
			_, err := c.ListInstallationRepositoriesByID(ctx, closeTestInstallationID)
			return err
		}},
	}
	mintNames := make(map[string]bool, len(minting))
	for _, row := range minting {
		mintNames[row.name] = true
	}
	clientType := reflect.TypeFor[*Client]()
	for method := range clientType.Methods() {
		if mintNames[method.Name] == nonMinters[method.Name] {
			t.Errorf("classify exported method %s exactly once in the token inventory", method.Name)
		}
	}

	// This installation lacks several readPermissions entries and grants writes Dispatch must
	// either narrow to read or leave out, even to callers that mint by installation ID.
	grant := map[string]string{"administration": "write", "checks": "write", "contents": "write", "metadata": "read", "pull_requests": "write", "statuses": "write"}
	read := closeMintBody{Permissions: make(map[string]string)}
	for name := range readPermissions {
		if grant[name] == "read" || grant[name] == "write" {
			read.Permissions[name] = "read"
		}
	}
	for _, row := range minting {
		t.Run(row.name, func(t *testing.T) {
			answer := closeMintAnswer()
			if row.permission != "" {
				answer["permissions"] = map[string]string{row.permission: row.access, "metadata": "read"}
			}
			client, mints := closeMintClient(t, grant, answer)
			if err := row.call(t.Context(), client); err != nil {
				t.Fatal(err)
			}
			want := []closeMintBody{read}
			if row.permission != "" {
				want = append(want, closeMintBody{RepositoryIDs: []int64{closeTestRepository}, Permissions: map[string]string{row.permission: row.access}})
			}
			if got := mints(); !reflect.DeepEqual(got, want) {
				t.Errorf("mint bodies = %+v, want %+v", got, want)
			}
		})
	}
}

package githubapp

import (
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/envoy/githubrate"
	"github.com/sjawhar/envoy/internal/dispatch/auth"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp/githubapptest"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp/ratelimit"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/githubtest"
)

// The cancel App of these tests, its installation on acme/web, and the primary App beside it.
const (
	cancelTestAppID         = 4242
	cancelTestClientID      = "Iv1.cancel"
	cancelTestInstallation  = 88
	primaryTestClientID     = "Iv1.primary"
	primaryTestInstallation = 77
)

// cancelRequest is one request cancelGitHub was sent: "METHOD path?query signer", the signer being
// "jwt <issuer>" for an App JWT the test key signed and the bearer token otherwise, with the
// headers and the body the tests judge.
type cancelRequest struct {
	line, accept, ifNoneMatch, contentType, body string
}

// cancelGitHub is a GitHub of one repository, acme/web, for the merge-group cancel's tests. Each
// App, named by the issuer of its JWT, has one installation on acme/web (installations) and a grant
// (grants); a mint by an App's JWT answers a token named for the installation, its set and the
// mint's number ("ghs_88_read_1"), live for an hour past now. A scoped mint's answer lists acme/web
// as its one repository, which mintAnswer can change. Every read of acme/web answers `{}` and every
// force-cancel 202, unless answer names the route ("METHOD path"); limited names "issuer METHOD
// path" routes ("" for a token's call) answered as GitHub answers a spent limit.
type cancelGitHub struct {
	t      *testing.T
	server *httptest.Server
	public *rsa.PublicKey

	mu            sync.Mutex
	now           func() time.Time
	installations map[string]int64
	grants        map[string]map[string]string
	mintAnswer    func(answer map[string]any)
	listAnswer    string
	appRate       map[string]string
	answer        map[string]http.HandlerFunc
	limited       map[string]bool
	mints         int
	requests      []cancelRequest
}

func startCancelGitHub(t *testing.T) *cancelGitHub {
	t.Helper()
	key, _ := testKeyPEM(t)
	fake := &cancelGitHub{
		t: t, public: &key.PublicKey, now: time.Now,
		installations: map[string]int64{cancelTestClientID: cancelTestInstallation},
		grants:        map[string]map[string]string{cancelTestClientID: {"actions": "write", "contents": "read", "metadata": "read"}},
		listAnswer:    `{"total_count":1,"repositories":[{"id":11,"full_name":"acme/web"}]}`,
		answer:        map[string]http.HandlerFunc{},
		limited:       map[string]bool{},
	}
	fake.server = githubtest.Serve(t, githubtest.Spec{Handle: fake.serve})
	return fake
}

// cancelClient is the cancel App's client of this GitHub, built with options.
func (f *cancelGitHub) cancelClient(t *testing.T, options ...Option) *CancelClient {
	t.Helper()
	_, pemText := testKeyPEM(t)
	cancel, err := NewCancelClient(&auth.AppConfig{ID: cancelTestAppID, ClientID: cancelTestClientID, PEM: pemText}, f.server.URL, options...)
	if err != nil {
		t.Fatalf("new cancel client: %v", err)
	}
	return cancel
}

func (f *cancelGitHub) serve(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		f.t.Errorf("read the request body: %v", err)
	}
	signer, issuer := r.Header.Get("Authorization"), ""
	if token, ok := strings.CutPrefix(signer, "Bearer "); ok {
		signer = token
		if strings.Count(token, ".") == 2 {
			issuer = f.issuer(token)
			signer = "jwt " + issuer
		}
	}
	route := r.Method + " " + r.URL.Path
	line := route
	if r.URL.RawQuery != "" {
		line += "?" + r.URL.RawQuery
	}
	f.mu.Lock()
	f.requests = append(f.requests, cancelRequest{
		line: line + " " + signer, accept: r.Header.Get("Accept"), ifNoneMatch: r.Header.Get("If-None-Match"),
		contentType: r.Header.Get("Content-Type"), body: string(body),
	})
	limited, override := f.limited[issuer+" "+route], f.answer[route]
	installation, grant, appRate, list := f.installations[issuer], f.grants[issuer], f.appRate, f.listAnswer
	f.mu.Unlock()
	app := "/app/installations/" + strconv.FormatInt(installation, 10)
	switch {
	case limited:
		w.Header().Set("X-RateLimit-Remaining", "0")
		w.Header().Set("Retry-After", "3600")
		w.WriteHeader(http.StatusForbidden)
		fmt.Fprint(w, `{"message":"API rate limit exceeded"}`)
	case override != nil:
		override(w, r)
	case issuer != "" && r.Method == http.MethodGet && (r.URL.Path == "/repos/acme/web/installation" || r.URL.Path == app):
		setHeaders(w, appRate)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": installation, "permissions": grant})
	case issuer != "" && r.Method == http.MethodPost && r.URL.Path == app+"/access_tokens":
		setHeaders(w, appRate)
		f.mint(w, installation, body)
	case r.Method == http.MethodGet && r.URL.Path == "/installation/repositories":
		fmt.Fprint(w, list)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/repos/acme/web/"):
		fmt.Fprint(w, `{}`)
	case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/repos/acme/web/actions/runs/") && strings.HasSuffix(r.URL.Path, "/force-cancel"):
		w.WriteHeader(http.StatusAccepted)
	default:
		githubtest.Unexpected(f.t, w, r)
	}
}

// mint answers a token mint of installation whose body is body.
func (f *cancelGitHub) mint(w http.ResponseWriter, installation int64, body []byte) {
	var mint struct {
		Repositories  []string          `json:"repositories"`
		RepositoryIDs []int64           `json:"repository_ids"`
		Permissions   map[string]string `json:"permissions"`
	}
	if err := json.Unmarshal(body, &mint); err != nil {
		f.t.Errorf("decode the mint body %s: %v", body, err)
	}
	f.mu.Lock()
	f.mints++
	n, now, change := f.mints, f.now(), f.mintAnswer
	f.mu.Unlock()
	set := "read"
	if mint.Permissions["actions"] == "write" {
		set = "write"
	}
	permissions := maps.Clone(mint.Permissions)
	permissions["metadata"] = "read"
	answer := map[string]any{
		"token": fmt.Sprintf("ghs_%d_%s_%d", installation, set, n), "expires_at": now.Add(time.Hour).UTC(), "permissions": permissions,
	}
	if len(mint.Repositories) != 0 || len(mint.RepositoryIDs) != 0 {
		answer["repository_selection"] = "selected"
		answer["repositories"] = []map[string]any{{"id": 11, "full_name": "acme/web"}}
		if change != nil {
			change(answer)
		}
	}
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(answer)
}

// issuer is the iss of token, an App JWT, after its signature verifies against the test key.
func (f *cancelGitHub) issuer(token string) string {
	parts := strings.Split(token, ".")
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if err != nil || rsa.VerifyPKCS1v15(f.public, crypto.SHA256, digest[:], signature) != nil {
		f.t.Errorf("a JWT-shaped bearer does not verify against the App key")
		return ""
	}
	var claims struct {
		Iss string `json:"iss"`
	}
	decoded, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err == nil {
		err = json.Unmarshal(decoded, &claims)
	}
	if err != nil || claims.Iss == "" {
		f.t.Errorf("a JWT names no issuer: %v", err)
	}
	return claims.Iss
}

// sent is every request's line, in the order the fake was sent them.
func (f *cancelGitHub) sent() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	lines := make([]string, len(f.requests))
	for i, request := range f.requests {
		lines[i] = request.line
	}
	return lines
}

// since is the lines sent after the first n.
func (f *cancelGitHub) since(n int) []string {
	return f.sent()[n:]
}

// mintBodies is the body of every token mint, in order.
func (f *cancelGitHub) mintBodies() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var bodies []string
	for _, request := range f.requests {
		if strings.Contains(request.line, "/access_tokens ") {
			bodies = append(bodies, request.body)
		}
	}
	return bodies
}

// change runs change on the fake under its lock.
func (f *cancelGitHub) change(change func(*cancelGitHub)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change(f)
}

func setHeaders(w http.ResponseWriter, headers map[string]string) {
	for name, value := range headers {
		w.Header().Set(name, value)
	}
}

// The cancel's two tokens are minted by the repository's name for that repository alone, with
// exactly their permission set, and with no installation-wide token minted first. GitHub's answer
// is proved before a token is used: another repository, every repository, a permission past the
// request or short of it, and an expired token are each refused, and a refused token is neither
// registered nor cached. An answer that omits the repository list is read under the new token,
// bounded to two rows. A grant short of a set mints nothing, and a grant without Actions write
// sends no force-cancel.
func TestCancelTokensAreRepositoryScoped(t *testing.T) {
	t.Parallel()
	const (
		readBody  = `{"permissions":{"actions":"read","contents":"read"},"repositories":["web"]}`
		writeBody = `{"permissions":{"actions":"write"},"repositories":["web"]}`
		lookup    = "GET /repos/acme/web/installation jwt " + cancelTestClientID
		mint      = "POST /app/installations/88/access_tokens jwt " + cancelTestClientID
		list      = "GET /installation/repositories?per_page=2 ghs_88_read_1"
	)
	readToken := func(ctx context.Context, cancel *CancelClient) error {
		_, err := cancel.ReadToken(ctx, "acme", "web")
		return err
	}
	writeToken := func(ctx context.Context, cancel *CancelClient) error {
		_, err := cancel.WriteToken(ctx, "acme", "web")
		return err
	}
	forceCancel := func(ctx context.Context, cancel *CancelClient) error {
		_, err := cancel.ForceCancel(ctx, "acme", "web", 5)
		return err
	}
	set := func(field string, value any) func(map[string]any) {
		return func(answer map[string]any) { answer[field] = value }
	}
	for _, row := range []struct {
		name   string
		grant  map[string]string
		answer func(map[string]any)
		list   string
		call   func(context.Context, *CancelClient) error
		// token is the token minted and registered, empty for a refusal; refusal is the error a
		// refused row's errors.Is finds, nil where any error will do.
		token   string
		refusal error
		// minted is the refused token a row's answer named, which must not be registered.
		minted string
		bodies []string
		sent   []string
	}{
		{name: "the read token names the repository and asks for Actions and Contents read", call: readToken,
			token: "ghs_88_read_1", bodies: []string{readBody}, sent: []string{lookup, mint}},
		{name: "the write token names the repository and asks for Actions write alone", call: writeToken,
			token: "ghs_88_write_1", bodies: []string{writeBody}, sent: []string{lookup, mint}},
		{name: "an answer without the implicit metadata read is taken", call: readToken,
			answer: set("permissions", map[string]string{"actions": "read", "contents": "read"}),
			token:  "ghs_88_read_1", bodies: []string{readBody}, sent: []string{lookup, mint}},
		{name: "an answer that omits the repositories is read under the new token", call: readToken,
			answer: func(answer map[string]any) { delete(answer, "repositories") },
			token:  "ghs_88_read_1", bodies: []string{readBody}, sent: []string{lookup, mint, list}},
		{name: "an omitted list the token reads as two repositories is refused", call: readToken,
			answer: func(answer map[string]any) { delete(answer, "repositories") },
			list:   `{"total_count":2,"repositories":[{"id":11,"full_name":"acme/web"},{"id":22,"full_name":"acme/other"}]}`,
			minted: "ghs_88_read_1", bodies: []string{readBody}, sent: []string{lookup, mint, list}},
		{name: "an omitted list the token reads as another repository is refused", call: readToken,
			answer: func(answer map[string]any) { delete(answer, "repositories") },
			list:   `{"total_count":1,"repositories":[{"id":22,"full_name":"acme/other"}]}`,
			minted: "ghs_88_read_1", bodies: []string{readBody}, sent: []string{lookup, mint, list}},
		{name: "another repository is refused", call: writeToken,
			answer: set("repositories", []map[string]any{{"id": 22, "full_name": "acme/other"}}),
			minted: "ghs_88_write_1", bodies: []string{writeBody}, sent: []string{lookup, mint}},
		{name: "a second repository is refused", call: writeToken,
			answer: set("repositories", []map[string]any{{"id": 11, "full_name": "acme/web"}, {"id": 22, "full_name": "acme/other"}}),
			minted: "ghs_88_write_1", bodies: []string{writeBody}, sent: []string{lookup, mint}},
		{name: "every repository is refused", call: readToken, answer: set("repository_selection", "all"),
			minted: "ghs_88_read_1", bodies: []string{readBody}, sent: []string{lookup, mint}},
		{name: "a read past the request is refused", call: readToken,
			answer: set("permissions", map[string]string{"actions": "read", "contents": "read", "metadata": "read", "pull_requests": "read"}),
			minted: "ghs_88_read_1", bodies: []string{readBody}, sent: []string{lookup, mint}},
		{name: "a write past the request is refused", call: writeToken,
			answer: set("permissions", map[string]string{"actions": "write", "contents": "write", "metadata": "read"}),
			minted: "ghs_88_write_1", bodies: []string{writeBody}, sent: []string{lookup, mint}},
		{name: "metadata write is refused", call: writeToken,
			answer: set("permissions", map[string]string{"actions": "write", "metadata": "write"}),
			minted: "ghs_88_write_1", bodies: []string{writeBody}, sent: []string{lookup, mint}},
		{name: "an answer short of the request is refused", call: readToken,
			answer: set("permissions", map[string]string{"actions": "read", "metadata": "read"}),
			minted: "ghs_88_read_1", bodies: []string{readBody}, sent: []string{lookup, mint}},
		{name: "a read where the write was asked is refused", call: writeToken,
			answer: set("permissions", map[string]string{"actions": "read", "metadata": "read"}),
			minted: "ghs_88_write_1", bodies: []string{writeBody}, sent: []string{lookup, mint}},
		{name: "an expired token is refused", call: writeToken, answer: set("expires_at", time.Now().Add(-time.Minute).UTC()),
			minted: "ghs_88_write_1", bodies: []string{writeBody}, sent: []string{lookup, mint}},
		{name: "a grant without Actions write mints nothing and force-cancels nothing", call: forceCancel,
			grant: map[string]string{"actions": "read", "contents": "read", "metadata": "read"}, refusal: ErrNoActionsWrite, sent: []string{lookup}},
		{name: "a grant without Actions mints no read token", call: readToken,
			grant: map[string]string{"contents": "write", "metadata": "read"}, refusal: ErrNoActionsRead, sent: []string{lookup}},
		{name: "a grant without Contents mints no read token", call: readToken,
			grant: map[string]string{"actions": "write", "metadata": "read"}, refusal: ErrNoContentsRead, sent: []string{lookup}},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			fake := startCancelGitHub(t)
			fake.change(func(f *cancelGitHub) {
				f.mintAnswer = row.answer
				if row.grant != nil {
					f.grants[cancelTestClientID] = row.grant
				}
				if row.list != "" {
					f.listAnswer = row.list
				}
			})
			cancel := fake.cancelClient(t)
			err := row.call(t.Context(), cancel)
			if row.token != "" {
				if err != nil || cancel.client.TokenScope(row.token) != InstallationScope(cancelTestInstallation) {
					t.Fatalf("err %v, scope of %s %q; want it registered under installation %d", err, row.token, cancel.client.TokenScope(row.token), cancelTestInstallation)
				}
			} else {
				if err == nil || row.refusal != nil && !errors.Is(err, row.refusal) {
					t.Fatalf("err %v; want a refusal (%v)", err, row.refusal)
				}
				if row.minted != "" && cancel.client.TokenScope(row.minted) != "" {
					t.Errorf("the refused token %s is registered under %s", row.minted, cancel.client.TokenScope(row.minted))
				}
			}
			if row.refusal == ErrNoActionsWrite {
				var grant *ActionsGrantError
				if !errors.As(err, &grant) || grant.InstallationID != cancelTestInstallation {
					t.Errorf("err = %#v, want an *ActionsGrantError naming installation %d", err, cancelTestInstallation)
				}
			}
			if got := fake.mintBodies(); !slices.Equal(got, row.bodies) {
				t.Errorf("mint bodies %q, want %q", got, row.bodies)
			}
			if got := fake.sent(); !slices.Equal(got, row.sent) {
				t.Errorf("requests %q, want %q", got, row.sent)
			}
			// A refused answer is not kept: the next call mints again.
			if row.minted != "" {
				sent := len(fake.sent())
				_ = row.call(t.Context(), cancel)
				if again := fake.since(sent); !slices.Contains(again, mint) {
					t.Errorf("after a refused answer the next call sent %q, want a mint again", again)
				}
			}
		})
	}
}

// Each verified token is cached until tokenExpirySlack before GitHub's expiry, one per repository
// and set, so a second use within that makes no token call, and the token past it is minted again.
// A use GitHub refuses with a 401, or with a 403 that is no rate limit, drops the token and makes
// the next use read the installation's grant again before it mints; a rate-limited 403 drops
// nothing. A grant taken away stops the write token's mint, and is found again once the grant read
// lapses, so no token or grant becomes a permanent no-op.
func TestCancelTokenCacheAndExpiry(t *testing.T) {
	t.Parallel()
	fake := startCancelGitHub(t)
	clock := &testClock{now: time.Now().UTC().Truncate(time.Second)}
	fake.change(func(f *cancelGitHub) { f.now = clock.Now })
	cancel := fake.cancelClient(t)
	cancel.client.now = clock.Now
	ctx := t.Context()
	const (
		lookup = "GET /repos/acme/web/installation jwt " + cancelTestClientID
		mint   = "POST /app/installations/88/access_tokens jwt " + cancelTestClientID
	)
	requireSent := func(t *testing.T, from int, want ...string) {
		t.Helper()
		if got := fake.since(from); !slices.Equal(got, want) {
			t.Fatalf("requests %q, want %q", got, want)
		}
	}
	forceCancel := func(t *testing.T, run int64, want int) {
		t.Helper()
		if status, err := cancel.ForceCancel(ctx, "acme", "web", run); err != nil || status != want {
			t.Fatalf("force-cancel of run %d: %d, %v; want %d", run, status, err, want)
		}
	}

	expires, err := cancel.ReadToken(ctx, "acme", "web")
	if err != nil || !expires.Equal(clock.Now().Add(time.Hour)) {
		t.Fatalf("the read token expires %v, %v; want an hour on", expires, err)
	}
	requireSent(t, 0, lookup, mint)
	sent := len(fake.sent())
	if again, err := cancel.ReadToken(ctx, "acme", "web"); err != nil || !again.Equal(expires) {
		t.Fatalf("the read token again expires %v, %v; want the cached one's %v", again, err, expires)
	}
	if _, status, _, err := cancel.Read(ctx, "acme", "web", "/repos/acme/web/actions/runs/5", ""); err != nil || status != http.StatusOK {
		t.Fatalf("read of run 5: %d, %v", status, err)
	}
	requireSent(t, sent, "GET /repos/acme/web/actions/runs/5 ghs_88_read_1")

	// The write token is cached apart from the read token, and minted with no new lookup.
	sent = len(fake.sent())
	forceCancel(t, 5, http.StatusAccepted)
	forceCancel(t, 6, http.StatusAccepted)
	requireSent(t, sent, mint, "POST /repos/acme/web/actions/runs/5/force-cancel ghs_88_write_2",
		"POST /repos/acme/web/actions/runs/6/force-cancel ghs_88_write_2")

	// Until tokenExpirySlack before GitHub's expiry the token serves; from then it is minted again.
	clock.advance(time.Hour - tokenExpirySlack - time.Second)
	sent = len(fake.sent())
	if again, err := cancel.ReadToken(ctx, "acme", "web"); err != nil || !again.Equal(expires) {
		t.Fatalf("the read token a second before its slack expires %v, %v; want the cached one's %v", again, err, expires)
	}
	requireSent(t, sent)
	clock.advance(time.Second)
	if fresh, err := cancel.ReadToken(ctx, "acme", "web"); err != nil || !fresh.Equal(clock.Now().Add(time.Hour)) {
		t.Fatalf("the read token at its slack expires %v, %v; want a new token's, an hour on", fresh, err)
	}
	requireSent(t, sent, lookup, mint)

	// A 401 drops the token: the next use reads the installation and its grant again, then mints.
	fake.change(func(f *cancelGitHub) {
		f.answer["POST /repos/acme/web/actions/runs/7/force-cancel"] = func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
			fmt.Fprint(w, `{"message":"Bad credentials"}`)
		}
	})
	forceCancel(t, 7, http.StatusUnauthorized)
	sent = len(fake.sent())
	forceCancel(t, 8, http.StatusAccepted)
	requireSent(t, sent, lookup, mint, "POST /repos/acme/web/actions/runs/8/force-cancel ghs_88_write_5")

	// A rate-limited 403 keeps the token.
	reset := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)
	fake.change(func(f *cancelGitHub) {
		f.answer["POST /repos/acme/web/actions/runs/9/force-cancel"] = func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("X-RateLimit-Remaining", "0")
			w.Header().Set("X-RateLimit-Reset", reset)
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, `{"message":"API rate limit exceeded for installation ID 88."}`)
		}
	})
	if status, err := cancel.ForceCancel(ctx, "acme", "web", 9); status != http.StatusForbidden || !isRateLimit(err) {
		t.Fatalf("a rate-limited force-cancel: %d, %v; want GitHub's 403 as a *RateLimitError", status, err)
	}
	sent = len(fake.sent())
	forceCancel(t, 10, http.StatusAccepted)
	requireSent(t, sent, "POST /repos/acme/web/actions/runs/10/force-cancel ghs_88_write_5")

	// A 403 that is no rate limit drops the read token too.
	fake.change(func(f *cancelGitHub) {
		f.answer["GET /repos/acme/web/actions/runs/11"] = func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, `{"message":"Resource not accessible by integration"}`)
		}
	})
	if _, status, _, err := cancel.Read(ctx, "acme", "web", "/repos/acme/web/actions/runs/11", ""); err != nil || status != http.StatusForbidden {
		t.Fatalf("a refused read: %d, %v; want GitHub's 403 for the caller", status, err)
	}
	sent = len(fake.sent())
	if _, status, _, err := cancel.Read(ctx, "acme", "web", "/repos/acme/web/actions/runs/12", ""); err != nil || status != http.StatusOK {
		t.Fatalf("the read after a refused one: %d, %v", status, err)
	}
	requireSent(t, sent, lookup, mint, "GET /repos/acme/web/actions/runs/12 ghs_88_read_6")

	// A grant without Actions write, found after a refusal, sends no mint and no force-cancel; the
	// grant read lapses, and the restored grant mints again.
	fake.change(func(f *cancelGitHub) {
		f.grants[cancelTestClientID] = map[string]string{"actions": "read", "contents": "read", "metadata": "read"}
		f.answer["POST /repos/acme/web/actions/runs/13/force-cancel"] = func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
		}
	})
	forceCancel(t, 13, http.StatusUnauthorized)
	sent = len(fake.sent())
	for _, run := range []int64{14, 15} {
		var grant *ActionsGrantError
		if status, err := cancel.ForceCancel(ctx, "acme", "web", run); status != 0 || !errors.As(err, &grant) || grant.InstallationID != cancelTestInstallation {
			t.Fatalf("force-cancel of run %d without the grant: %d, %v; want no request and an *ActionsGrantError", run, status, err)
		}
	}
	requireSent(t, sent, lookup)
	fake.change(func(f *cancelGitHub) {
		f.grants[cancelTestClientID] = map[string]string{"actions": "write", "contents": "read", "metadata": "read"}
	})
	clock.advance(installationsCacheTTL)
	sent = len(fake.sent())
	forceCancel(t, 16, http.StatusAccepted)
	requireSent(t, sent, lookup, mint, "POST /repos/acme/web/actions/runs/16/force-cancel ghs_88_write_7")
}

func isRateLimit(err error) bool {
	_, ok := AsRateLimit(err)
	return ok
}

// The cancel App's JWT calls are held and recorded under its own scope, app:<id>, and the primary
// App's under AppScope, so a limit either App meets holds that App alone, across processes. Calls
// made with a token stay under the token's installation, each App's installation apart.
func TestCancelAppLimitsAreIndependent(t *testing.T) {
	fake := startCancelGitHub(t)
	fake.change(func(f *cancelGitHub) {
		f.installations[primaryTestClientID] = primaryTestInstallation
		f.grants[primaryTestClientID] = map[string]string{"contents": "read", "metadata": "read"}
	})
	database := storetest.Open(t)
	_, pemText := testKeyPEM(t)
	primary, err := New(&auth.AppConfig{ClientID: primaryTestClientID, PEM: pemText}, fake.server.URL, WithLimits(ratelimit.New(database.Pool)))
	if err != nil {
		t.Fatalf("new primary client: %v", err)
	}
	cancel := fake.cancelClient(t, WithLimits(ratelimit.New(storetest.SecondProcess(t, database).Pool)))
	ledger := ratelimit.New(database.Pool)
	ctx := context.Background()
	signed := func(issuer string) int {
		n := 0
		for _, line := range fake.sent() {
			if strings.HasSuffix(line, " jwt "+issuer) {
				n++
			}
		}
		return n
	}

	// A limit on the primary App holds its JWT calls and none of the cancel App's.
	if err := ledger.Record(ctx, AppScope, time.Hour); err != nil {
		t.Fatalf("record the primary App's limit: %v", err)
	}
	githubapptest.HoldLimits(t, database, stagedAhead, AppScope)
	_, err = primary.Token(ctx, primaryTestInstallation)
	requireHeld(t, err, "the primary App's mint inside the primary App's limit")
	if _, err := cancel.ReadToken(ctx, "acme", "web"); err != nil {
		t.Fatalf("the cancel App's read token inside the primary App's limit: %v", err)
	}
	if got := signed(cancelTestClientID); got != 2 {
		t.Fatalf("the cancel App signed %d calls inside the primary App's limit, want its lookup and its mint", got)
	}
	if got := signed(primaryTestClientID); got != 0 {
		t.Fatalf("the primary App signed %d calls inside its own limit, want none", got)
	}

	// A limit GitHub answers the cancel App's JWT is recorded under app:<id>, and holds the cancel
	// App's calls alone.
	githubapptest.PassLimits(t, database)
	fake.change(func(f *cancelGitHub) {
		f.limited[cancelTestClientID+" POST /app/installations/88/access_tokens"] = true
	})
	_, err = cancel.WriteToken(ctx, "acme", "web")
	if limited, ok := AsRateLimit(err); !ok || limited.Held || limited.Status != http.StatusForbidden {
		t.Fatalf("the cancel App's limited mint: %v; want GitHub's own 403 as a *RateLimitError", err)
	}
	if wait := githubapptest.RecordedWait(t, database, AppIDScope(cancelTestAppID)); wait != time.Hour {
		t.Fatalf("the cancel App's limit was recorded under %s with %s, want GitHub's hour", AppIDScope(cancelTestAppID), wait)
	}
	if wait, _, err := ledger.Wait(ctx, AppScope); err != nil || wait != 0 {
		t.Fatalf("the primary App's scope holds %s (%v) after the cancel App's limit, want nothing", wait, err)
	}
	fake.change(func(f *cancelGitHub) { f.limited = map[string]bool{} })
	githubapptest.HoldLimits(t, database, stagedAhead, AppIDScope(cancelTestAppID))
	requests := len(fake.sent())
	_, err = cancel.WriteToken(ctx, "acme", "web")
	requireHeld(t, err, "the cancel App's mint inside its own limit")
	if got := len(fake.sent()); got != requests {
		t.Fatalf("GitHub got %d requests inside the cancel App's limit, want none", got-requests)
	}
	primaryToken, err := primary.Token(ctx, primaryTestInstallation)
	if err != nil {
		t.Fatalf("the primary App's mint inside the cancel App's limit: %v", err)
	}

	// Each App's token calls are held under its own installation's scope.
	githubapptest.PassLimits(t, database)
	if err := ledger.Record(ctx, InstallationScope(cancelTestInstallation), time.Hour); err != nil {
		t.Fatalf("record the cancel installation's limit: %v", err)
	}
	githubapptest.HoldLimits(t, database, stagedAhead, InstallationScope(cancelTestInstallation))
	_, _, _, err = cancel.Read(ctx, "acme", "web", "/repos/acme/web/actions/runs/5", "")
	requireHeld(t, err, "the cancel's read inside its installation's limit")
	_, err = cancel.ForceCancel(ctx, "acme", "web", 5)
	requireHeld(t, err, "the cancel's force-cancel inside its installation's limit")
	if _, status, _, err := primary.Read(ctx, primaryToken, "/repos/acme/web/issues/2"); err != nil || status != http.StatusOK {
		t.Fatalf("the primary's read inside the cancel installation's limit: %d, %v; want GitHub's 200", status, err)
	}
	for _, line := range fake.sent() {
		if strings.Contains(line, "/actions/runs/5") {
			t.Fatalf("GitHub was sent %q inside the cancel installation's limit", line)
		}
	}
}

// Every attempt the cancel client makes is observed with its endpoint's template, never its path or
// query, the cancel App's ID, the installation, GitHub's status and the rate-limit headers the
// answer carried, absent ones absent: the installation lookup and the mints its JWT signs, each
// kind of read with the read token, a conditional read GitHub answers 304, and force-cancels
// answered 202 and 409 with the write token. Each request carries the headers its kind needs and
// no other, and each call made with a token is counted on the process's rate counter under the
// caller kind its context carries.
func TestCancelRequestHeadersAndKinds(t *testing.T) {
	t.Parallel()
	const (
		head   = "0123456789abcdef0123456789abcdef01234567"
		runs   = "/repos/acme/web/actions/workflows/ci.yaml/runs?event=merge_group&per_page=10&exclude_pull_requests=true"
		branch = "/repos/acme/web/git/ref/heads/gh-readonly-queue/main/pr-17-" + head
		range_ = "/repos/acme/web/compare/" + head + "...main"
	)
	reset := time.Now().Add(30 * time.Minute).Unix()
	rate := func(remaining int64) RateHeaders {
		return RateHeaders{
			Resource: "core", Limit: 5000, Remaining: remaining, Used: 5000 - remaining, Reset: reset,
			HasResource: true, HasLimit: true, HasRemaining: true, HasUsed: true, HasReset: true,
		}
	}
	headers := func(remaining int64) map[string]string {
		return map[string]string{
			"X-RateLimit-Resource": "core", "X-RateLimit-Limit": "5000", "X-RateLimit-Remaining": strconv.FormatInt(remaining, 10),
			"X-RateLimit-Used": strconv.FormatInt(5000-remaining, 10), "X-RateLimit-Reset": strconv.FormatInt(reset, 10),
		}
	}
	answer := func(remaining int64, status int, body string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			setHeaders(w, headers(remaining))
			w.WriteHeader(status)
			fmt.Fprint(w, body)
		}
	}
	fake := startCancelGitHub(t)
	fake.change(func(f *cancelGitHub) {
		f.appRate = headers(4990)
		f.answer["GET /repos/acme/web/actions/workflows/ci.yaml/runs"] = answer(4999, http.StatusOK, `{"total_count":0,"workflow_runs":[]}`)
		f.answer["GET /repos/acme/web/actions/runs/5"] = func(w http.ResponseWriter, r *http.Request) {
			setHeaders(w, headers(4998))
			w.Header().Set("ETag", `"run-5"`)
			if r.Header.Get("If-None-Match") == `"run-5"` {
				w.WriteHeader(http.StatusNotModified)
				return
			}
			fmt.Fprint(w, `{"id":5,"status":"queued"}`)
		}
		f.answer["GET /repos/acme/web/git/ref/heads/gh-readonly-queue/main/pr-17-"+head] = func(w http.ResponseWriter, _ *http.Request) {
			fmt.Fprintf(w, `{"ref":"refs/heads/gh-readonly-queue/main/pr-17-%s","object":{"sha":%q}}`, head, head)
		}
		f.answer["GET /repos/acme/web/compare/"+head+"...main"] = answer(4997, http.StatusOK, `{"status":"behind"}`)
		f.answer["POST /repos/acme/web/actions/runs/5/force-cancel"] = answer(4996, http.StatusAccepted, "")
		f.answer["POST /repos/acme/web/actions/runs/6/force-cancel"] = answer(4995, http.StatusConflict, `{"message":"Cannot cancel a workflow run that is completed."}`)
	})
	counter := githubrate.NewCounter()
	cancel := fake.cancelClient(t, WithRateCounter(counter))
	var observed []RequestAnswer
	ctx := githubrate.WithCaller(WithRequestObserver(t.Context(), func(answer RequestAnswer) { observed = append(observed, answer) }), "merge_group_cancel")

	for _, read := range []struct{ path, etag string }{{runs, ""}, {"/repos/acme/web/actions/runs/5", ""}, {"/repos/acme/web/actions/runs/5", `"run-5"`}, {branch, ""}, {range_, ""}} {
		if _, _, _, err := cancel.Read(ctx, "acme", "web", read.path, read.etag); err != nil {
			t.Fatalf("read %s: %v", read.path, err)
		}
	}
	for _, cancelled := range []struct {
		run  int64
		want int
	}{{5, http.StatusAccepted}, {6, http.StatusConflict}} {
		if status, err := cancel.ForceCancel(ctx, "acme", "web", cancelled.run); err != nil || status != cancelled.want {
			t.Fatalf("force-cancel of run %d: %d, %v; want %d", cancelled.run, status, err, cancelled.want)
		}
	}
	// A path outside the repository is refused before anything is sent.
	for _, path := range []string{"/repos/acme/other/actions/runs/5", "/repos/acme/web/../other/actions/runs/5", "/repos/acme/web/%2e%2e/other", "/repos/acme/web/", "/installation/repositories"} {
		if _, _, _, err := cancel.Read(ctx, "acme", "web", path, ""); err == nil {
			t.Errorf("read of %s: want a refusal", path)
		}
	}

	const app = cancelTestAppID
	jwtRate := rate(4990)
	want := []RequestAnswer{
		{Method: "GET", PathTemplate: "/repos/{owner}/{repo}/installation", Answer: 200, AppID: app, Rate: jwtRate},
		{Method: "POST", PathTemplate: "/app/installations/{installation}/access_tokens", Installation: cancelTestInstallation, Answer: 201, AppID: app, Rate: jwtRate},
		{Method: "GET", PathTemplate: "/repos/{owner}/{repo}/actions/workflows/{workflow}/runs", Installation: cancelTestInstallation, Answer: 200, AppID: app, Rate: rate(4999)},
		{Method: "GET", PathTemplate: "/repos/{owner}/{repo}/actions/runs/{id}", Installation: cancelTestInstallation, Answer: 200, AppID: app, Rate: rate(4998)},
		{Method: "GET", PathTemplate: "/repos/{owner}/{repo}/actions/runs/{id}", Installation: cancelTestInstallation, Answer: 304, AppID: app, Rate: rate(4998)},
		{Method: "GET", PathTemplate: "/repos/{owner}/{repo}/git/ref/heads/{branch}", Installation: cancelTestInstallation, Answer: 200, AppID: app},
		{Method: "GET", PathTemplate: "/repos/{owner}/{repo}/compare/{range}", Installation: cancelTestInstallation, Answer: 200, AppID: app, Rate: rate(4997)},
		{Method: "POST", PathTemplate: "/app/installations/{installation}/access_tokens", Installation: cancelTestInstallation, Answer: 201, AppID: app, Rate: jwtRate},
		{Method: "POST", PathTemplate: "/repos/{owner}/{repo}/actions/runs/{id}/force-cancel", Installation: cancelTestInstallation, Answer: 202, AppID: app, Rate: rate(4996)},
		{Method: "POST", PathTemplate: "/repos/{owner}/{repo}/actions/runs/{id}/force-cancel", Installation: cancelTestInstallation, Answer: 409, AppID: app, Rate: rate(4995)},
	}
	if !reflect.DeepEqual(observed, want) {
		t.Errorf("observed %+v, want %+v", observed, want)
	}

	fake.mu.Lock()
	requests := slices.Clone(fake.requests)
	fake.mu.Unlock()
	signers := map[string]string{}
	for _, request := range requests {
		method, rest, _ := strings.Cut(request.line, " ")
		target, signer, _ := strings.Cut(rest, " ")
		signers[method+" "+target] = signer
		if request.accept != mediaTypeJSON {
			t.Errorf("%s asked for %q, want %q", request.line, request.accept, mediaTypeJSON)
		}
		mint := strings.HasSuffix(target, "/access_tokens")
		if mint != (request.contentType == "application/json") || !mint && request.body != "" {
			t.Errorf("%s sent Content-Type %q and body %q; only a mint sends a body", request.line, request.contentType, request.body)
		}
		if conditional := request.ifNoneMatch != ""; conditional && request.ifNoneMatch != `"run-5"` {
			t.Errorf("%s sent If-None-Match %q", request.line, request.ifNoneMatch)
		}
	}
	for target, signer := range map[string]string{
		"GET /repos/acme/web/installation":         "jwt " + cancelTestClientID,
		"POST /app/installations/88/access_tokens": "jwt " + cancelTestClientID,
		"GET " + runs:                        "ghs_88_read_1",
		"GET /repos/acme/web/actions/runs/5": "ghs_88_read_1",
		"GET " + branch:                      "ghs_88_read_1",
		"GET " + range_:                      "ghs_88_read_1",
		"POST /repos/acme/web/actions/runs/5/force-cancel": "ghs_88_write_2",
		"POST /repos/acme/web/actions/runs/6/force-cancel": "ghs_88_write_2",
	} {
		if signers[target] != signer {
			t.Errorf("%s was signed by %q, want %q", target, signers[target], signer)
		}
	}
	if len(signers) != 8 {
		t.Errorf("GitHub was sent %d kinds of request, want 8: %q", len(signers), signers)
	}
	conditional := 0
	for _, request := range requests {
		if request.ifNoneMatch != "" {
			conditional++
		}
	}
	if conditional != 1 {
		t.Errorf("%d requests sent If-None-Match, want the one conditional read", conditional)
	}

	// Each call made with a token, the 304 aside, which GitHub charges nothing for, and the ref read,
	// whose answer named no budget, is counted under the caller kind its context carried.
	if core, _ := counter.Own(strconv.Itoa(cancelTestInstallation)); !maps.Equal(core, map[string]int{"merge_group_cancel": 5}) {
		t.Errorf("the rate counter counted %v on installation %d's core budget, want 5 under merge_group_cancel", core, cancelTestInstallation)
	}
}

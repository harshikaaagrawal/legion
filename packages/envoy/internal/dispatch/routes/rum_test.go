package routes

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/auth"
	"github.com/sjawhar/envoy/internal/dispatch/identity"
)

const (
	testRUMDispatchOrigin = "https://dispatch.example"
	testRUMForwardURL     = testRUMDispatchOrigin + "/api/v2/rum/forward"
	testRUMPerson         = "rum-fixture@d.example"
)

func rumFixtureConfig(t *testing.T, capture *httptest.Server) *RUMConfig {
	t.Helper()
	origin, err := url.Parse(capture.URL)
	if err != nil {
		t.Fatal(err)
	}
	return &RUMConfig{
		ApplicationID: "fixture-app",
		ClientToken:   "fixture-token",
		Site:          "us3.datadoghq.com",
		Env:           "fixture",
		IntakeOrigin:  *origin,
	}
}

func rumForwardTarget(target string) string {
	return "?ddforward=" + url.QueryEscape(target)
}

type cancelRUMBodyAtEOF struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (body cancelRUMBodyAtEOF) Read(p []byte) (int, error) {
	n, err := body.ReadCloser.Read(p)
	if err == io.EOF {
		body.cancel()
	}
	return n, err
}

func TestRUMForwardKeepsOnlyIntakeRequest(t *testing.T) {
	t.Parallel()
	type intakeRequest struct {
		method, uri, host string
		headers           http.Header
		body              []byte
		err               error
	}
	requests := make(chan intakeRequest, 1)
	capture := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		select {
		case requests <- intakeRequest{r.Method, r.RequestURI, r.Host, r.Header.Clone(), body, err}:
		default:
			t.Error("the intake received another request before the previous capture was checked")
			http.Error(w, "unexpected extra intake request", http.StatusInternalServerError)
			return
		}
		w.Header().Set("X-Intake-Only", "must not be relayed")
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, "must not be relayed")
	}))
	t.Cleanup(capture.Close)
	handler, _ := newTestRouterWith(t, func(options *AppContextOptions) {
		options.RUM = rumFixtureConfig(t, capture)
		options.ServerURL = testRUMDispatchOrigin
	})

	const target = "/api/v2/rum?ddsource=browser&dd-api-key=fixture-token&dd-evp-origin-version=7.3.0%2bfixture&" +
		"dd-evp-origin=browser&dd-request-id=sample&application.id=fixture-app&batch_time=123&" +
		"_dd.api=fetch&_dd.retry_count=1&_dd.retry_after=503"
	pattern := []byte{0x00, 0x80, '\n', 0xff}
	for _, test := range []struct {
		name        string
		body        []byte
		cancelAtEOF bool
	}{
		{name: "raw body", body: pattern},
		{name: "body at the limit", body: bytes.Repeat(pattern, maxRUMBodyBytes/len(pattern)+1)[:maxRUMBodyBytes]},
		{name: "client disconnects after body", body: []byte("{\"type\":\"view\"}\n{\"type\":\"action\"}"), cancelAtEOF: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, testRUMForwardURL+rumForwardTarget(target)+
				"&ddforwardSubdomain=not-the-intake&ddsource=not-the-source", bytes.NewReader(test.body))
			if test.cancelAtEOF {
				ctx, cancel := context.WithCancel(req.Context())
				defer cancel()
				req = req.WithContext(ctx)
				req.Body = cancelRUMBodyAtEOF{ReadCloser: req.Body, cancel: cancel}
			}
			req.Header.Set("Origin", testRUMDispatchOrigin)
			req.Header.Set("Content-Type", "text/plain;charset=UTF-8")
			req.Header.Set("User-Agent", "fixture-browser")
			private := []string{"Cookie", "Authorization", "X-Forwarded-For", "Forwarded", "X-Forwarded-Host", "X-Real-IP",
				identity.IAPAssertionHeader, "X-Goog-Authenticated-User-Email", "X-Arbitrary"}
			for _, header := range private {
				req.Header.Set(header, "fixture-private")
			}
			req.Header.Set(identity.UserHeader, testRUMPerson)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, req)
			if test.cancelAtEOF && req.Context().Err() != context.Canceled {
				t.Error("the request context was not canceled at EOF")
			}
			if response.Code != http.StatusAccepted || response.Body.Len() != 0 || response.Header().Get("X-Intake-Only") != "" {
				t.Errorf("forward response = %d with %d body bytes, want only the intake's 202", response.Code, response.Body.Len())
			}
			select {
			case got := <-requests:
				if got.method != http.MethodPost || got.uri != target || got.host != strings.TrimPrefix(capture.URL, "http://") {
					t.Errorf("the capture received the wrong method, target or host")
				}
				if got.err != nil || !bytes.Equal(got.body, test.body) {
					t.Errorf("intake read %d bytes (%v), want the original %d bytes unchanged", len(got.body), got.err, len(test.body))
				}
				if got.headers.Get("Content-Type") != req.Header.Get("Content-Type") || got.headers.Get("User-Agent") == req.Header.Get("User-Agent") {
					t.Error("the forward must preserve the SDK's media type, not the browser user agent")
				}
				for _, header := range append(private, "Origin", identity.UserHeader) {
					if got.headers.Get(header) != "" {
						t.Errorf("intake received browser header %s", header)
					}
				}
			default:
				t.Fatal("the forward answered without contacting the intake")
			}
		})
	}
}

func TestRUMForwardRejectsWithoutContactingIntake(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	capture := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(capture.Close)
	handler, _ := newTestRouterWith(t, func(options *AppContextOptions) {
		sessions := &memorySessionStore{generations: map[string]int64{testRUMPerson: 0}}
		options.Sessions = sessions
		options.Identity = identity.CookieIdentity{SigningKey: testSigningKey, Sessions: sessions}
		options.AgentTokens = sharedAgentTokens(t, "agent-token")
		options.RUM = rumFixtureConfig(t, capture)
		options.ServerURL = testRUMDispatchOrigin
	})
	cookie, err := http.ParseSetCookie(auth.IssueSessionCookie(testRUMPerson, 0, testSigningKey, false))
	if err != nil {
		t.Fatal(err)
	}
	valid := rumForwardTarget("/api/v2/rum")
	oversized := make([]byte, maxRUMBodyBytes+1)
	for _, test := range []struct {
		name, query, code                                  string
		status                                             int
		guest, bearer, crossOrigin, tooLarge, chunked, get bool
	}{
		{name: "no person", query: valid, code: "NO_IDENTITY", status: 401, guest: true},
		{name: "agent token only", query: valid, code: "NO_IDENTITY", status: 401, guest: true, bearer: true},
		{name: "foreign origin with cookie and bearer", query: valid, code: "ORIGIN_REFUSED", status: 403, crossOrigin: true, bearer: true},
		{name: "not a POST", query: valid, code: "NO_ROUTE", status: 404, get: true},
		{name: "missing ddforward", code: "INVALID_QUERY", status: 400},
		{name: "duplicate ddforward", query: valid + "&ddforward=" + url.QueryEscape("/api/v2/rum"), code: "INVALID_QUERY", status: 400},
		{name: "malformed ddforward", query: "?ddforward=%XX", code: "INVALID_QUERY", status: 400},
		{name: "replay", query: rumForwardTarget("/api/v2/replay"), code: "INVALID_QUERY", status: 400},
		{name: "child endpoint", query: rumForwardTarget("/api/v2/rum/other"), code: "INVALID_QUERY", status: 400},
		{name: "absolute URL", query: rumForwardTarget(capture.URL + "/api/v2/rum"), code: "INVALID_QUERY", status: 400},
		{name: "network path with userinfo", query: rumForwardTarget("//user@" + strings.TrimPrefix(capture.URL, "http://") + "/api/v2/rum"), code: "INVALID_QUERY", status: 400},
		{name: "encoded path", query: rumForwardTarget("/api/v2/%72um"), code: "INVALID_QUERY", status: 400},
		{name: "fragment", query: rumForwardTarget("/api/v2/rum?ddsource=browser#"), code: "INVALID_QUERY", status: 400},
		{name: "over length limit", query: valid, code: "REQUEST_TOO_LARGE", status: 413, tooLarge: true},
		{name: "over limit with unknown length", query: valid, code: "REQUEST_TOO_LARGE", status: 413, tooLarge: true, chunked: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			method := http.MethodPost
			if test.get {
				method = http.MethodGet
			}
			var body io.Reader
			if test.tooLarge {
				body = bytes.NewReader(oversized)
			}
			req := httptest.NewRequest(method, testRUMForwardURL+test.query, body)
			if test.chunked {
				req.ContentLength = -1
				req.TransferEncoding = []string{"chunked"}
			}
			if !test.guest {
				req.AddCookie(cookie)
			}
			if test.bearer {
				req.Header.Set("Authorization", "Bearer agent-token")
			}
			origin := testRUMDispatchOrigin
			if test.crossOrigin {
				origin = "https://elsewhere.example"
			}
			req.Header.Set("Origin", origin)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, req)
			refusal := requireCodedRefusal(t, test.name, response, test.status, test.code)
			if test.tooLarge && !strings.Contains(refusal.Error, strconv.Itoa(maxRUMBodyBytes)) {
				t.Error("size refusal did not explain the body limit")
			}
			if n := calls.Load(); n != 0 {
				t.Errorf("refused requests reached the intake %d times", n)
			}
		})
	}
}

func TestRUMForwardReturnsRedirectWithoutFollowingIt(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	capture := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path == "/api/v2/rum" {
			w.Header().Set("Location", "/other")
			w.WriteHeader(http.StatusTemporaryRedirect)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(capture.Close)
	handler, _ := newTestRouterWith(t, func(options *AppContextOptions) {
		options.RUM = rumFixtureConfig(t, capture)
	})
	req := httptest.NewRequest(http.MethodPost, testRUMForwardURL+rumForwardTarget("/api/v2/rum"), strings.NewReader("fixture"))
	req.Header.Set(identity.UserHeader, testRUMPerson)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, req)
	if response.Code != http.StatusTemporaryRedirect || response.Header().Get("Location") != "" || calls.Load() != 1 {
		t.Fatalf("got status %d after %d intake calls; want 307 without redirecting the forward or browser", response.Code, calls.Load())
	}
}

func TestRUMForwardIsDisabledWithoutSettings(t *testing.T) {
	t.Parallel()
	handler, _ := newTestRouter(t)
	req := httptest.NewRequest(http.MethodPost, testRUMForwardURL+rumForwardTarget("/api/v2/rum"), nil)
	req.Header.Set(identity.UserHeader, testRUMPerson)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, req)
	requireCodedRefusal(t, "no RUM settings", response, http.StatusServiceUnavailable, "RUM_DISABLED")
}

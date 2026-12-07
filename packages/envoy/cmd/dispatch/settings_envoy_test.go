package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/routes"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/googleidentity"
	"github.com/sjawhar/envoy/internal/session"
)

var _ = declareSettingReaderCases(map[string]func(t *testing.T){
	"ENVOY_URL": func(t *testing.T) {
		if boot := resolveWith(t, nil); boot.EnvoyURL != "http://127.0.0.1:9020" {
			t.Errorf("unset: EnvoyURL = %q", boot.EnvoyURL)
		}
		if boot := resolveWith(t, map[string]string{"ENVOY_URL": "http://listener.example:9020/"}); boot.EnvoyURL != "http://listener.example:9020" {
			t.Errorf("EnvoyURL = %q", boot.EnvoyURL)
		}
		refusedWith(t, map[string]string{"ENVOY_URL": "listener.example:9020"}, "ENVOY_URL")
	},
	"ENVOY_SESSION_LIVE_WINDOW": func(t *testing.T) {
		// The window the outbox judges a role route's holder by (roleHolderWindows,
		// roles.NewBuckets): a holder that registered 10 minutes ago is live under a window
		// the deployment widened, and unresponsive under the compiled five minutes, which
		// holds its event pending rather than forwarding it.
		holder := session.SessionEntry{UpdatedAt: time.Now().Add(-10 * time.Minute).UnixMilli()}
		if state := resolveWith(t, map[string]string{"ENVOY_SESSION_LIVE_WINDOW": "30m"}).RoleHolderWindows.EntryState(holder); state != session.Live {
			t.Errorf("ENVOY_SESSION_LIVE_WINDOW=30m: a holder that registered 10m ago reads %s, want live", state)
		}
		if state := resolveWith(t, nil).RoleHolderWindows.EntryState(holder); state != session.Unresponsive {
			t.Errorf("unset: a holder that registered 10m ago reads %s, want unresponsive on the compiled 5m window", state)
		}
		refusedWith(t, map[string]string{"ENVOY_SESSION_LIVE_WINDOW": "0s"}, "ENVOY_SESSION_LIVE_WINDOW")
	},
	"ENVOY_SESSION_GONE_HORIZON": func(t *testing.T) {
		// The horizon that decides whether a stalled holder's event waits for it or is
		// counted reached with nothing sent (forwardOf). A deployment that raises it for a
		// stall longer than an hour raises it here too: with the raise in the listener
		// alone, Dispatch calls gone a holder whose role that listener still keeps, and the
		// event reaches it never (dispatch://INFRA-392).
		holder := session.SessionEntry{UpdatedAt: time.Now().Add(-90 * time.Minute).UnixMilli()}
		if state := resolveWith(t, map[string]string{"ENVOY_SESSION_GONE_HORIZON": "3h"}).RoleHolderWindows.EntryState(holder); state != session.Unresponsive {
			t.Errorf("ENVOY_SESSION_GONE_HORIZON=3h: a holder that registered 90m ago reads %s, want unresponsive", state)
		}
		if state := resolveWith(t, nil).RoleHolderWindows.EntryState(holder); state != session.Gone {
			t.Errorf("unset: a holder that registered 90m ago reads %s, want gone on the compiled 1h horizon", state)
		}
		refusedWith(t, map[string]string{"ENVOY_SESSION_GONE_HORIZON": "-1m"}, "ENVOY_SESSION_GONE_HORIZON")
	},
	"ENVOY_TOKEN": func(t *testing.T) {
		// The bearer the Envoy listener receives when a signed-in human's GET /api/v1/agents
		// reads its sessions.
		sent := func(overrides map[string]string) string {
			t.Helper()
			authorization := make(chan string, 1)
			listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				authorization <- r.Header.Get("Authorization")
				_, _ = w.Write([]byte("[]"))
			}))
			defer listener.Close()
			overrides["ENVOY_URL"] = listener.URL
			request := signedIn(t, httptest.NewRequest(http.MethodGet, "/api/v1/agents", nil), "alice")
			response := httptest.NewRecorder()
			routerFor(t, resolveWith(t, overrides), routes.AppContextOptions{Store: storetest.Open(t)}).ServeHTTP(response, request)
			if response.Code != http.StatusOK {
				t.Fatalf("GET /api/v1/agents: %d %s", response.Code, response.Body.String())
			}
			select {
			case got := <-authorization:
				return got
			default:
				t.Fatal("GET /api/v1/agents answered without calling the listener")
				return ""
			}
		}
		if got := sent(map[string]string{"ENVOY_TOKEN": "listener-token"}); got != "Bearer listener-token" {
			t.Errorf("ENVOY_TOKEN"+"=listener-token: the listener received Authorization %q", got)
		}
		if got := sent(map[string]string{}); got != "" {
			t.Errorf("unset: the listener received Authorization %q, want none", got)
		}
	},
	"ENVOY_ACCOUNT_TOKEN_FILE": func(t *testing.T) {
		// The bearer the Envoy listener receives on GET /api/v1/agents's read of its sessions:
		// what the file holds when the call is made, trimmed, in ENVOY_TOKEN's place; beside
		// ENVOY_TOKEN, the file's token, again after the listener's 401 (the file read once
		// more), and the shared token only once the listener has refused it twice, as a
		// listener of the release before refuses it.
		tokenFile := writeFile(t, "listener-account-token", "account-token\n")
		if got := listenerBearers(t, map[string]string{"ENVOY_ACCOUNT_TOKEN_FILE": " " + tokenFile + " "}, "Bearer account-token"); strings.Join(got, ",") != "Bearer account-token" {
			t.Errorf("ENVOY_ACCOUNT_TOKEN_FILE: the listener received Authorization %q, want the file's token alone", got)
		}
		if got := listenerBearers(t, map[string]string{"ENVOY_ACCOUNT_TOKEN_FILE": tokenFile, "ENVOY_TOKEN": "listener-token"}, "Bearer listener-token"); strings.Join(got, ",") != "Bearer account-token,Bearer account-token,Bearer listener-token" {
			t.Errorf("both set: the listener received Authorization %q, want the file's token twice, then on its second 401 the shared token", got)
		}
	},
	"ENVOY_ACCOUNT_GOOGLE_AUDIENCE": func(t *testing.T) {
		// The bearer the Envoy listener receives is the identity token the metadata server
		// minted for the audience, trimmed; set with ENVOY_ACCOUNT_TOKEN_FILE, startup is
		// refused, naming both.
		const minted = "eyJhbGciOiJub25lIn0.eyJleHAiOjQxMDI0NDQ4MDB9.c2ln"
		audiences := make(chan string, 1)
		metadata := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Metadata-Flavor", "Google")
			if r.URL.Path == "/computeMetadata/v1/instance/service-accounts/default/identity" {
				select {
				case audiences <- r.URL.Query().Get("audience"):
				default:
				}
				_, _ = w.Write([]byte(minted))
				return
			}
			http.NotFound(w, r)
		}))
		defer metadata.Close()
		t.Setenv(googleidentity.MetadataHostVar, strings.TrimPrefix(metadata.URL, "http://"))
		if got := listenerBearers(t, map[string]string{"ENVOY_ACCOUNT_GOOGLE_AUDIENCE": " envoy-listener "}, "Bearer "+minted); strings.Join(got, ",") != "Bearer "+minted {
			t.Errorf("ENVOY_ACCOUNT_GOOGLE_AUDIENCE: the listener received Authorization %q, want the minted token alone", got)
		}
		if got := <-audiences; got != "envoy-listener" {
			t.Errorf("the metadata server was asked for audience %q, want envoy-listener", got)
		}
		refusedWith(t, map[string]string{"ENVOY_ACCOUNT_GOOGLE_AUDIENCE": "envoy-listener", "ENVOY_ACCOUNT_TOKEN_FILE": "/run/token"}, "ENVOY_ACCOUNT_GOOGLE_AUDIENCE")
	},
})

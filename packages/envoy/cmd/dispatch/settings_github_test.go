package main

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/cmdtest"
	"github.com/sjawhar/envoy/internal/dispatch/auth"
	"github.com/sjawhar/envoy/internal/dispatch/cireconcile"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp/githubapptest"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/routes"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/githubappjwt"
	"github.com/sjawhar/envoy/internal/logtest"
	"github.com/sjawhar/envoy/internal/testnats"
)

var _ = declareSettingReaderCases(map[string]func(t *testing.T){
	"DISPATCH_APP_CLIENT_ID": func(t *testing.T) {
		if clientID, source, err := loadApp(t, map[string]string{"DISPATCH_APP_CLIENT_ID": "Iv1.env"}); err != nil || clientID != "Iv1.env" || source != "env" {
			t.Errorf("set: client %q from %q, %v; want the variable over app.json", clientID, source, err)
		}
		if clientID, source, err := loadApp(t, nil); err != nil || clientID != "Iv1.file" || !strings.HasPrefix(source, "file:") {
			t.Errorf("unset: client %q from %q, %v; want app.json's", clientID, source, err)
		}
	},
	"DISPATCH_APP_PEM_B64": func(t *testing.T) {
		// The variable holds the App's PEM as GKE Secret Sync copies it from Secret Manager,
		// or the base64 of that PEM; a key that does not parse is refused at load, naming the
		// variable and the form it came in, and never quoting the value.
		key, pkcs1 := githubapptest.Key(t)
		pkcs8Bytes, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		pkcs8 := string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8Bytes}))
		encoded := base64.StdEncoding.EncodeToString([]byte(pkcs1))
		var wrapped strings.Builder // base64 as the base64 command prints it: 76 columns a line
		for rest := encoded; rest != ""; {
			line := rest[:min(76, len(rest))]
			rest = rest[len(line):]
			wrapped.WriteString(line + "\n")
		}
		garbageArmour := strings.Join([]string{
			"----", "-BEGIN RSA PRIVATE KEY-----\n",
			"bm90IGEga2V5\n",
			"----", "-END RSA PRIVATE KEY-----\n",
		}, "")
		load := func(value string) (*auth.AppConfig, error) {
			values := map[string]string{"DISPATCH_APP_CLIENT_ID": "Iv1.env", "DISPATCH_APP_PEM_B64": value}
			app, _, err := loadAppCredentials(envGetter(values), t.TempDir())
			return app, err
		}
		for _, tc := range []struct {
			name, value string
			want        string   // the PEM the App holds, when it loads
			refusal     []string // what the error names, when it is refused
		}{
			{name: "a plain PEM", value: pkcs1, want: pkcs1},
			{name: "base64 of the PEM", value: encoded, want: pkcs1},
			{name: "base64 wrapped at 76 columns", value: wrapped.String(), want: pkcs1},
			{name: "a PKCS8 plain PEM", value: pkcs8, want: pkcs8},
			{name: "not base64", value: "not base64!", refusal: []string{"DISPATCH_APP_PEM_B64"}},
			{name: "base64 of no key", value: base64.StdEncoding.EncodeToString([]byte("app private key")), refusal: []string{"DISPATCH_APP_PEM_B64", "base64 of a PEM"}},
			{name: "PEM armour around garbage", value: garbageArmour, refusal: []string{"DISPATCH_APP_PEM_B64", "plain PEM"}},
			{name: "empty or unset"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				app, err := load(tc.value)
				if tc.refusal == nil {
					if err != nil || app == nil || app.PEM != tc.want {
						t.Fatalf("err = %v, App loaded %t, PEM as given %t; want an App holding the case's PEM", err, app != nil, app != nil && app.PEM == tc.want)
					}
					if tc.want != "" {
						if _, err := githubappjwt.ParseKey(app.PEM); err != nil {
							t.Errorf("the App's PEM does not parse: %v", err)
						}
					}
					return
				}
				if err == nil {
					t.Fatalf("app %+v; want a refusal naming %q", app, tc.refusal)
				}
				for _, want := range tc.refusal {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("err = %v, want it to name %q", err, want)
					}
				}
				// No part of the value or of the key reaches the message: neither whole,
				// nor any of their lines.
				for _, text := range []string{tc.value, pkcs1, pkcs8, encoded} {
					for _, part := range append([]string{text}, strings.Split(text, "\n")...) {
						if part = strings.TrimSpace(part); part != "" && strings.Contains(err.Error(), part) {
							t.Errorf("err = %v quotes %q", err, part)
						}
					}
				}
			})
		}
	},
	"DISPATCH_APP_ID": func(t *testing.T) {
		app, _, err := loadAppCredentials(envGetter(map[string]string{"DISPATCH_APP_CLIENT_ID": "Iv1.env", "DISPATCH_APP_ID": "4242"}), t.TempDir())
		if err != nil || app.ID != 4242 {
			t.Errorf("app %+v, %v", app, err)
		}
		if _, _, err := loadApp(t, map[string]string{"DISPATCH_APP_CLIENT_ID": "Iv1.env", "DISPATCH_APP_ID": "app"}); err == nil || !strings.Contains(err.Error(), "DISPATCH_APP_ID") {
			t.Errorf("not an integer: err = %v, want a refusal naming DISPATCH_APP_ID", err)
		}
	},
	"DISPATCH_REVIEWER_APP_ID": func(t *testing.T) {
		boot := resolveWith(t, map[string]string{"DISPATCH_REVIEWER_APP_ID": " 05341243 "})
		if boot.VerdictAppID != "5341243" {
			t.Errorf("legacy VerdictAppID = %q, want %q", boot.VerdictAppID, "5341243")
		}
		var logged cmdtest.LockedBuffer
		logtest.SetDefault(t, slog.NewJSONHandler(&logged, nil))
		for _, value := range []string{"x", "0", "-1", "5341243x", "5 341 243"} {
			start := len(logged.String())
			if boot := resolveWith(t, map[string]string{"DISPATCH_REVIEWER_APP_ID": value}); boot.VerdictAppID != value {
				t.Errorf("legacy %q: VerdictAppID = %q, want an unmatched value", value, boot.VerdictAppID)
			}
			var warning struct {
				Level   string `json:"level"`
				Message string `json:"msg"`
				Value   string `json:"value"`
			}
			if err := json.Unmarshal([]byte(logged.String()[start:]), &warning); err != nil || warning.Level != "WARN" || warning.Value != value || !strings.Contains(warning.Message, "DISPATCH_REVIEWER_APP_ID") {
				t.Errorf("invalid legacy value %q: warning = %+v, decode error = %v", value, warning, err)
			}
		}
		// The former setting supplies the same verdict App ID as the current setting.
		_, url := testnats.Start(t)
		_, pemText := githubapptest.Key(t)
		reconciler, err := ciReconciler(startDispatchStream(t, []string{url}, nil), &store.Store{},
			&auth.AppConfig{ClientID: "Iv1.reviewer", PEM: pemText}, "", boot.VerdictAppID, cireconcile.Interval, &registeredInstance{}, nil, newCIVerifyWatch(), refs.Renames{})
		if err != nil || reconciler == nil {
			t.Fatalf("build the CI reconcile pass: %+v, %v", reconciler, err)
		}
		if reconciler.VerdictAppID != "5341243" {
			t.Errorf("the pass's VerdictAppID = %q, want %q", reconciler.VerdictAppID, "5341243")
		}
	},
	"DISPATCH_VERDICT_APP_ID": func(t *testing.T) {
		if boot := resolveWith(t, nil); boot.VerdictAppID != "" {
			t.Errorf("unset: VerdictAppID = %q, want empty, which leaves no verdict App's suites out by name", boot.VerdictAppID)
		}
		if boot := resolveWith(t, map[string]string{"DISPATCH_VERDICT_APP_ID": "  "}); boot.VerdictAppID != "" {
			t.Errorf("blank: VerdictAppID = %q, want empty", boot.VerdictAppID)
		}
		boot := resolveWith(t, map[string]string{"DISPATCH_VERDICT_APP_ID": " 5341240 ", "DISPATCH_REVIEWER_APP_ID": "5341243"})
		if boot.VerdictAppID != "5341240" {
			t.Errorf("VerdictAppID = %q, want %q", boot.VerdictAppID, "5341240")
		}
		for _, value := range []string{"x", "0", "-1", "5341240x", "5 341 240"} {
			refusedWith(t, map[string]string{"DISPATCH_VERDICT_APP_ID": value}, "DISPATCH_VERDICT_APP_ID")
		}
		refusedWith(t, map[string]string{"DISPATCH_VERDICT_APP_ID": "x", "DISPATCH_REVIEWER_APP_ID": "5341243"}, "DISPATCH_VERDICT_APP_ID")
		// Its reader: the pass main starts, which leaves that App's suites out of the record.
		_, url := testnats.Start(t)
		_, pemText := githubapptest.Key(t)
		reconciler, err := ciReconciler(startDispatchStream(t, []string{url}, nil), &store.Store{},
			&auth.AppConfig{ClientID: "Iv1.verdict", PEM: pemText}, "", boot.VerdictAppID, cireconcile.Interval, &registeredInstance{}, nil, newCIVerifyWatch(), refs.Renames{})
		if err != nil || reconciler == nil {
			t.Fatalf("build the CI reconcile pass: %+v, %v", reconciler, err)
		}
		if reconciler.VerdictAppID != "5341240" {
			t.Errorf("the pass's VerdictAppID = %q, want %q", reconciler.VerdictAppID, "5341240")
		}
	},
	"DISPATCH_APP_SLUG": func(t *testing.T) {
		app, _, err := loadAppCredentials(envGetter(map[string]string{"DISPATCH_APP_CLIENT_ID": "Iv1.env", "DISPATCH_APP_SLUG": "table-slug"}), t.TempDir())
		if err != nil || app.Slug != "table-slug" {
			t.Errorf("app %+v, %v", app, err)
		}
	},
	"DISPATCH_APP_NAME": func(t *testing.T) {
		app, _, err := loadAppCredentials(envGetter(map[string]string{"DISPATCH_APP_CLIENT_ID": "Iv1.env", "DISPATCH_APP_NAME": "Table App"}), t.TempDir())
		if err != nil || app.Name != "Table App" {
			t.Errorf("app %+v, %v", app, err)
		}
	},
	// The cancel App's three settings reach the client main builds for the merge-group cancel:
	// its JWT names the client ID and is signed by the key, and its calls carry the App's ID.
	// TestCancelSettingsRefusePartialCredentials holds their refusals.
	"DISPATCH_CANCEL_APP_CLIENT_ID": func(t *testing.T) {
		key, pemText := githubapptest.Key(t)
		values := cancelEnvironment(pemText, map[string]string{"DISPATCH_CANCEL_APP_CLIENT_ID": " Iv1.from-the-table "})
		if issuer, _ := cancelAppSigns(t, values, &key.PublicKey); issuer != "Iv1.from-the-table" {
			t.Errorf("the cancel App's JWT names %q, want Iv1.from-the-table", issuer)
		}
		t.Run("refusals", TestCancelSettingsRefusePartialCredentials)
	},
	"DISPATCH_CANCEL_APP_ID": func(t *testing.T) {
		key, pemText := githubapptest.Key(t)
		values := cancelEnvironment(pemText, map[string]string{"DISPATCH_CANCEL_APP_ID": " 4343 "})
		if _, appID := cancelAppSigns(t, values, &key.PublicKey); appID != 4343 {
			t.Errorf("the cancel App's calls carry App ID %d, want 4343", appID)
		}
	},
	"DISPATCH_CANCEL_APP_PEM_B64": func(t *testing.T) {
		// cancelAppSigns checks the JWT's signature against the key, given as its base64 here.
		key, pemText := githubapptest.Key(t)
		values := cancelEnvironment(base64.StdEncoding.EncodeToString([]byte(pemText)), nil)
		if issuer, _ := cancelAppSigns(t, values, &key.PublicKey); issuer != "Iv1.cancel" {
			t.Errorf("the cancel App's JWT names %q, want Iv1.cancel", issuer)
		}
		t.Run("the dev sign-in fence", TestCancelCredentialsRespectDevSignInFence)
	},
	"DISPATCH_GITHUB_API_BASE": func(t *testing.T) {
		if boot := resolveWith(t, map[string]string{"DISPATCH_GITHUB_API_BASE": " http://127.0.0.1:9022 "}); boot.GitHubAPIBase != "http://127.0.0.1:9022" {
			t.Errorf("GitHubAPIBase = %q", boot.GitHubAPIBase)
		}
		// The origin the router's App calls go to: a sync of a project's architecture source
		// first looks up the App's installation on the repository there.
		t.Run("router", func(t *testing.T) {
			database := storetest.Open(t)
			if _, err := database.Pool.Exec(context.Background(), `
					insert into projects (key, name, default_assignee) values ('ARCH', 'ARCH', 'alice');
					insert into architecture_sources (project_key, repo, branch, installation_id, created_by)
					values ('ARCH', 'acme/arch', 'main', 1, '{"kind":"session","id":"test"}');
				`); err != nil {
				t.Fatalf("seed the architecture source: %v", err)
			}
			key, err := rsa.GenerateKey(rand.Reader, 2048)
			if err != nil {
				t.Fatal(err)
			}
			app := &auth.AppConfig{ClientID: "Iv1.env", PEM: string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}))}
			called := make(chan string, 1)
			github := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				select {
				case called <- r.Method + " " + r.URL.Path:
				default:
				}
				w.WriteHeader(http.StatusNotFound)
			}))
			defer github.Close()
			request := httptest.NewRequest(http.MethodPost, "/api/v1/projects/ARCH/architecture-sources/acme/arch/sync", nil)
			request.Header.Set("Authorization", "Bearer agent-token")
			response := httptest.NewRecorder()
			routerFor(t, resolveWith(t, map[string]string{"DISPATCH_GITHUB_API_BASE": github.URL}), routes.AppContextOptions{App: app, Store: database}).ServeHTTP(response, request)
			select {
			case got := <-called:
				if got != "GET /repos/acme/arch/installation" {
					t.Errorf("the GitHub API DISPATCH_GITHUB_API_BASE names received %s, want the App's installation lookup", got)
				}
			default:
				t.Errorf("the sync answered %d %s, and the GitHub API DISPATCH_GITHUB_API_BASE names received no call", response.Code, response.Body.String())
			}
		})
	},
})

func loadApp(t *testing.T, values map[string]string) (string, string, error) {
	t.Helper()
	appJSON := filepath.Dir(writeFile(t, "app.json", `{"clientId":"Iv1.file"}`))
	app, source, err := loadAppCredentials(envGetter(values), appJSON)
	if err != nil {
		return "", "", err
	}
	return app.ClientID, source.String(), nil
}

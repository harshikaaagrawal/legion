package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/cmdtest"
	"github.com/sjawhar/envoy/internal/dispatch/api"
	"github.com/sjawhar/envoy/internal/dispatch/auth"
	"github.com/sjawhar/envoy/internal/dispatch/config"
	"github.com/sjawhar/envoy/internal/dispatch/docs"
	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/prclose"
	"github.com/sjawhar/envoy/internal/dispatch/routes"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/dispatch/text"
	"github.com/sjawhar/envoy/internal/logtest"
	"github.com/sjawhar/envoy/internal/oidc/oidctest"
	"github.com/sjawhar/envoy/internal/testsocks5"
	"github.com/sjawhar/envoy/internal/testwait"
)

func TestSettingsTableNamesEachVariableOnce(t *testing.T) {
	t.Parallel()
	name := regexp.MustCompile(`^[A-Z][A-Z0-9]*(_[A-Z0-9]+)*$`)
	seen := map[string]bool{}
	for _, row := range settings() {
		variables := []string{row.Name}
		if row.File {
			variables = append(variables, row.fileVariable())
		}
		for _, variable := range variables {
			if seen[variable] {
				t.Errorf("%s is in the settings table twice", variable)
			}
			seen[variable] = true
		}
		if !name.MatchString(row.Name) {
			t.Errorf("%q is not an environment variable name", row.Name)
		}
		if row.Required != "yes" && row.Required != "no" && !strings.HasPrefix(row.Required, "when ") {
			t.Errorf("%s: Required %q, want yes, no, or when <condition>", row.Name, row.Required)
		}
		if row.Description == "" || strings.Contains(row.Description, "\n") {
			t.Errorf("%s: Description %q, want one line", row.Name, row.Description)
		}
	}
	// A removed setting refuses startup, so it can never also be a row the server reads.
	for _, removed := range removedSettings {
		if seen[removed.Name] {
			t.Errorf("%s is both a settings row and a removed setting", removed.Name)
		}
		if !name.MatchString(removed.Name) || removed.Replacement == "" {
			t.Errorf("removed setting %+v, want a variable name and what replaced it", removed)
		}
	}
}

// `envoy-dispatch settings` is what the docs site's configuration reference is generated from, so
// it carries every row whole: the _FILE form by name, and null where a row has no default.
func TestSettingsSubcommandPrintsEveryRow(t *testing.T) {
	t.Parallel()
	var stdout, stderr bytes.Buffer
	if code := runSubcommand(context.Background(), []string{"settings"}, envGetter(nil), &stdout, &stderr); code != 0 {
		t.Fatalf("envoy-dispatch settings: exit %d, stderr %q", code, stderr.String())
	}
	var printed struct {
		Settings []settingEntry `json:"settings"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &printed); err != nil {
		t.Fatalf("decode %s: %v", stdout.String(), err)
	}
	rows := settings()
	if len(printed.Settings) != len(rows) {
		t.Fatalf("printed %d settings, want the table's %d", len(printed.Settings), len(rows))
	}
	for index, row := range rows {
		entry := printed.Settings[index]
		file, defaultValue := "", ""
		if entry.File != nil {
			file = *entry.File
		}
		if entry.Default != nil {
			defaultValue = *entry.Default
		}
		wantFile := ""
		if row.File {
			wantFile = row.Name + "_FILE"
		}
		if entry.Name != row.Name || file != wantFile || (entry.File != nil) != row.File || defaultValue != row.Default ||
			(entry.Default != nil) != (row.Default != "") || entry.Required != row.Required || entry.Description != row.Description {
			t.Errorf("printed %+v (file %q, default %q), want row %+v", entry, file, defaultValue, row)
		}
	}
}

func TestSettingValuesRefuseAVariableTheTableDoesNotList(t *testing.T) {
	t.Parallel()
	defer func() {
		if recovered := recover(); recovered == nil || !strings.Contains(recovered.(string), "DISPATCH_NOT_A_SETTING") {
			t.Fatalf("recovered %v, want a panic naming DISPATCH_NOT_A_SETTING", recovered)
		}
	}()
	envGetter(map[string]string{"DISPATCH_NOT_A_SETTING": "x"}).get("DISPATCH_NOT_A_SETTING")
}

func TestTheCloseSettingIsOffUnlessOn(t *testing.T) {
	t.Parallel()
	const name = "DISPATCH_CLOSE_PULL_REQUESTS"
	for _, row := range []struct {
		label string
		env   map[string]string
	}{
		{label: "unset"},
		{label: "on", env: map[string]string{name: "on"}},
		{label: "empty but set", env: map[string]string{name: ""}},
		{label: "off", env: map[string]string{name: "off"}},
		{label: "true", env: map[string]string{name: "true"}},
		{label: "1", env: map[string]string{name: "1"}},
		{label: "uppercase", env: map[string]string{name: "ON"}},
		{label: "padded", env: map[string]string{name: " on "}},
	} {
		t.Run(row.label, func(t *testing.T) {
			boot, err := resolveBootConfig(bootEnvironment(row.env))
			if value, set := row.env[name]; set && value != "on" {
				if err == nil || !strings.Contains(err.Error(), name) || !strings.Contains(err.Error(), "unset") || !strings.Contains(err.Error(), `"on"`) {
					t.Fatalf("resolveBootConfig with %s=%q: got %v, want a refusal naming the setting and both allowed states", name, value, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			closer := boot.pullRequestCloser(nil, nil, nil, nil, nil)
			if _, on := row.env[name]; on {
				if concrete, ok := closer.(*prclose.Closer); !ok || concrete == nil {
					t.Fatalf("%s=on wired %T (%v), want a non-nil *prclose.Closer", name, closer, closer)
				}
			} else if closer != nil {
				t.Fatalf("%s unset wired %T, want no closer", name, closer)
			}
		})
	}
}

// bootEnvironment is an environment resolveBootConfig accepts, with overrides applied; an override
// of "" leaves the variable empty. It is a production cookie server: signInEnvironment's.
func bootEnvironment(overrides map[string]string) settingValues {
	return envGetter(signInEnvironment(overrides))
}

func rumFixtureSettings() map[string]string {
	return map[string]string{
		"DISPATCH_RUM_APPLICATION_ID": rand.Text(),
		"DISPATCH_RUM_CLIENT_TOKEN":   rand.Text(),
		"DISPATCH_RUM_SITE":           "us3.datadoghq.com",
		"DISPATCH_RUM_ENV":            "fixture-" + rand.Text(),
	}
}

func rumSettingReachesShell(setting, field string) func(*testing.T) {
	return func(t *testing.T) {
		values := rumFixtureSettings()
		boot, err := resolveBootConfig(bootEnvironment(values))
		if err != nil {
			t.Fatal("boot refused a complete RUM configuration")
		}
		if got := rumShellConfig(t, boot); len(got) != 5 || got[field] != values[setting] || got["proxy"] != "/api/v2/rum/forward" {
			t.Errorf("%s did not reach the dashboard shell as %s with the same-origin forward", setting, field)
		}
		missing := withOverrides(values, map[string]string{setting: " "})
		assertRUMDisabled(t, bootEnvironment(missing), missing, []string{setting}, "")
	}
}

func rumSiteReachesIntake(t *testing.T) {
	rumSettingReachesShell("DISPATCH_RUM_SITE", "site")(t)
	for _, region := range []string{"us3", "uk1"} {
		values := rumFixtureSettings()
		values["DISPATCH_RUM_SITE"] = region + ".datadoghq.com"
		boot, err := resolveBootConfig(bootEnvironment(values))
		if err != nil || boot.RUM == nil || boot.RUM.IntakeOrigin.String() != "https://browser-intake-"+region+"-datadoghq.com" {
			t.Errorf("%s did not select its fixed HTTPS intake", region)
		}
	}
	unsupported := rumFixtureSettings()
	unsupported["DISPATCH_RUM_SITE"] = "datadog.example"
	assertRUMDisabled(t, bootEnvironment(unsupported), unsupported, nil, "DISPATCH_RUM_SITE")
	assertRUMDisabled(t, bootEnvironment(nil), nil, nil, "")
}

func rumTestOriginReachesOnlyTheForward(t *testing.T) {
	const origin = "http://127.0.0.1:7777"
	const setting = "DISPATCH_TEST_RUM_INTAKE_ORIGIN"
	values := rumFixtureSettings()
	values[setting] = origin + "/"
	values["DISPATCH_LISTEN_HOST"] = "127.0.0.1"
	for _, fixture := range []struct {
		name string
		env  settingValues
	}{
		{"trusted_header", envGetter(headerIdentityEnvironment(values))},
		{"dev_sign_in", devSignInEnvironment(values)},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			boot, err := resolveBootConfig(fixture.env)
			if err != nil || boot.RUM == nil || boot.RUM.IntakeOrigin.String() != origin {
				t.Fatal("the loopback test origin did not replace the intake origin")
			}
			got := rumShellConfig(t, boot)
			if len(got) != 5 || got["proxy"] != "/api/v2/rum/forward" {
				t.Fatal("the dashboard must still use the same-origin forward with a local intake")
			}
			for _, value := range got {
				if strings.Contains(value, origin) {
					t.Fatal("the loopback origin reached the browser configuration")
				}
			}
		})
	}
	assertRUMRefusal(t, bootEnvironment(values), values, setting)
	cookieWithoutOIDC := withOverrides(values, map[string]string{"DISPATCH_IDENTITY": "cookie"})
	assertRUMRefusal(t, envGetter(headerIdentityEnvironment(cookieWithoutOIDC)), cookieWithoutOIDC, setting)
	partial := withOverrides(values, map[string]string{
		"DISPATCH_RUM_APPLICATION_ID": "",
		"DISPATCH_RUM_CLIENT_TOKEN":   "",
		"DISPATCH_RUM_SITE":           "datadog.example",
	})
	assertRUMRefusal(t, bootEnvironment(partial), partial, setting)
	assertRUMDisabled(t, envGetter(headerIdentityEnvironment(partial)), partial,
		[]string{"DISPATCH_RUM_APPLICATION_ID", "DISPATCH_RUM_CLIENT_TOKEN"}, "DISPATCH_RUM_SITE")
	public := withOverrides(values, map[string]string{"DISPATCH_LISTEN_HOST": "0.0.0.0"})
	assertRUMRefusal(t, envGetter(headerIdentityEnvironment(public)), public, setting)
	if _, err := resolveBootConfig(devSignInEnvironment(public)); err == nil || !strings.Contains(err.Error(), "DISPATCH_LISTEN_HOST") {
		t.Fatal("dev sign-in with a RUM capture did not refuse a non-loopback listener")
	}
	configuredKey := withOverrides(values, map[string]string{"DISPATCH_SIGNING_KEY": "production-cookie-key"})
	assertRUMRefusal(t, devSignInEnvironment(configuredKey), values, "DISPATCH_SIGNING_KEY")
	wrongPartial := withOverrides(partial, map[string]string{setting: origin + "/capture"})
	assertRUMRefusal(t, envGetter(headerIdentityEnvironment(wrongPartial)), wrongPartial, setting)
	for _, invalid := range []string{
		"http://example.net:7777",
		"https://127.0.0.1:7777",
		"http://user:password@127.0.0.1:7777",
		"http://127.0.0.1:7777/capture",
		"http://127.0.0.1:7777/%2F",
		"http://127.0.0.1:7777?",
		"http://127.0.0.1:7777?query",
		"http://127.0.0.1:7777#",
		"http://127.0.0.1:7777#fragment",
		"\t",
	} {
		wrong := withOverrides(values, map[string]string{setting: invalid})
		assertRUMRefusal(t, envGetter(headerIdentityEnvironment(wrong)), wrong, setting)
		assertRUMRefusal(t, devSignInEnvironment(wrong), wrong, setting)
	}
}

func assertRUMDisabled(t *testing.T, env settingValues, values map[string]string, missing []string, unsupported string) {
	t.Helper()
	var logged cmdtest.LockedBuffer
	restore := logtest.Swap(t, slog.NewJSONHandler(&logged, nil))
	boot, err := resolveBootConfig(env)
	restore()
	if err != nil || boot.RUM != nil {
		t.Fatal("boot must accept the settings with no RUM configuration")
	}
	if rumShell(t, boot) != rumShellHTML {
		t.Error("the dashboard must serve the original shell with RUM disabled")
	}
	output := logged.String()
	for name, value := range values {
		if value := strings.TrimSpace(value); value != "" && strings.Contains(output, value) {
			t.Errorf("startup warning exposed the value of %s", name)
		}
	}
	lines := logtest.JSONLines(t, output)
	if len(missing) == 0 && unsupported == "" {
		if len(lines) != 0 {
			t.Error("boot logged a warning with no RUM settings or override")
		}
		return
	}
	if len(lines) != 1 || lines[0][slog.LevelKey] != slog.LevelWarn.String() {
		t.Fatalf("boot logged %d lines, want one warning", len(lines))
	}
	if got, _ := lines[0]["missing"].(string); got != strings.Join(missing, ", ") {
		t.Errorf("the warning did not list exactly these missing settings: %v", missing)
	}
	if got, _ := lines[0]["unsupported"].(string); got != unsupported {
		t.Errorf("the warning did not identify the unsupported setting %q", unsupported)
	}
}

func assertRUMRefusal(t *testing.T, env settingValues, values map[string]string, setting string) {
	t.Helper()
	_, err := resolveBootConfig(env)
	if err == nil || !strings.Contains(err.Error(), setting) {
		t.Fatalf("boot did not refuse the RUM configuration by naming %s", setting)
	}
	for name, value := range values {
		if value := strings.TrimSpace(value); value != "" && strings.Contains(err.Error(), value) {
			t.Errorf("boot refusal exposed the value of %s", name)
		}
	}
}

const rumShellHTML = "<!doctype html><html><head></head><body></body></html>"

func rumShell(t *testing.T, boot bootConfig) string {
	t.Helper()
	path := writeFile(t, "index.html", rumShellHTML)
	options := routes.AppContextOptions{WebDistDir: filepath.Dir(path)}
	url := "/"
	if boot.DevSignIn {
		options.ServerURL = devSignInOrigin
		url = devSignInOrigin + "/"
	}
	handler := routerFor(t, boot, options)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, url, nil))
	if response.Code != http.StatusOK {
		t.Fatalf("dashboard shell status = %d, want 200", response.Code)
	}
	return response.Body.String()
}

func rumShellConfig(t *testing.T, boot bootConfig) map[string]string {
	t.Helper()
	_, after, open := strings.Cut(rumShell(t, boot), `<script id="dispatch-rum-config" type="application/json">`)
	data, _, close := strings.Cut(after, "</script>")
	var config map[string]string
	if !open || !close || json.Unmarshal([]byte(data), &config) != nil {
		t.Fatal("dashboard shell did not hold an inert RUM configuration")
	}
	return config
}

// listenerBearers serves GET /api/v1/agents with Dispatch resolved from overrides against a listener
// stand-in that answers 401 to every bearer but taken, and returns every Authorization it received.
func listenerBearers(t *testing.T, overrides map[string]string, taken string) []string {
	t.Helper()
	authorizations := make(chan string, 8)
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authorizations <- r.Header.Get("Authorization")
		if r.Header.Get("Authorization") != taken {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"unauthorized"}`))
			return
		}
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
	close(authorizations)
	var got []string
	for authorization := range authorizations {
		got = append(got, authorization)
	}
	return got
}

func resolveWith(t *testing.T, overrides map[string]string) bootConfig {
	t.Helper()
	boot, err := resolveBootConfig(bootEnvironment(overrides))
	if err != nil {
		t.Fatalf("resolveBootConfig(%v): %v", overrides, err)
	}
	return boot
}

func refusedWith(t *testing.T, overrides map[string]string, naming string) {
	t.Helper()
	if _, err := resolveBootConfig(bootEnvironment(overrides)); err == nil || !strings.Contains(err.Error(), naming) {
		t.Errorf("resolveBootConfig(%v): err = %v, want a refusal naming %s", overrides, err, naming)
	}
}

// writeFile writes contents under a test directory and returns its path.
func writeFile(t *testing.T, name, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// envoyJSONHome is a home directory whose user envoy.json names a dashboard origin and NATS
// servers, for the settings that override it.
func envoyJSONHome(t *testing.T) string {
	t.Helper()
	path := writeFile(t, filepath.Join(".config", "legion", "envoy.json"),
		`{"envoy": {"natsUrls": ["nats://from-envoy-json:4222"]}, "dispatch": {"serverUrl": "https://from-envoy-json.example"}}`)
	return filepath.Dir(filepath.Dir(filepath.Dir(path)))
}

// routerFor is the router main serves for boot, built through appContextOptions as main builds it.
// built is what main makes from the rest of the configuration, holding what a case's requests reach
// (the GitHub App, the store, the dashboard origin) and nil elsewhere.
func routerFor(t *testing.T, boot bootConfig, built routes.AppContextOptions) http.Handler {
	t.Helper()
	built.Lifetime = t.Context()
	appCtx, err := appContextFor(t, boot, built)
	if err != nil {
		t.Fatalf("build the router: %v", err)
	}
	handler, background := routes.New(appCtx)
	t.Cleanup(func() {
		testwait.Returns(t, "the router's background work (api.Background.Wait: detached work, sockets, hub, relay, mention sender) to end once the test's lifetime ended", background.Wait)
	})
	return handler
}

// testSigningKey is the one-key set appContextFor gives the router.
var testSigningKey = auth.SingleSigningKey("signing-key")

// appContextFor is routes.BuildAppContext as main calls it, with the signing key, the session store
// and the request identity main builds for boot (requestIdentityFor) filled in, so a request
// carrying signedIn's cookie is that person's. built.People is a store with no database unless the
// case's requests record people (dev sign-in, a pool sign-in, header identity). A case that gives no
// document service (built.Docs) gets one over the router's store, event broker, identity and
// server URL, which is shut down once t ends.
func appContextFor(t testing.TB, boot bootConfig, built routes.AppContextOptions) (*routes.AppContext, error) {
	t.Helper()
	built.SigningKey = testSigningKey
	if built.People == nil {
		built.People = store.NewPgPeopleStore(nil, built.SigningKey, nil)
	}
	built.Sessions = currentSessions{}
	built.Identity = requestIdentityFor(boot, built.SigningKey, built.People, built.Sessions, built.SignIn)
	options := appContextOptions(boot, built)
	if options.Docs == nil {
		if options.Events == nil {
			options.Events = events.NewBroker()
		}
		origins := documentDeps(boot, options.ServerURL, docs.Deps{}).Origins
		documents := docs.New(docs.Deps{Store: options.Store, Events: options.Events, Identity: options.Identity, Origins: origins})
		t.Cleanup(func() {
			if err := documents.Shutdown(context.Background()); err != nil {
				t.Errorf("shut the document service down: %v", err)
			}
		})
		options.Docs = documents
	}
	return routes.BuildAppContext(options)
}

// testPeople is a people store over a fresh test database, with the pool it writes through, so a
// test can date a confirmation back in SQL (ageConfirmation): the store dates every confirmation
// by the database's clock.
type testPeople struct {
	*store.PgPeopleStore
	pool *store.Pool
}

// peopleStore is a people store over a fresh test database, for a case whose requests record people,
// sealing refresh tokens under the signing key appContextFor gives the router, as main does.
func peopleStore(t *testing.T) testPeople {
	t.Helper()
	pool := storetest.Open(t).Pool
	return testPeople{PgPeopleStore: store.NewPgPeopleStore(pool, testSigningKey, nil), pool: pool}
}

// currentSessions is a session store holding every login's session at generation 0, as a fresh
// database holds it after the login's first sign-in.
type currentSessions struct{}

func (currentSessions) EnsureSession(context.Context, string) (int64, error) { return 0, nil }

func (currentSessions) CurrentSessionGeneration(context.Context, string) (int64, bool, error) {
	return 0, true, nil
}

func (currentSessions) RevokeSessions(context.Context, string) error { return nil }

// signedIn adds to request the session cookie a sign-in as login sets.
func signedIn(t *testing.T, request *http.Request, login string) *http.Request {
	t.Helper()
	cookie, err := http.ParseSetCookie(auth.IssueSessionCookie(login, 0, testSigningKey, true))
	if err != nil {
		t.Fatal(err)
	}
	request.AddCookie(cookie)
	return request
}

// devSignIn answers GET /auth/_dev/signin?login=<login> as a browser on this machine sends it to
// the dashboard origin, from the router main serves for boot.
func devSignIn(t *testing.T, boot bootConfig, login string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodGet, devSignInOrigin+"/auth/_dev/signin?login="+url.QueryEscape(login), nil)
	request.RemoteAddr = "127.0.0.1:40000"
	response := httptest.NewRecorder()
	routerFor(t, boot, routes.AppContextOptions{ServerURL: devSignInOrigin, People: peopleStore(t)}).ServeHTTP(response, request)
	return response
}

// signInPool is a sign-in pool on this machine with Dispatch's app client, clientID and
// clientSecret, the one DISPATCH_SIGNIN_ISSUER names in a case, registering the callback the
// router signInRouter builds names for the Host startSignIn's request carries, dispatch.test.
func signInPool(t *testing.T, clientID, clientSecret string) *oidctest.Issuer {
	t.Helper()
	pool := oidctest.New(t)
	pool.EnableCodeFlow(pool.PublishKey(t, "signing-key"), clientID, clientSecret, "http://dispatch.test/auth/callback")
	return pool
}

// signInRouter is the router main serves for boot over people, with the sign-in pool's code flow
// main builds from boot's DISPATCH_SIGNIN_* settings (signInFlow), and a store of its own, whose
// event log's head GET /auth/whoami answers.
func signInRouter(t *testing.T, boot bootConfig, people auth.PeopleStore) http.Handler {
	t.Helper()
	flow := signInFlow(boot)
	if flow == nil {
		t.Fatalf("boot configures no sign-in pool: %+v", boot)
	}
	return routerFor(t, boot, routes.AppContextOptions{SignIn: flow, People: people, Store: storetest.Open(t)})
}

// startSignIn answers GET /auth/start from handler: the redirect to the pool's authorization
// endpoint, with the state cookie.
func startSignIn(t *testing.T, handler http.Handler) *httptest.ResponseRecorder {
	t.Helper()
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "http://dispatch.test/auth/start", nil))
	if response.Code != http.StatusFound {
		t.Fatalf("GET /auth/start: %d %s, want a redirect to the sign-in pool", response.Code, response.Body.String())
	}
	return response
}

// poolSignIn runs a whole sign-in through handler, a router signInRouter built, against pool: start,
// the pool's sign-in as a person the federated provider names alice@example.com in groups, and the
// callback, whose answer it returns.
func poolSignIn(t *testing.T, handler http.Handler, pool *oidctest.Issuer, groups ...string) *httptest.ResponseRecorder {
	t.Helper()
	return codeFlowSignIn(t, handler, pool, map[string]any{
		"sub":              "person-subject",
		"cognito:username": "ExampleIdP_alice@example.com",
		"cognito:groups":   groups,
		"identities":       []map[string]any{{"providerName": "ExampleIdP"}},
	})
}

// googleSignIn runs a whole sign-in through handler against issuer standing in for Google, as a
// verified account alice@example.com whose Workspace domain is hd.
func googleSignIn(t *testing.T, handler http.Handler, issuer *oidctest.Issuer, hd string) *httptest.ResponseRecorder {
	t.Helper()
	return codeFlowSignIn(t, handler, issuer, map[string]any{
		"sub":            "google-subject",
		"email":          "alice@example.com",
		"email_verified": true,
		"hd":             hd,
	})
}

// codeFlowSignIn runs a whole sign-in through handler against issuer as the person claims names:
// start, the issuer's sign-in, and the callback, whose answer it returns.
func codeFlowSignIn(t *testing.T, handler http.Handler, issuer *oidctest.Issuer, claims map[string]any) *httptest.ResponseRecorder {
	t.Helper()
	issuer.SignInAs(claims)
	start := startSignIn(t, handler)
	code, state := issuer.Authorize(t, start.Header().Get("Location"))
	callback := httptest.NewRequest(http.MethodGet, "http://dispatch.test/auth/callback?code="+url.QueryEscape(code)+"&state="+url.QueryEscape(state), nil)
	for _, cookie := range start.Result().Cookies() {
		callback.AddCookie(cookie)
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, callback)
	return response
}

// whoamiAfter answers GET /auth/whoami from handler carrying the session cookie signIn set.
func whoamiAfter(handler http.Handler, signIn *httptest.ResponseRecorder) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodGet, "http://dispatch.test/auth/whoami", nil)
	for _, cookie := range signIn.Result().Cookies() {
		if cookie.Name == "dsession" {
			request.AddCookie(cookie)
		}
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

// ageConfirmation dates email's last confirmation two hours back by the database's clock, so their
// next request finds it older than the hour.
func ageConfirmation(t *testing.T, people testPeople, email string) {
	t.Helper()
	membership, found, err := people.Membership(context.Background(), email)
	if err != nil || !found || membership.RefreshToken == "" {
		t.Fatalf("the membership of %s: %+v, found %t, %v; want a refresh token", email, membership, found, err)
	}
	if _, err := people.pool.Exec(context.Background(), `update people set confirmed_at = now() - interval '2 hours' where email = $1`, email); err != nil {
		t.Fatal(err)
	}
}

// sessionCookieSet reports whether response set Dispatch's session cookie.
func sessionCookieSet(response *httptest.ResponseRecorder) bool {
	return slices.ContainsFunc(response.Result().Cookies(), func(cookie *http.Cookie) bool { return cookie.Name == "dsession" && cookie.Value != "" })
}

// errorCode is the code of a JSON error response.
func errorCode(response *httptest.ResponseRecorder) string {
	var body struct {
		Code string `json:"code"`
	}
	_ = json.Unmarshal(response.Body.Bytes(), &body)
	return body.Code
}

// natsConnect connects to url with the environment values holds, read through the settings table
// alone (bus.WithEnvironment), and closes the client when the connect succeeds: a case reads only
// its error.
func natsConnect(values map[string]string, url string) error {
	client, err := bus.Connect([]string{url}, bus.WithEnvironment(envGetter(values).lookup))
	if err == nil {
		client.Close()
	}
	return err
}

// localNATS is a NATS URL nothing listens on. Each of TestEverySettingReachesItsReader's cases
// that connects to it fails before it dials, on the setting it names;
// TestTheNATSSOCKS5ProxyCarriesTheConnect hands it to a proxy that refuses the connect.
const localNATS = "nats://127.0.0.1:1"

// settingReaderCases is registered by each setting feature's own test file.
var settingReaderCases = map[string]func(t *testing.T){}

// declareSettingReaderCases adds a feature's reader tests and refuses duplicate setting names.
func declareSettingReaderCases(cases map[string]func(t *testing.T)) bool {
	for name, test := range cases {
		if _, found := settingReaderCases[name]; found {
			panic("duplicate reader test for " + name)
		}
		settingReaderCases[name] = test
	}
	return true
}

func envoyJSON(t *testing.T, values map[string]string) (*config.EnvoyConfig, error) {
	t.Helper()
	return loadEnvoyConfig(envGetter(values), config.LoadOptions{CWD: t.TempDir(), HomeDir: envoyJSONHome(t)})
}

// TestEverySettingReachesItsReader holds every table row to a behavior test registered by the
// feature that declares it.
func TestEverySettingReachesItsReader(t *testing.T) {
	// Not parallel: its cases replace the process's default logger (logtest.SetDefault) and set
	// environment variables for the whole process (t.Setenv).
	cases := maps.Clone(settingReaderCases)
	for _, row := range settings() {
		test, ok := cases[row.Name]
		if !ok {
			t.Errorf("%s has no reader case: add one through declareSettingReaderCases in its feature's settings_<feature>_test.go that hands it to its reader through the table", row.Name)
			continue
		}
		t.Run(row.Name, test)
		delete(cases, row.Name)
	}
	for name := range cases {
		t.Errorf("a case for %s, which the settings table does not list", name)
	}
}

// ENVOY_NATS_SOCKS5_PROXY reaches the bus's dial through the settings read alone: the connect dials
// the proxy and hands it the NATS server's address. This proxy refuses every request (connection
// refused), so the connect makes the bus's ten attempts a second apart, about ten seconds, and
// fails; every request the proxy received is for 127.0.0.1:1 as an IPv4 address. It is the half of
// TestEverySettingReachesItsReader's case for the setting that dials, through the same
// natsConnect, apart so that it runs beside the other tests: it reads no process environment and
// no log.
func TestTheNATSSOCKS5ProxyCarriesTheConnect(t *testing.T) {
	t.Parallel()
	proxy := testsocks5.StartRefusing(t, 0x05)
	values := map[string]string{"ENVOY_ALLOW_REMOTE_NATS": "1", "ENVOY_NATS_SOCKS5_PROXY": proxy.Addr}
	if err := natsConnect(values, localNATS); err == nil {
		t.Errorf("ENVOY_NATS_SOCKS5_PROXY=%s: a connect through a proxy that refuses it succeeded", proxy.Addr)
	}
	got := proxy.Requests()
	if len(got) == 0 {
		t.Errorf("ENVOY_NATS_SOCKS5_PROXY=%s: the proxy received no request", proxy.Addr)
	}
	for _, request := range got {
		if request != (testsocks5.Request{AddressType: 0x01, Address: "127.0.0.1:1"}) {
			t.Errorf("ENVOY_NATS_SOCKS5_PROXY=%s: the proxy received %+v, want every request for 127.0.0.1:1 as an IPv4 address (type 1)", proxy.Addr, got)
			break
		}
	}
}

// TestAProcessCreatesAStagedElementOnlyWhenTold checks that Dispatch refuses a plan that puts
// plan_role and a document that puts a check block carrying ci_repo, each of which its manifest
// stages for the next version, into a document that holds none, unless
// DISPATCH_TEST_CREATE_STAGED=1: without it, each is refused as an element the build reads but
// cannot write yet. It is the half of TestEverySettingReachesItsReader's case for that setting that
// starts Dispatch processes, apart so that it runs beside the other tests: it reads no process
// environment and no log.
//
// A subprocess runs the shipped manifest alone, so this test writes the elements the shipped
// manifest stages now that stand in a document by themselves: plan_role and check's ci_repo, the
// two elements it stages. The check keeps the rules of a check CI proves (ci_check set, no run, no
// when but the default before_merge, and a negative control), so the setting alone decides the
// answer. It moves to the next staged element at the version that makes them creatable. The hook
// on a made-up element is pmdoc's TestATestProcessCreatesAStagedElementOnlyWhenTold. This manifest
// creates the decision block and plan_task's merges, so each process, with the setting or without
// it, takes a document that puts a decision, and a plan that puts merges, into a document that
// holds none.
func TestAProcessCreatesAStagedElementOnlyWhenTold(t *testing.T) {
	t.Parallel()
	dispatchSlots.reserve(t, 2)
	staged := []struct{ element, name, content string }{
		{`typed block "plan_role"`, "plan.md", ":::plan_task{#default}\nShip it.\n:::\n\n:::plan_role{#prober type=\"testing\" model=\"m\"}\nProbe it.\n:::\n"},
		{`attribute "ci_repo" of typed block "check"`, "gate.md", "The gate CI proves.\n\n:::check{#gate ci_check=\"go-checks\" ci_repo=\"acme/widgets\" negative_control=\"Break the build and watch this fail.\"}\nThe build passes.\n:::\n"},
	}
	created := []struct{ element, name, content string }{
		{"a decision block", "decision.md", "The day it ships.\n\n:::decision{#decide}\nWe chose Friday.\n:::\n"},
		{"merges", "merges.md", ":::plan_task{#default merges=\"true\"}\nShip it.\n:::\n"},
	}
	for _, run := range []struct {
		env     map[string]string
		status  int
		refuses bool
	}{
		{env: nil, status: http.StatusBadRequest, refuses: true},
		{env: map[string]string{"DISPATCH_TEST_CREATE_STAGED": "1"}, status: http.StatusCreated},
	} {
		database := storetest.Open(t)
		process := startDispatchProcessWith(t, database.Pool.Config().ConnString(), dispatchOptions{Env: run.env})
		process.waitHealthy(t)
		process.createProject(t, "ACME", "Acme")
		key, _ := process.createIssueIn(t, "ACME", "Staged elements in documents of their own", "Ship it.")
		for _, document := range staged {
			body, err := json.Marshal(map[string]string{"name": document.name, "content": document.content})
			if err != nil {
				t.Fatal(err)
			}
			answer := process.send(t, http.MethodPost, "/api/v1/issues/"+key+"/artifacts", string(body), asUser(dispatchTestLogin))
			var refused struct {
				Error string `json:"error"`
			}
			refusal := ""
			if run.refuses {
				refusal = "this Dispatch build reads " + document.element + " but cannot write it yet"
			}
			if err := json.Unmarshal(answer.body, &refused); err != nil || answer.status != run.status || !strings.Contains(refused.Error, refusal) {
				t.Errorf("%v: the post of a document holding %s answered %s, want %d %q", run.env, document.element, answer, run.status, refusal)
			}
		}
		for _, document := range created {
			body, err := json.Marshal(map[string]string{"name": document.name, "content": document.content})
			if err != nil {
				t.Fatal(err)
			}
			if answer := process.send(t, http.MethodPost, "/api/v1/issues/"+key+"/artifacts", string(body), asUser(dispatchTestLogin)); answer.status != http.StatusCreated {
				t.Errorf("%v: the post of a document that puts %s into a document that holds none answered %s, want %d: this build creates it", run.env, document.element, answer, http.StatusCreated)
			}
		}
	}
}

// TestTheOwnerFallbackGrantsAnOwnerAtBoot checks that a process refuses to serve a project with
// no owner, and that DISPATCH_PROJECT_OWNER_FALLBACK gives it an owner and records the grant.
// It is the half of TestEverySettingReachesItsReader's case for that setting that starts
// Dispatch processes, apart so that it runs beside the other tests: it reads no process
// environment and no log.
func TestTheOwnerFallbackGrantsAnOwnerAtBoot(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database := storetest.Open(t)
	if _, err := database.Pool.Exec(ctx, `
		insert into people (email, member_kind) values ('operator@example.com', 'full');
		alter table projects disable trigger projects_owner_from_default;
		insert into projects (key, name, default_assignee) values ('STRAY', 'Its default never signed in', 'gone@example.com');
		alter table projects enable trigger projects_owner_from_default;
	`); err != nil {
		t.Fatalf("seed a project with no owner: %v", err)
	}
	refused := startDispatchProcess(t, database.Pool.Config().ConnString())
	refused.WaitExit(t, "its start over a project with no owner")
	output := refused.Output.String()
	if code := refused.Cmd.ProcessState.ExitCode(); code != 1 {
		t.Errorf("unset: Dispatch exited %d over a project with no owner, want 1:\n%s", code, output)
	}
	for _, named := range []string{"STRAY", "DISPATCH_PROJECT_OWNER_FALLBACK", "envoy-dispatch project-owner <KEY> <email>"} {
		if !strings.Contains(output, named) {
			t.Errorf("unset: Dispatch refused its start without naming %q:\n%s", named, output)
		}
	}
	served := startDispatchProcessWith(t, database.Pool.Config().ConnString(), dispatchOptions{
		Env: map[string]string{"DISPATCH_PROJECT_OWNER_FALLBACK": "operator@example.com"},
	})
	served.waitHealthy(t)
	var owner string
	if err := database.Pool.QueryRow(ctx, `select owner from projects where key = 'STRAY'`).Scan(&owner); err != nil || owner != "operator@example.com" {
		t.Errorf("DISPATCH_PROJECT_OWNER_FALLBACK=operator@example.com: STRAY's owner after the boot = %q, %v; want the operator", owner, err)
	}
	// The grant is recorded as an operator's grant is: one project.access_changed of
	// change owner on STRAY, by the fallback's system actor, and the server's record of
	// it, naming no previous owner and the operator as the owner it left.
	var appended, records int
	var actor, payload, recordOwner string
	if err := database.Pool.QueryRow(ctx, `
		select count(*), coalesce(max(e.actor->>'kind') || ':' || max(e.actor->>'id'), '<none>'),
			coalesce(max(e.payload::text), '<none>'), count(c.event_id),
			coalesce(max(c.principal), '<none>') || '|' || coalesce(max(c.owner), '<none>')
		from events e left join project_access_changes c on c.event_id = e.id
		where e.project_key = 'STRAY' and e.type = 'project.access_changed'
	`).Scan(&appended, &actor, &payload, &records, &recordOwner); err != nil {
		t.Fatalf("read STRAY's access events: %v", err)
	}
	if appended != 1 || records != 1 || actor != "system:DISPATCH_PROJECT_OWNER_FALLBACK" ||
		payload != `{"change": "owner", "project": "STRAY"}` || recordOwner != "|operator@example.com" {
		t.Errorf("STRAY's grant: %d event(s) by %s carrying %s, %d record(s) %s; want one event of change owner by "+
			"system:DISPATCH_PROJECT_OWNER_FALLBACK and one record naming no previous owner and the operator",
			appended, actor, payload, records, recordOwner)
	}
}

// TestBootRefusesAnEmptySigningKeyFileWithoutPanicking checks that when DISPATCH_SIGNING_KEY
// is unset and the signing-key file is empty, Dispatch exits 1 and names the file before the
// people store would panic. It is the half of TestEverySettingReachesItsReader's case for that
// setting that starts a Dispatch process, apart so that it runs beside the other tests:
// it reads no process environment and no log.
func TestBootRefusesAnEmptySigningKeyFileWithoutPanicking(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	home := t.TempDir()
	keyFile := filepath.Join(home, ".local", "share", "dispatch", "signing-key")
	if err := os.MkdirAll(filepath.Dir(keyFile), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	process := startDispatchProcessWith(t, database.Pool.Config().ConnString(), dispatchOptions{Env: map[string]string{"HOME": home}})
	process.WaitExit(t, "its start with an empty signing-key file")
	output := process.Output.String()
	if code := process.Cmd.ProcessState.ExitCode(); code != 1 {
		t.Errorf("the boot with an empty signing-key file exited %d, want 1:\n%s", code, output)
	}
	if !strings.Contains(output, `msg="dispatch: load signing key"`) || !strings.Contains(output, keyFile) || !strings.Contains(output, "is empty") {
		t.Errorf("the boot with an empty signing-key file did not refuse it by name (%s):\n%s", keyFile, output)
	}
	if strings.Contains(output, "panic") {
		t.Errorf("the boot with an empty signing-key file panicked:\n%s", output)
	}
}

// Every setting the document service takes from boot reaches the service main builds
// (newDocumentService, through documentDeps): boot's seven values, each one distinct, are each
// found on the dependencies the service is built from.
func TestDocumentDepsCarryEveryBootSetting(t *testing.T) {
	t.Parallel()
	boot := bootConfig{
		SettleDelay:       11 * time.Second,
		MarkWait:          12 * time.Second,
		UnrecordedMarkTTL: 13 * time.Second,
		EditNoticeQuiet:   14 * time.Second,
		MaxLiveRooms:      15,
		MaxDocConnections: 16,
		TestHooksEnabled:  true,
	}
	got := documentDeps(boot, "", docs.Deps{})
	for _, field := range []struct {
		name      string
		got, want any
	}{
		{"Settle", got.Settle, boot.SettleDelay},
		{"MarkWait", got.MarkWait, boot.MarkWait},
		{"UnrecordedMarkTTL", got.UnrecordedMarkTTL, boot.UnrecordedMarkTTL},
		{"EditNoticeQuiet", got.EditNoticeQuiet, boot.EditNoticeQuiet},
		{"MaxLiveRooms", got.MaxLiveRooms, boot.MaxLiveRooms},
		{"MaxDocConnections", got.MaxDocConnections, boot.MaxDocConnections},
		{"TestHooks", got.TestHooks, boot.TestHooksEnabled},
	} {
		if field.got != field.want {
			t.Errorf("docs.Deps.%s = %v, want boot's %v: documentDeps drops the setting", field.name, field.got, field.want)
		}
	}
}

// The document service reads dashboard links at the origins the API reads them at: from one boot,
// with a served and a former address, the origins documentDeps gives the service are the ones
// api.NewDeps builds (Deps.Origins) from what main hands the router (appContextOptions), whatever
// the server URL ends in, and both read `/issues/ABC-1` under a server URL ending in `//`, one `/`
// or none as an issue, and so at the served and the former address.
func TestDocumentDepsReadLinksAsTheAPIDoes(t *testing.T) {
	t.Parallel()
	boot := bootConfig{ServedOrigins: []string{"https://b.example.test"}, FormerOrigins: []string{"https://old.example.test"}}
	documents := docs.New(docs.Deps{})
	t.Cleanup(func() {
		if err := documents.Shutdown(context.Background()); err != nil {
			t.Errorf("shut the document service down: %v", err)
		}
	})
	for _, serverURL := range []string{"https://dispatch.example", "https://dispatch.example/", "https://dispatch.example//"} {
		options := appContextOptions(boot, routes.AppContextOptions{ServerURL: serverURL})
		apiDeps, err := api.NewDeps(api.DepsInput{ServerURL: options.ServerURL, ServedOrigins: options.ServedOrigins, FormerOrigins: options.FormerOrigins, Docs: documents})
		if err != nil {
			t.Fatalf("api.NewDeps: %v", err)
		}
		docOrigins := documentDeps(boot, serverURL, docs.Deps{}).Origins
		if !reflect.DeepEqual(docOrigins, apiDeps.Origins) {
			t.Errorf("server URL %q: the document service reads links at %q and the API at %q, want one list", serverURL, docOrigins.Hosts(), apiDeps.Origins.Hosts())
		}
		for _, page := range []string{"https://dispatch.example/issues/ABC-1", "https://b.example.test/issues/ABC-1", "https://old.example.test/issues/ABC-1"} {
			apiRead, documentRead := text.Extract(page, apiDeps.Origins), text.Extract(page, docOrigins)
			if len(apiRead) != 1 || apiRead[0].Kind != "issue" || len(documentRead) != 1 || documentRead[0].Kind != "issue" {
				t.Errorf("server URL %q: the API reads %s as %+v and the document service as %+v, want the issue in both", serverURL, page, apiRead, documentRead)
			}
		}
	}
}

// documentCapReachesTheService hands name, one of the document service's caps, to the service
// main builds (newDocumentService) through the settings read alone, and reads back the cap it
// sets (capOf of docs.Service.RoomCapsForTest): unset, the service's own default of 1,000; set,
// its value; and a value that is not a positive integer refuses startup naming it.
func documentCapReachesTheService(t *testing.T, name string, capOf func(rooms, connections int) int) {
	t.Helper()
	for value, want := range map[string]int{"": 1000, " 25 ": 25} {
		boot := resolveWith(t, map[string]string{name: value})
		documents, _ := newDocumentService(boot, "", docs.Deps{})
		t.Cleanup(func() {
			if err := documents.Shutdown(context.Background()); err != nil {
				t.Errorf("shut the document service down: %v", err)
			}
		})
		if got := capOf(documents.RoomCapsForTest()); got != want {
			t.Errorf("%s=%q: the document service's cap is %d, want %d", name, value, got, want)
		}
	}
	for _, invalid := range []string{"0", "-5", "+3", "1.5", "lots"} {
		refusedWith(t, map[string]string{name: invalid}, fmt.Sprintf("%s=%q (expected a positive integer)", name, invalid))
	}
}

// whoamiAs is GET /api/v1/whoami from handler with token as the bearer, from behind a load
// balancer that saw the caller at the end of forwardedFor when it is not empty.
func whoamiAs(handler http.Handler, token, forwardedFor string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodGet, "/api/v1/whoami", nil)
	request.Header.Set("Authorization", "Bearer "+token)
	if forwardedFor != "" {
		request.Header.Set("X-Forwarded-For", forwardedFor)
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

// answersSharedToken reports whether a whoami response names the shared token: an agent with no
// owner.
func answersSharedToken(response *httptest.ResponseRecorder) bool {
	var caller struct {
		Kind  string  `json:"kind"`
		Owner *string `json:"owner"`
	}
	return response.Code == http.StatusOK && json.Unmarshal(response.Body.Bytes(), &caller) == nil &&
		caller.Kind == "agent" && caller.Owner == nil
}

// With DISPATCH_AGENT_TOKEN holding several values, the server main builds from the setting
// accepts every one on the HTTP API and refuses a value the setting does not list. A request that
// authenticates with a value after the first is logged once per address and User-Agent, with the
// load balancer's address and never a token.
func sharedAgentTokenListReachesTheAPI(t *testing.T) {
	// The server's request goroutines write the log while the test reads it.
	var logged cmdtest.LockedBuffer
	logtest.SetDefault(t, slog.NewJSONHandler(&logged, nil))
	previousTokenLines := func() []map[string]any {
		t.Helper()
		var lines []map[string]any
		for _, line := range strings.Split(logged.String(), "\n") {
			var decoded map[string]any
			if json.Unmarshal([]byte(line), &decoded) == nil && decoded["msg"] == "dispatch: request authenticated with a previous shared agent token" {
				lines = append(lines, decoded)
			}
		}
		return lines
	}

	boot := resolveWith(t, map[string]string{"DISPATCH_AGENT_TOKEN": "new-token\nold-token"})
	handler := routerFor(t, boot, routes.AppContextOptions{Store: storetest.Open(t)})

	for _, token := range []string{"new-token", "old-token"} {
		if response := whoamiAs(handler, token, "198.51.100.9, 203.0.113.7"); !answersSharedToken(response) {
			t.Errorf("GET /api/v1/whoami with %s answered %d %s, want 200 naming the shared token", token, response.Code, response.Body.String())
		}
	}
	if response := whoamiAs(handler, "third-token", "203.0.113.7"); response.Code != http.StatusUnauthorized {
		t.Errorf("GET /api/v1/whoami with a value the setting does not list answered %d %s, want 401", response.Code, response.Body.String())
	}

	// Again within the window from the same caller: nothing more is logged.
	whoamiAs(handler, "old-token", "203.0.113.7")
	lines := previousTokenLines()
	if len(lines) != 1 {
		t.Fatalf("previous-token log lines = %v, want one for the API caller", lines)
	}
	for key, value := range map[string]any{"entry": float64(2), "address": "203.0.113.7", "path": "/api/v1/whoami"} {
		if lines[0][key] != value {
			t.Errorf("the previous-token log line's %s = %v, want %v (line %v)", key, lines[0][key], value, lines[0])
		}
	}
	for _, token := range []string{"new-token", "old-token", "third-token"} {
		if strings.Contains(logged.String(), token) {
			t.Errorf("the log holds the token %q", token)
		}
	}
}

// TestACredentialPageWithAnUnreadableAccountTokenDoesNotBlameTheBroker: Dispatch's boot no longer
// reads the file DISPATCH_AGENT_SECRETS_ACCOUNT_TOKEN_FILE names, so a wrong path or an empty file
// boots, and only the first credential page finds it out. That call never reaches the broker, so
// the answer must not be AGENT_SECRETS_UNAVAILABLE, the code that tells an operator the broker is
// unreachable: what is wrong is Dispatch's own credential, which the operator fixes in Dispatch's
// deployment, not in the broker's.
func TestACredentialPageWithAnUnreadableAccountTokenDoesNotBlameTheBroker(t *testing.T) {
	t.Parallel()
	for name, tokenFile := range map[string]string{
		"a path that does not exist": filepath.Join(t.TempDir(), "missing"),
		"an empty file":              writeFile(t, "account-token", "\n"),
	} {
		t.Run(name, func(t *testing.T) {
			called := false
			broker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				called = true
				_, _ = w.Write([]byte(`{"requests":[]}`))
			}))
			defer broker.Close()
			boot := resolveWith(t, map[string]string{
				"DISPATCH_AGENT_SECRETS_URL":                broker.URL,
				"DISPATCH_AGENT_SECRETS_ACCOUNT_TOKEN_FILE": tokenFile,
			})
			request := signedIn(t, httptest.NewRequest(http.MethodGet, "/api/v1/credential-requests?approver=me", nil), "alice")
			response := httptest.NewRecorder()
			routerFor(t, boot, routes.AppContextOptions{}).ServeHTTP(response, request)
			if called {
				t.Fatal("the broker was called with no token Dispatch could read")
			}
			var answer struct {
				Code string `json:"code"`
			}
			if err := json.Unmarshal(response.Body.Bytes(), &answer); err != nil {
				t.Fatalf("GET /api/v1/credential-requests answered %d %s, which is not a JSON error", response.Code, response.Body.String())
			}
			if answer.Code == "AGENT_SECRETS_UNAVAILABLE" {
				t.Fatalf("GET /api/v1/credential-requests = %d %s: the broker was never called, so the answer must name Dispatch's own unreadable ServiceAccount token, not an unreachable broker", response.Code, response.Body.String())
			}
		})
	}
}

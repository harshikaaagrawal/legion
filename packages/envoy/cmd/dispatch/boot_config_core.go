package main

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/dispatch/api"
	"github.com/sjawhar/envoy/internal/dispatch/auth"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/envconf"
	"github.com/sjawhar/envoy/internal/principal"
	"github.com/sjawhar/envoy/internal/redact"
	"github.com/sjawhar/envoy/internal/roles"
	"github.com/sjawhar/envoy/listenfd"
	"github.com/sjawhar/envoy/natsurl"
	"github.com/sjawhar/envoy/pgdsn"
)

func resolveBootCore(env settingValues) (bootConfig, error) {
	if err := refuseRemovedSettings(env); err != nil {
		return bootConfig{}, err
	}
	boot := bootConfig{
		DatabaseURL:           strings.TrimSpace(env.get("DATABASE_URL")),
		ProjectOwnerFallback:  strings.TrimSpace(env.get("DISPATCH_PROJECT_OWNER_FALLBACK")),
		NewIssueLabel:         strings.TrimSpace(env.get("DISPATCH_NEW_ISSUE_LABEL")),
		NewIssueSession:       strings.TrimSpace(env.get("DISPATCH_NEW_ISSUE_SESSION")),
		SpecRoots:             specRootsSetting(env),
		GitHubAPIBase:         strings.TrimSpace(env.get("DISPATCH_GITHUB_API_BASE")),
		SignInIssuer:          strings.TrimSpace(env.get("DISPATCH_SIGNIN_ISSUER")),
		SignInClientID:        strings.TrimSpace(env.get("DISPATCH_SIGNIN_CLIENT_ID")),
		SignInClientSecret:    strings.TrimSpace(env.get("DISPATCH_SIGNIN_CLIENT_SECRET")),
		SignInGroup:           strings.TrimSpace(env.get("DISPATCH_SIGNIN_GROUP")),
		SignInDomain:          strings.TrimSpace(env.get("DISPATCH_SIGNIN_DOMAIN")),
		NATSDisabled:          env.get("DISPATCH_NATS_DISABLED") == "1",
		TestHooksEnabled:      env.get("DISPATCH_TEST_HOOKS") == "1",
		WebDist:               env.get("DISPATCH_WEB_DIST"),
		FileStoreBucket:       strings.TrimSpace(env.get("DISPATCH_FILE_STORE_BUCKET")),
		DevSignInSharedKey:    env.get("DISPATCH_DEV_SIGNIN_SHARED_KEY"),
		InsecureCookie:        env.get("DISPATCH_INSECURE_COOKIE") != "",
		EnvoyToken:            env.get("ENVOY_TOKEN"),
		EnvoyAccountTokenFile: strings.TrimSpace(env.get("ENVOY_ACCOUNT_TOKEN_FILE")),
		EnvoyGoogleAudience:   strings.TrimSpace(env.get("ENVOY_ACCOUNT_GOOGLE_AUDIENCE")),
	}
	if boot.DatabaseURL == "" {
		return bootConfig{}, errors.New("DATABASE_URL required")
	}
	// Before the dev sign-in fence parses it (loopbackDatabase), which would print part of a
	// password a refused DSN leaves in its host or in pgx's quote of it.
	if err := pgdsn.Refusal(store.DSNSetting, boot.DatabaseURL); err != nil {
		return bootConfig{}, err
	}
	if boot.GitHubAPIBase != "" {
		if err := gitHubAPIBaseRefusal(boot.GitHubAPIBase); err != nil {
			return bootConfig{}, err
		}
	}
	if fallback := boot.ProjectOwnerFallback; fallback != "" {
		if err := principal.CheckPersonLogin(fallback); err != nil {
			return bootConfig{}, fmt.Errorf("DISPATCH_PROJECT_OWNER_FALLBACK must be a lowercase email, the one a full member signed in with; got a value of %d characters", len(fallback))
		}
	}
	if boot.EnvoyAccountTokenFile != "" && boot.EnvoyGoogleAudience != "" {
		return bootConfig{}, errors.New("ENVOY_ACCOUNT_TOKEN_FILE and ENVOY_ACCOUNT_GOOGLE_AUDIENCE each name Dispatch's identity at the Envoy listener; set one of them")
	}
	agentTokens := env.get("DISPATCH_AGENT_TOKEN")
	if strings.TrimSpace(agentTokens) == "" {
		return bootConfig{}, errors.New("DISPATCH_AGENT_TOKEN required")
	}
	tokens, err := auth.ParseSharedAgentTokens(agentTokens)
	if err != nil {
		return bootConfig{}, fmt.Errorf("DISPATCH_AGENT_TOKEN %w", err)
	}
	boot.AgentTokens = tokens
	if setting := env.get("DISPATCH_SIGNING_KEY"); strings.TrimSpace(setting) != "" {
		if boot.SigningKey, err = auth.ParseSigningKeys(setting); err != nil {
			return bootConfig{}, fmt.Errorf("DISPATCH_SIGNING_KEY %w", err)
		}
	}
	boot.ListenAddr, boot.ListenSocket, err = resolveListen(env)
	if err != nil {
		return bootConfig{}, err
	}
	pprofAddr, err := pprofAddress(env)
	if err != nil {
		return bootConfig{}, err
	}
	boot.PprofAddr = pprofAddr
	if boot.MaxLiveRooms, err = positiveSetting(env, "DISPATCH_MAX_LIVE_ROOMS"); err != nil {
		return bootConfig{}, err
	}
	if boot.MaxDocConnections, err = positiveSetting(env, "DISPATCH_MAX_DOC_CONNECTIONS"); err != nil {
		return bootConfig{}, err
	}
	if boot.NATSReplicas, err = bus.ParseNATSReplicas(env.get(bus.ReplicasEnvVar)); err != nil {
		return bootConfig{}, err
	}
	if boot.StreamMaxBytes, err = bus.ParseStreamMaxBytes(env.get(bus.StreamMaxBytesEnvVar)); err != nil {
		return bootConfig{}, err
	}
	if boot.RoleHolderWindows, err = roleHolderWindows(env); err != nil {
		return bootConfig{}, err
	}
	if boot.APIV1End, err = apiV1End(env); err != nil {
		return bootConfig{}, err
	}
	if boot.SearchFillOff, err = searchFillOff(env); err != nil {
		return bootConfig{}, err
	}
	if boot.SearchHedgeAfter, err = searchHedgeAfter(env); err != nil {
		return bootConfig{}, err
	}
	return boot, nil
}

// credentialURLRefusal is why raw, the value of the setting named setting, is refused as a URL
// that can carry a credential, or nil: one with a user name or a password, an "@" after its host
// (natsurl.UserinfoPastHost: where a credential holding a "/", "?" or "#" written as the user
// lands), a query or a fragment, each named by the setting alone, as the daemon refuses them in
// agent_secrets.url. what names the URL the setting holds, which has none of them. A value that
// does not parse is nil here: the caller's shape check names it through redact.URL. Dispatch
// builds every request to such a URL on it, and net/http masks a password but not a user name or
// a query in the errors it returns, which reach Dispatch's log and, from the Envoy listener's
// client, its API's answers.
func credentialURLRefusal(setting, what, raw string) error {
	parsed, err := url.Parse(raw)
	switch {
	case err != nil:
		return nil
	case parsed.User != nil:
		return fmt.Errorf("%s cannot be read: it holds a user name or a password, which %s has none of", setting, what)
	case natsurl.UserinfoPastHost(parsed):
		return errors.New(setting + " cannot be read: " + natsurl.UserinfoPastHostReason)
	case parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || strings.Contains(raw, "#"):
		return fmt.Errorf("%s cannot be read: it holds a query or a fragment, which %s has none of", setting, what)
	}
	return nil
}

// agentSecretsURLRefusal is why raw, DISPATCH_AGENT_SECRETS_URL's value, is no broker URL, or nil:
// one credentialURLRefusal refuses, and one that is no absolute http(s) URL with no path, named
// through redact.URL. Dispatch's introspection and its broker client build every request on it.
func agentSecretsURLRefusal(raw string) error {
	if err := credentialURLRefusal("DISPATCH_AGENT_SECRETS_URL", "the broker's URL", raw); err != nil {
		return err
	}
	parsed, err := url.Parse(raw)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.Path != "" {
		return fmt.Errorf("DISPATCH_AGENT_SECRETS_URL=%q (expected an absolute http(s) URL with no path)", redact.URL(raw))
	}
	return nil
}

// gitHubAPIBaseRefusal is why raw, DISPATCH_GITHUB_API_BASE's value, is refused, or nil: one
// credentialURLRefusal refuses, and one that is no absolute http(s) URL with a host, named through
// redact.URL, as ENVOY_URL's shape refusal is. credentialURLRefusal reads only a value net/url
// parses as a URL with an authority, so the shape check refuses what it cannot read: a value that
// does not parse (an unencoded "%" or a space in its password), and one with no "//" after its
// scheme (`ghuser:<token>@ghe.example/api/v3`, read as the scheme `ghuser` and an opaque rest). The
// GitHub App client builds every request on the base and names the request's URL in its own
// words on a failed call (githubapp's `<method> <target>: …`), password and all, which reaches
// the 502 of the App installation route, a CI check's detail and the GitHub read record /healthz
// serves. The server and redeliver-webhooks each read it. A base with a path (GitHub Enterprise's
// `/api/v3`) loads.
func gitHubAPIBaseRefusal(raw string) error {
	if err := credentialURLRefusal("DISPATCH_GITHUB_API_BASE", "the GitHub API's base URL", raw); err != nil {
		return err
	}
	parsed, err := url.Parse(raw)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return fmt.Errorf("DISPATCH_GITHUB_API_BASE=%q (expected an absolute http(s) URL with a host)", redact.URL(raw))
	}
	return nil
}

// parsePort reads the port a setting names: decimal digits alone, 1-65535. The error names the
// setting, so a refusal says which variable to fix.
func parsePort(name, raw string) (int, error) {
	port, err := strconv.Atoi(raw)
	if err != nil || strings.TrimLeft(raw, "0123456789") != "" || port < 1 || port > 65535 {
		return 0, fmt.Errorf("invalid %s %q: want a port number 1-65535", name, raw)
	}
	return port, nil
}

// positiveSetting reads the positive whole number the setting name holds: decimal digits alone,
// at least 1, with whitespace at either end ignored; unset or empty, it is 0. The error names the
// setting and the value, so a refusal says which variable to fix.
func positiveSetting(env settingValues, name string) (int, error) {
	raw := strings.TrimSpace(env.get(name))
	if raw == "" {
		return 0, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil || strings.TrimLeft(raw, "0123456789") != "" || value < 1 {
		return 0, fmt.Errorf("%s=%q (expected a positive integer)", name, raw)
	}
	return value, nil
}

// apiV1End reads DISPATCH_API_V1_END, the instant /api/v1 ends, as time.RFC3339 parses it once
// whitespace at either end is trimmed (envoy-infra's gcp:Dispatch parses its apiV1End input the
// same way but untrimmed, so it refuses a value with such whitespace before it renders the
// variable); unset or empty, it is the zero time, no end. A value it cannot read refuses startup,
// since serving on would keep /api/v1 past the end the deployment set.
func apiV1End(env settingValues) (time.Time, error) {
	raw := strings.TrimSpace(env.get("DISPATCH_API_V1_END"))
	if raw == "" {
		return time.Time{}, nil
	}
	end, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}, fmt.Errorf("DISPATCH_API_V1_END=%q is not an RFC 3339 time, such as 2027-01-01T00:00:00Z; leave it unset for no end of /api/v1", raw)
	}
	return end, nil
}

// searchFillOff reads DISPATCH_SEARCH_FILL: on, or unset, starts the keyword fill, and off defers
// it. Any other value refuses the boot, naming the variable.
func searchFillOff(env settingValues) (bool, error) {
	switch value := env.get("DISPATCH_SEARCH_FILL"); value {
	case "", "on":
		return false, nil
	case "off":
		return true, nil
	default:
		return false, fmt.Errorf("DISPATCH_SEARCH_FILL=%q (expected on or off)", value)
	}
}

// searchHedgeAfter reads DISPATCH_SEARCH_HEDGE_AFTER, a Go duration with whitespace at either end
// ignored: how long a search of the present lets its meaning statement run before it starts its
// keyword statement beside it. Unset or empty, it is 0, no hedge, and search runs the meaning
// statement under its whole bound and then one keyword read of 1 s, the fallback after the
// bound. A value that is not a positive duration below api.SearchStatementBound refuses the
// boot, naming the variable: a hedge at or past the bound would leave the keyword statement no
// time inside it.
func searchHedgeAfter(env settingValues) (time.Duration, error) {
	raw := strings.TrimSpace(env.get("DISPATCH_SEARCH_HEDGE_AFTER"))
	if raw == "" {
		return 0, nil
	}
	value, err := time.ParseDuration(raw)
	if err != nil || value <= 0 || value >= api.SearchStatementBound {
		return 0, fmt.Errorf("DISPATCH_SEARCH_HEDGE_AFTER=%q (expected a positive Go duration below %s, the bound on a search statement, such as 9s; leave it unset for no hedge)", raw, api.SearchStatementBound)
	}
	return value, nil
}

// roleHolderWindows are the session windows Dispatch judges a role route's holder by, read
// through the helper the listener reads its own with (envconf.SessionWindows): the listener's
// two settings, their compiled defaults, a warning and the default for a value no duration can
// be read from, and a refusal to start for one that is not positive. It hands the helper the
// settings table's own lookup, so Dispatch still reads its environment in one place
// (settings.go, TestNoReaderBypassesTheSettingsTable).
//
// Both processes judge the same holder, so both carry the same values. Dispatch left to the
// compiled windows calls a holder gone whose horizon the deployment raised, counts its role
// route reached and marks the event published with nothing sent (forwardOf), while the
// listener, carrying the raise, still calls that holder unresponsive and keeps its claim: the
// event reaches it never (dispatch://INFRA-392).
func roleHolderWindows(env settingValues) (roles.Windows, error) {
	live, horizon, err := envconf.SessionWindows(slog.Default(), env.lookup)
	if err != nil {
		return roles.Windows{}, err
	}
	return roles.Windows{Live: live, Horizon: horizon}, nil
}

// resolveListen says where the server serves. With DISPATCH_LISTEN_FD it is the inherited socket
// that names, at the socket's own address, and DISPATCH_LISTEN_HOST and DISPATCH_PORT, each only
// when set, must name that address: no default stands in for one that is unset. An empty value
// reads as unset: without the socket an empty one is its default, and the listener reads an empty
// ENVOY_LISTEN_HOST or PORT as unset too. Without DISPATCH_LISTEN_FD, it is the address
// listenAddress builds, for main to bind. It only inspects the socket; main adopts it, so nothing a
// caller of resolveBootConfig gets owns a descriptor.
func resolveListen(env settingValues) (string, *listenfd.Socket, error) {
	descriptor, set := env.lookup("DISPATCH_LISTEN_FD")
	if !set {
		address, err := listenAddress(env)
		return address, nil, err
	}
	socket, err := listenfd.Inspect("DISPATCH_LISTEN_FD", descriptor)
	if err != nil {
		return "", nil, err
	}
	setting := func(name string) listenfd.Setting {
		value := strings.TrimSpace(env.get(name))
		return listenfd.Setting{Name: name, Value: value, Set: value != ""}
	}
	if err := socket.CheckAgainst(setting("DISPATCH_LISTEN_HOST"), setting("DISPATCH_PORT")); err != nil {
		return "", nil, err
	}
	return socket.Addr().String(), &socket, nil
}

// listenAddress builds the listen address from DISPATCH_LISTEN_HOST and DISPATCH_PORT
// (defaultListenPort when unset). An empty host binds every interface (the containerized
// production default); local compose deployments set 127.0.0.1. An IPv6 host may be written with
// or without brackets: one pair comes off here and JoinHostPort puts it back.
func listenAddress(env settingValues) (string, error) {
	host := strings.TrimSpace(env.get("DISPATCH_LISTEN_HOST"))
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = host[1 : len(host)-1]
	}
	port := strings.TrimSpace(env.get("DISPATCH_PORT"))
	if port == "" {
		port = defaultListenPort
	} else if _, err := parsePort("DISPATCH_PORT", port); err != nil {
		return "", err
	}
	return net.JoinHostPort(host, port), nil
}

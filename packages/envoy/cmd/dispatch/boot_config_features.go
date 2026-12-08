package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/netip"
	"net/url"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/cipher/netaddr"
	"github.com/sjawhar/envoy/internal/dispatch/auth"
	dispatchcipher "github.com/sjawhar/envoy/internal/dispatch/cipher"
	"github.com/sjawhar/envoy/internal/dispatch/embed"
	"github.com/sjawhar/envoy/internal/dispatch/identity"
	"github.com/sjawhar/envoy/internal/dispatch/routes"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/oidc"
	"github.com/sjawhar/envoy/internal/redact"
	"github.com/sjawhar/envoy/pgdsn"
)

func resolveBootFeatures(env settingValues, boot bootConfig) (bootConfig, error) {
	var err error
	if boot.VerdictAppID, err = verdictAppID(env); err != nil {
		return bootConfig{}, err
	}
	if boot.MergeWindowRepos, err = mergeWindowRepos(env, boot.NATSDisabled); err != nil {
		return bootConfig{}, err
	}
	if boot.MergeWindowWorkerURL, err = mergeWindowWorkerURL(env, boot.MergeWindowRepos); err != nil {
		return bootConfig{}, err
	}
	if boot.MergeWindowQueueCaps, err = mergeWindowQueueCaps(env, boot.MergeWindowRepos); err != nil {
		return bootConfig{}, err
	}
	if boot.MergeWindowApprovalCheck, err = mergeWindowApprovalCheck(env, boot.MergeWindowRepos); err != nil {
		return bootConfig{}, err
	}
	if boot.MergeGroupCancels, err = mergeGroupCancels(env, boot.NATSDisabled); err != nil {
		return bootConfig{}, err
	}
	if boot.CancelApp, err = cancelApp(env, boot.MergeGroupCancels); err != nil {
		return bootConfig{}, err
	}
	if value, set := env.lookup("DISPATCH_CLOSE_PULL_REQUESTS"); set {
		if value != "on" {
			return bootConfig{}, errors.New(`DISPATCH_CLOSE_PULL_REQUESTS must be unset or set to "on"`)
		}
		boot.ClosePullRequests = true
	}
	for _, setting := range []struct {
		name   string
		target *bool
	}{
		{"DISPATCH_TEST_ROSTER_UNCACHED", &boot.ListenerRosterUncached},
		{"DISPATCH_TEST_EMBEDDER_OFF", &boot.EmbedderOff},
		{"DISPATCH_TEST_CREATE_STAGED", &boot.CreateStaged},
		{"DISPATCH_TEST_RECONCILE_AT_START", &boot.ReconcileAtStart},
		// kept for one release: decisions-step
		{"DISPATCH_TEST_HOLD_DECISIONS_STEP", &boot.HoldDecisionsStep},
		{"DISPATCH_TEST_ARCHITECTURE_IMPORT_AT_START", &boot.ArchitectureImportAtStart},
		{"DISPATCH_TEST_CI_RECONCILE_AT_START", &boot.CIReconcileAtStart},
	} {
		if err := testHookBool(env, setting.name, boot.TestHooksEnabled, setting.target); err != nil {
			return bootConfig{}, err
		}
	}
	switch rule := env.get("DISPATCH_PARENT_STATUS_RULE"); rule {
	case "", "off":
	case "on":
		boot.ParentStatusRule = true
	default:
		return bootConfig{}, fmt.Errorf("DISPATCH_PARENT_STATUS_RULE=%q (expected on, off or unset)", rule)
	}
	identityMode := strings.TrimSpace(env.get("DISPATCH_IDENTITY"))
	if err := checkSignInSettings(boot, identityMode); err != nil {
		return bootConfig{}, err
	}
	var devSignIn bool
	switch flag := env.get("DISPATCH_DEV_SIGNIN"); flag {
	case "":
	case "1":
		devSignIn = true
	default:
		return bootConfig{}, fmt.Errorf("DISPATCH_DEV_SIGNIN=%q (expected 1 or unset)", flag)
	}
	// The shared key only ever replaces dev sign-in's per-process key; a server without the flag
	// would ignore it, and a value an operator sets expecting it to sign their deployment's cookies
	// would sign nothing.
	if !devSignIn && boot.DevSignInSharedKey != "" {
		return bootConfig{}, errors.New("DISPATCH_DEV_SIGNIN_SHARED_KEY is read only with DISPATCH_DEV_SIGNIN=1, by the processes of one local harness; unset it, and set DISPATCH_SIGNING_KEY to give a deployment's processes one key")
	}

	iapAudience := strings.TrimSpace(env.get("DISPATCH_IAP_AUDIENCE"))
	switch mode := identityMode; {
	case mode == "" || mode == "cookie":
		// Cookie identity takes no sign-in setting: with none set, and no DISPATCH_DEV_SIGNIN,
		// Dispatch asks nobody to sign in, refuses every cookie an earlier sign-in minted (requestIdentityFor), and serves
		// its agent-token API alone.
	case mode == "iap":
		if iapAudience == "" {
			return bootConfig{}, errors.New("DISPATCH_IAP_AUDIENCE required: DISPATCH_IDENTITY=iap admits a request only on an assertion Identity-Aware Proxy signed for that audience, /projects/<project number>/global/backendServices/<backend service id> behind a load balancer")
		}
		if !iapAudienceShape.MatchString(iapAudience) {
			return bootConfig{}, fmt.Errorf("DISPATCH_IAP_AUDIENCE=%q must be the audience IAP signs its assertions for, which begins /projects/<project number>/, such as /projects/<project number>/global/backendServices/<backend service id>", iapAudience)
		}
		boot.IAPAudience, boot.IAPKeySetURL = iapAudience, oidc.IAPKeySetURL
	case strings.HasPrefix(mode, "header:"):
		boot.IdentityHeader = strings.TrimSpace(strings.TrimPrefix(mode, "header:"))
		if boot.IdentityHeader == "" {
			return bootConfig{}, errors.New("DISPATCH_IDENTITY header name required")
		}
		// The header is fixed (identity.UserHeader), so header identity never reads a credential
		// header such as Authorization or Cookie as a person.
		if http.CanonicalHeaderKey(boot.IdentityHeader) != identity.UserHeader {
			return bootConfig{}, fmt.Errorf("DISPATCH_IDENTITY=%q: header identity reads %s alone; set DISPATCH_IDENTITY=header:%s", mode, identity.UserHeader, identity.UserHeader)
		}
		if env.get("DISPATCH_IDENTITY_HEADER_TRUSTED") != "1" {
			return bootConfig{}, errors.New("DISPATCH_IDENTITY_HEADER_TRUSTED=1 required: header identity is only for tests and local harnesses")
		}
	default:
		return bootConfig{}, fmt.Errorf("DISPATCH_IDENTITY=%q (expected cookie, iap or header:%s)", mode, identity.UserHeader)
	}
	if iapAudience != "" && boot.IAPAudience == "" {
		return bootConfig{}, errors.New("DISPATCH_IAP_AUDIENCE is read only with DISPATCH_IDENTITY=iap; unset it, or set DISPATCH_IDENTITY=iap")
	}
	envoyURL := strings.TrimSpace(env.get("ENVOY_URL"))
	if envoyURL == "" {
		envoyURL = defaultEnvoyURL
	}
	if boot.EnvoyURL, err = httpURLSetting("ENVOY_URL", "the Envoy listener's URL", envoyURL); err != nil {
		return bootConfig{}, err
	}

	// The pair's both-or-neither rule lives in internal/oidc so the listener
	// applies the same one; oidc.New stays out of this function, which reads
	// the environment and returns errors and nothing else.
	boot.OIDCIssuer, boot.OIDCAudience, err = oidc.ConfigFromEnv(env.get,
		"DISPATCH_OIDC_ISSUER", "DISPATCH_OIDC_AUDIENCE")
	if err != nil {
		return bootConfig{}, err
	}

	agentSecretsURL := strings.TrimSuffix(strings.TrimSpace(env.get("DISPATCH_AGENT_SECRETS_URL")), "/")
	if agentSecretsURL != "" {
		if err := agentSecretsURLRefusal(agentSecretsURL); err != nil {
			return bootConfig{}, err
		}
		boot.AgentSecretsURL = agentSecretsURL
		boot.AgentSecretsTokenFile = strings.TrimSpace(env.get(dispatchcipher.TokenFileSetting))
		if boot.AgentSecretsTokenFile == "" {
			return bootConfig{}, errors.New(dispatchcipher.TokenFileSetting + " is required when DISPATCH_AGENT_SECRETS_URL is set: Dispatch calls the broker with its own projected Kubernetes ServiceAccount token")
		}
	}
	// The value is strict, as DISPATCH_DEV_SIGNIN's is: a misspelt `on` must refuse the boot, not
	// leave a deployment that meant to refuse these writes taking them.
	switch value := env.get("DISPATCH_LEGION_STATUS_SCOPE"); value {
	case "", "off":
	case "on":
		boot.LegionStatusScope = true
	default:
		return bootConfig{}, fmt.Errorf("DISPATCH_LEGION_STATUS_SCOPE=%q (expected on, off or unset)", value)
	}
	boot.ProofOrigins, err = proofOriginEntries(env.get("DISPATCH_PROOF_ORIGINS"))
	if err != nil {
		return bootConfig{}, err
	}
	// Their hosts beside the canonical origin's are checked once it is read (checkServedOrigins).
	if boot.ServedOrigins, boot.FormerOrigins, err = parseAddressLists(env); err != nil {
		return bootConfig{}, err
	}
	// Their hosts beside Dispatch's own addresses are checked with those (checkConversationFrameOrigins).
	if boot.ConversationFrameOrigins, err = parseConversationFrameOrigins(env.get(conversationFrameSetting)); err != nil {
		return bootConfig{}, err
	}
	if boot.TrustedProxyRanges, err = parseTrustedProxyRanges(env.get("DISPATCH_TRUSTED_PROXY_RANGES")); err != nil {
		return bootConfig{}, err
	}
	boot.Embedder, err = resolveEmbedder(env)
	if err != nil {
		return bootConfig{}, err
	}
	boot.Answerer, err = resolveAnswerer(env, boot.Embedder.Place)
	if err != nil {
		return bootConfig{}, err
	}
	boot.Writing, err = resolveWritingSettings(env, boot.TestHooksEnabled, boot.Answerer)
	if err != nil {
		return bootConfig{}, err
	}
	// The dev embedder's vectors mean nothing beyond the words a text and a query share, so a
	// deployment that set it would answer meaning search with them and never know.
	if !devSignIn && boot.Embedder.Place == embed.PlaceDev {
		return bootConfig{}, errors.New("DISPATCH_DEV_EMBEDDER is read only with DISPATCH_DEV_SIGNIN=1, by the processes of one local harness; unset it, and set DISPATCH_EMBEDDER to embed a deployment's text at a model service")
	}

	if devSignIn {
		if err := devSignInFence(boot, env); err != nil {
			return bootConfig{}, err
		}
		boot.DevSignIn = true
	}
	localRUMFixture := boot.DevSignIn || (boot.IdentityHeader != "" && routes.LoopbackHostPort(boot.ListenAddr))
	if boot.RUM, err = resolveRUMConfig(env, localRUMFixture); err != nil {
		return bootConfig{}, err
	}
	return boot, nil
}

// rumIntakeHosts are Datadog's supported production sites and their Browser SDK intake hosts.
var rumIntakeHosts = map[string]string{
	"datadoghq.com":     "browser-intake-datadoghq.com",
	"us3.datadoghq.com": "browser-intake-us3-datadoghq.com",
	"us5.datadoghq.com": "browser-intake-us5-datadoghq.com",
	"datadoghq.eu":      "browser-intake-datadoghq.eu",
	"ddog-gov.com":      "browser-intake-ddog-gov.com",
	"us2.ddog-gov.com":  "browser-intake-us2-ddog-gov.com",
	"ap1.datadoghq.com": "browser-intake-ap1-datadoghq.com",
	"ap2.datadoghq.com": "browser-intake-ap2-datadoghq.com",
	"uk1.datadoghq.com": "browser-intake-uk1-datadoghq.com",
}

// resolveRUMConfig refuses unsafe test overrides even when the production settings disable RUM.
// Neither a refusal nor a warning includes setting values.
func resolveRUMConfig(env settingValues, localFixture bool) (*routes.RUMConfig, error) {
	var config routes.RUMConfig
	const overrideSetting = "DISPATCH_TEST_RUM_INTAKE_ORIGIN"
	if override := env.get(overrideSetting); override != "" {
		if !localFixture {
			return nil, errors.New(overrideSetting + " requires a loopback listener with trusted-header identity or fenced dev sign-in")
		}
		origin, err := url.Parse(strings.TrimSpace(override))
		if err != nil || origin.Scheme != "http" || !routes.LoopbackName(origin.Hostname()) ||
			origin.User != nil || origin.RawQuery != "" || origin.ForceQuery || strings.Contains(override, "#") ||
			(origin.EscapedPath() != "" && origin.EscapedPath() != "/") {
			return nil, errors.New(overrideSetting + " must be a loopback HTTP origin, with no credentials, path other than /, query or fragment")
		}
		config.IntakeOrigin = url.URL{Scheme: origin.Scheme, Host: origin.Host}
	}
	const siteSetting = "DISPATCH_RUM_SITE"
	missing := make([]string, 0, 4)
	for _, setting := range []struct {
		name   string
		target *string
	}{
		{"DISPATCH_RUM_APPLICATION_ID", &config.ApplicationID},
		{"DISPATCH_RUM_CLIENT_TOKEN", &config.ClientToken},
		{siteSetting, &config.Site},
		{"DISPATCH_RUM_ENV", &config.Env},
	} {
		*setting.target = strings.TrimSpace(env.get(setting.name))
		if *setting.target == "" {
			missing = append(missing, setting.name)
		}
	}
	if config == (routes.RUMConfig{}) {
		return nil, nil
	}
	host := rumIntakeHosts[config.Site]
	if len(missing) != 0 || host == "" {
		attrs := make([]slog.Attr, 0, 2)
		if len(missing) != 0 {
			attrs = append(attrs, slog.String("missing", strings.Join(missing, ", ")))
		}
		if config.Site != "" && host == "" {
			attrs = append(attrs, slog.String("unsupported", siteSetting))
		}
		slog.LogAttrs(context.Background(), slog.LevelWarn, "dispatch: browser RUM disabled", attrs...)
		return nil, nil
	}
	if config.IntakeOrigin.Host == "" {
		config.IntakeOrigin = url.URL{Scheme: "https", Host: host}
	}
	return &config, nil
}

// specRootsSetting is DISPATCH_SPEC_ROOTS as the server and the backfill commands read it: the
// issue keys of the roots of The Spec, trimmed, which api.NewSpecForm parses.
func specRootsSetting(env settingValues) string {
	return strings.TrimSpace(env.get("DISPATCH_SPEC_ROOTS"))
}

// devSignInFence is the dev sign-in fence over the environment; devSignInLoadedFence covers what
// main loads after it. With the flag any loopback client signs in as any person it names, so the
// process must listen, keep its data and reach the services that act on a human's word (NATS, the
// secrets broker, the Envoy listener that delivers mentions and messages, GitHub as the App) on
// this machine alone, and sign its cookies with a key no production server holds: one of its own,
// or one derived from DISPATCH_DEV_SIGNIN_SHARED_KEY under a dev-only label (sessionSigningKey),
// which the other processes of its harness derive too and a production server never signs with.
func devSignInFence(boot bootConfig, env settingValues) error {
	if boot.IdentityHeader != "" || boot.IAPAudience != "" {
		return errors.New("DISPATCH_DEV_SIGNIN=1 mints session cookies, so DISPATCH_IDENTITY must be cookie")
	}
	if boot.SignInIssuer != "" {
		return errors.New("DISPATCH_DEV_SIGNIN=1 signs people in without the sign-in issuer, so DISPATCH_SIGNIN_* must be unset: a loopback server holds no sign-in client secret")
	}
	if !routes.LoopbackHostPort(boot.ListenAddr) {
		if boot.ListenSocket != nil {
			return fmt.Errorf("DISPATCH_DEV_SIGNIN=1 is for a loopback server only: %s, must be on 127.0.0.1 or [::1]", boot.ListenSocket)
		}
		return fmt.Errorf("DISPATCH_DEV_SIGNIN=1 is for a loopback server only: DISPATCH_LISTEN_HOST=%q (listen address %q) must be 127.0.0.1 or [::1]", env.get("DISPATCH_LISTEN_HOST"), boot.ListenAddr)
	}
	if err := loopbackDatabase(boot.DatabaseURL); err != nil {
		return err
	}
	if !boot.SigningKey.Empty() {
		return errors.New("DISPATCH_DEV_SIGNIN=1 signs cookies with a key generated for this process, or derived from DISPATCH_DEV_SIGNIN_SHARED_KEY when the processes of one local harness share their cookies; unset DISPATCH_SIGNING_KEY")
	}
	if !boot.NATSDisabled && env.get(bus.AllowRemoteEnvVar) == "1" {
		return fmt.Errorf("DISPATCH_DEV_SIGNIN=1 publishes to this machine's NATS only: unset %s, or set DISPATCH_NATS_DISABLED=1", bus.AllowRemoteEnvVar)
	}
	if boot.AgentSecretsURL != "" {
		if !routes.LoopbackURL(boot.AgentSecretsURL) {
			return fmt.Errorf("DISPATCH_DEV_SIGNIN=1 decides credential requests on this machine's secrets broker only: DISPATCH_AGENT_SECRETS_URL=%q must name 127.0.0.1, [::1] or localhost", redact.URL(boot.AgentSecretsURL))
		}
	}
	if !routes.LoopbackURL(boot.EnvoyURL) {
		return fmt.Errorf("DISPATCH_DEV_SIGNIN=1 delivers through this machine's Envoy listener only: ENVOY_URL=%q must name 127.0.0.1, [::1] or localhost", redact.URL(boot.EnvoyURL))
	}
	return nil
}

// devSignInLoadedFence is the dev sign-in fence over what main loads after the environment: the
// dashboard origin from envoy.json, and the GitHub App from the environment or the data dir's
// app.json. With the flag a loopback client acts as any person it names, and a person can make the
// App act: saving an architecture source has the App probe and import the repository the caller
// names. The private key is the credential that acts (githubapp.New builds no client without it,
// the App JWT names the client ID, and nothing sends the numeric App ID), so:
//   - a key from app.json, where a developer keeps the real App's key, is refused whatever the
//     base;
//   - a key from the environment may sign calls only to a loopback host. That checks the host, not
//     what listens there: every App call hands a signed App JWT to whatever owns the port, so the
//     key must be a throwaway, as the one packages/dispatch/e2e/run-server.sh generates.
//
// The merge-group cancel App's key (boot.CancelApp) acts too, and comes from the environment
// alone (DISPATCH_CANCEL_APP_PEM_B64), so it is held to the second rule.
func devSignInLoadedFence(boot bootConfig, serverURL string, app *auth.AppConfig, source appCredentialSource) error {
	if !boot.DevSignIn {
		return nil
	}
	if _, err := routes.DevSignInOrigin(serverURL); err != nil {
		return err
	}
	loopback := routes.LoopbackURL(boot.GitHubAPIBase)
	if app != nil && app.PEM != "" {
		if source.Path != "" {
			return fmt.Errorf("DISPATCH_DEV_SIGNIN=1 refuses the App private key in %s, whatever DISPATCH_GITHUB_API_BASE names: that file is where the real App's key is kept, and with the flag any loopback client can have the App sign calls. Pass a throwaway App in the environment instead (DISPATCH_APP_CLIENT_ID and a generated DISPATCH_APP_PEM_B64, which take precedence over app.json), with DISPATCH_GITHUB_API_BASE naming a GitHub fake on a loopback host, as packages/dispatch/e2e/run-server.sh does", source.Path)
		}
		if !loopback {
			return fmt.Errorf("DISPATCH_DEV_SIGNIN=1 lets the App private key (DISPATCH_APP_PEM_B64) sign calls only to a loopback host: DISPATCH_GITHUB_API_BASE=%q (empty is https://api.github.com) must name 127.0.0.1, [::1] or localhost. Use a throwaway key: every App call hands a signed App JWT to whatever listens there", redact.URL(boot.GitHubAPIBase))
		}
	}
	if boot.CancelApp != nil && !loopback {
		return fmt.Errorf("DISPATCH_DEV_SIGNIN=1 lets the merge-group cancel App's private key (DISPATCH_CANCEL_APP_PEM_B64) sign calls only to a loopback host: DISPATCH_GITHUB_API_BASE=%q (empty is https://api.github.com) must name 127.0.0.1, [::1] or localhost. Use a throwaway key: every App call hands a signed App JWT to whatever listens there", redact.URL(boot.GitHubAPIBase))
	}
	return nil
}

// loopbackDatabase refuses a DATABASE_URL with a host that is not this machine: the data a
// dev-sign-in server serves to any local process must be a scratch database here. pgx parses
// both the URL and the key=value forms, multi-host lists included, exactly as store.Open will. A
// DSN pgx cannot parse is named through pgdsn.ConnectError, never by pgx's text, which quotes it;
// resolveBootConfig has refused one whose host would hold part of a password (pgdsn.Refusal).
func loopbackDatabase(databaseURL string) error {
	config, err := pgx.ParseConfig(databaseURL)
	if err != nil {
		return pgdsn.ConnectError(store.DSNSetting, databaseURL, err)
	}
	hosts := []string{config.Host}
	for _, fallback := range config.Fallbacks {
		hosts = append(hosts, fallback.Host)
	}
	for _, host := range hosts {
		if !strings.HasPrefix(host, "/") && !routes.LoopbackName(host) {
			return fmt.Errorf("DISPATCH_DEV_SIGNIN=1 serves a loopback database only: DATABASE_URL names host %q", host)
		}
	}
	return nil
}

// proofOriginEntries reads DISPATCH_PROOF_ORIGINS: each comma-separated entry as the bare origin
// it is, written scheme://host. A value of nothing but whitespace is unset. An entry that is not a
// bare origin - empty, a scheme other than http or https, no host, a path, a query, a fragment or
// user info - refuses the start, naming the entry by its position and by its value where
// redact.URL prints it, as the DISPATCH_AGENT_SECRETS_URL refusal names its value.
func proofOriginEntries(value string) ([]string, error) {
	if strings.TrimSpace(value) == "" {
		return nil, nil
	}
	entries := strings.Split(value, ",")
	origins := make([]string, 0, len(entries))
	for i, entry := range entries {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			return nil, fmt.Errorf("DISPATCH_PROOF_ORIGINS entry %d of %d is empty", i+1, len(entries))
		}
		parsed, err := url.Parse(entry)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Hostname() == "" ||
			parsed.Path != "" || parsed.User != nil || strings.ContainsAny(entry, "?#") {
			return nil, fmt.Errorf("DISPATCH_PROOF_ORIGINS entry %d of %d is %q (expected an origin: an absolute http(s) URL with no path, query, fragment or user)",
				i+1, len(entries), redact.URL(entry))
		}
		origins = append(origins, parsed.Scheme+"://"+parsed.Host)
	}
	return origins, nil
}

// parseTrustedProxyRanges reads DISPATCH_TRUSTED_PROXY_RANGES: each comma-separated entry,
// trimmed, a range netaddr.TrustedRange takes: a CIDR, IPv4 or IPv6 but no IPv4-mapped IPv6 prefix,
// which no peer's address is ever inside, written as the network it names (10.129.0.0/23, not
// 10.129.0.5/23, so the setting trusts what it says), with a prefix longer than /0, since
// 0.0.0.0/0 or ::/0 would trust every peer's X-Forwarded-For and let any caller pick the address
// it is logged and rate limited by. A value of nothing but whitespace is unset. It refuses an
// empty entry and any other, naming the entry by its position; nil for none.
func parseTrustedProxyRanges(value string) ([]netip.Prefix, error) {
	if strings.TrimSpace(value) == "" {
		return nil, nil
	}
	entries := strings.Split(value, ",")
	ranges := make([]netip.Prefix, len(entries))
	for index, entry := range entries {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			return nil, fmt.Errorf("DISPATCH_TRUSTED_PROXY_RANGES entry %d of %d is empty", index+1, len(entries))
		}
		prefix, err := netaddr.TrustedRange(entry)
		switch {
		case errors.Is(err, netaddr.ErrRangeNotCIDR):
			return nil, fmt.Errorf("DISPATCH_TRUSTED_PROXY_RANGES entry %d of %d must be a CIDR such as 192.0.2.0/24 or 2001:db8::/64", index+1, len(entries))
		case errors.Is(err, netaddr.ErrRangeMapped):
			return nil, fmt.Errorf("DISPATCH_TRUSTED_PROXY_RANGES entry %d of %d is an IPv4-mapped IPv6 prefix, which no peer's address is ever inside, since the server reads each peer's address as the IPv4 address it holds: write it as an IPv4 prefix", index+1, len(entries))
		case errors.Is(err, netaddr.ErrRangeNotNetwork):
			return nil, fmt.Errorf("DISPATCH_TRUSTED_PROXY_RANGES entry %d of %d must be written as the network it names, %s", index+1, len(entries), prefix.Masked())
		case errors.Is(err, netaddr.ErrRangeEveryPeer):
			return nil, fmt.Errorf("DISPATCH_TRUSTED_PROXY_RANGES entry %d of %d trusts every peer's X-Forwarded-For, so any caller would pick the address it is logged and rate limited by: name the proxies' own ranges", index+1, len(entries))
		}
		ranges[index] = prefix
	}
	return ranges, nil
}

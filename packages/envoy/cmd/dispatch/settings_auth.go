package main

var _ = declareSettingGroup(settingGroup{
	Order: 90,
	Settings: []setting{
		{Name: "DISPATCH_SIGNING_KEY", Default: "a key kept in `~/.local/share/dispatch/signing-key`, created on first start", Required: "no",
			Description: "One or more HMAC keys separated by whitespace, which sign session cookies and seal the refresh tokens Dispatch stores: the first signs and seals, and every one verifies a cookie and opens a seal. Every server process takes the same keys, and one whose keys a live server process does not share refuses to start. Dropping the key a cookie or seal was made under signs its person out; to rotate, add the new key second, then move it first, then remove the old key no sooner than 30 days later."},
		{Name: "DISPATCH_INSECURE_COOKIE", Required: "no",
			Description: "Any value drops the `Secure` attribute from Dispatch's cookies, for browsers that reach it over plain http."},
		{Name: "DISPATCH_OIDC_ISSUER", Required: "when `DISPATCH_OIDC_AUDIENCE` is set",
			Description: "OIDC issuer whose projected service-account tokens authenticate as agents."},
		{Name: "DISPATCH_OIDC_AUDIENCE", Required: "when `DISPATCH_OIDC_ISSUER` is set",
			Description: "Audience those service-account tokens must carry."},
		{Name: "DISPATCH_AGENT_SECRETS_URL", Required: "no",
			Description: "Base URL of the secrets broker's API, an absolute http(s) URL with no path; set, the credential-request pages are on. A user name, a password, an `@` after its host, a query or a fragment is refused, naming the setting alone."},
		{Name: "DISPATCH_AGENT_SECRETS_ACCOUNT_TOKEN_FILE", Required: "when `DISPATCH_AGENT_SECRETS_URL` is set",
			Description: "File holding Dispatch's own projected Kubernetes service-account token, which every call to the secrets broker presents; the broker verifies it and reads the caller from `BROKER_API_ACCOUNTS`. In the cluster it is the projected-token volume's path (`/var/run/secrets/…/token`), which the kubelet rewrites in place; the file is read at call time, so a rotation needs no restart, and a local run writes a token into a file of its own and names that."},
		{Name: "DISPATCH_PROOF_ORIGINS", Default: "`DISPATCH_SERVER_URL`'s origin alone", Required: "no",
			Description: "Comma-separated origins Dispatch is reached at beside `DISPATCH_SERVER_URL`, such as the in-cluster address pods and daemons call: a secrets-broker access token's DPoP proof may name any of them, or `DISPATCH_SERVER_URL`'s origin, in its `htu`, and is spent once whichever it names. Each entry is an absolute http(s) URL with no path, query, fragment or user; any other entry refuses startup, naming it, and an entry equal to `DISPATCH_SERVER_URL`'s origin or to another entry is taken once."},
	},
})

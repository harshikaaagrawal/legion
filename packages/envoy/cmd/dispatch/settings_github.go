package main

var _ = declareSettingGroup(settingGroup{
	Order: 80,
	Settings: []setting{
		{Name: "DISPATCH_APP_CLIENT_ID", Required: "no",
			Description: "GitHub App client ID, which names the App in the JWT its private key signs. Set, the App comes from the `DISPATCH_APP_*` variables instead of `~/.local/share/dispatch/app.json`."},
		{Name: "DISPATCH_APP_PEM_B64", Required: "no",
			Description: "GitHub App private key, as a PEM or the base64 of a PEM, which signs every App call: the web app's GitHub reads, the architecture import, webhook redelivery and the CI reconcile pass are off without one."},
		{Name: "DISPATCH_APP_ID", Required: "no",
			Description: "The GitHub App's numeric ID."},
		{Name: "DISPATCH_VERDICT_APP_ID", Required: "no",
			Description: "The verdict App's numeric ID, the App that writes the `legion-verdict` check run: the CI reconcile pass records a `tester` or `architect` check run only from that App and no `legion-verdict` run from any App, and leaves that App's check suites out of the record, as the listener does under `ENVOY_VERDICT_APP_ID`. Give it the listener's value so both programs accept `tester` and `architect` check runs from the same App. A value that is not a positive decimal number refuses startup. Unset or blank, the pass reads `DISPATCH_REVIEWER_APP_ID` in its place; with neither set, it records no verdict check run and leaves out no App's suites by this setting. Set or unset, the pass records only the check suites whose App can hold a head, GitHub Actions' or one naming no App."},
		{Name: "DISPATCH_REVIEWER_APP_ID", Required: "no",
			Description: "The verdict App's numeric ID under its former name, read only while `DISPATCH_VERDICT_APP_ID` is unset or blank. A value that is not a positive decimal number is logged at WARN and kept as it was set, which matches no App."},
		{Name: "DISPATCH_APP_SLUG", Required: "no",
			Description: "The GitHub App's slug."},
		{Name: "DISPATCH_APP_NAME", Required: "no",
			Description: "The GitHub App's display name."},
		{Name: "DISPATCH_GITHUB_API_BASE", Default: "`https://api.github.com`", Required: "no",
			Description: "GitHub API origin the App calls, an absolute http(s) URL with a host (a GitHub Enterprise base keeps its path, such as `/api/v3`); tests point it at a fake. `redeliver-webhooks` reads it too. A user name, a password, an `@` after its host, a query or a fragment is refused, naming the setting alone; any other value that is no absolute http(s) URL with a host is refused too, printed only as the URL rule prints a URL."},
	},
})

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
		{Name: "DISPATCH_CANCEL_APP_CLIENT_ID", Required: "when `DISPATCH_MERGE_GROUP_CANCELS` or another `DISPATCH_CANCEL_APP_*` setting is set",
			Description: "Client ID of the merge-group cancel's own GitHub App, a second App apart from the `DISPATCH_APP_*` one, which names it in the JWT its private key signs. Only the merge-group cancel calls GitHub as this App, each time with a token of one repository: Actions read and Contents read to read, Actions write alone to force-cancel. Set with some and not all of the three `DISPATCH_CANCEL_APP_*` settings, it refuses startup naming those left unset."},
		{Name: "DISPATCH_CANCEL_APP_ID", Required: "when `DISPATCH_MERGE_GROUP_CANCELS` or another `DISPATCH_CANCEL_APP_*` setting is set",
			Description: "The cancel App's numeric ID, a positive decimal number: the GitHub rate limits every process shares hold that App's own calls under `app:<ID>`, apart from the `DISPATCH_APP_*` App's. Any other value refuses startup."},
		{Name: "DISPATCH_CANCEL_APP_PEM_B64", Required: "when `DISPATCH_MERGE_GROUP_CANCELS` or another `DISPATCH_CANCEL_APP_*` setting is set",
			Description: "The cancel App's private key, as a PEM or the base64 of a PEM, read as `DISPATCH_APP_PEM_B64` is: a key that does not parse refuses startup, naming the variable and never the key. With `DISPATCH_DEV_SIGNIN=1` it must be a throwaway, and `DISPATCH_GITHUB_API_BASE` must name a loopback host."},
		{Name: "DISPATCH_GITHUB_API_BASE", Default: "`https://api.github.com`", Required: "no",
			Description: "GitHub API origin the App calls, an absolute http(s) URL with a host (a GitHub Enterprise base keeps its path, such as `/api/v3`); tests point it at a fake. `redeliver-webhooks` reads it too. A user name, a password, an `@` after its host, a query or a fragment is refused, naming the setting alone; any other value that is no absolute http(s) URL with a host is refused too, printed only as the URL rule prints a URL."},
	},
})

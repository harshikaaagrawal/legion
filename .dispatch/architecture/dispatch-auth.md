---
title: Dispatch sign-in
parent: dispatch-identity
depends_on: [dispatch-api, dispatch-architecture, dispatch-text]
paths: [packages/envoy/internal/dispatch/auth]
---
Browser session cookies, the sign-in callback's parsing and the people store's interface (`auth`), the GitHub App installation client that posts reviews and comments as Legion's bot identities and mints the installation token the web app's GitHub reads use (`githubapp`), and the read-through GitHub proxy the web app calls, which forwards a pull request, an issue, a commit's check runs or its workflow runs as the App installation and keeps each answer briefly for every reader (`githubapi`). People sign in with Google through the shared sign-in pool: the authorization code flow is `internal/oidc` (`envoy-listener`) and the membership check that names a person by email is `identity` (`dispatch-model`). `githubapp` imports `auth` for the App's credentials, and `githubapi` imports `githubapp`, the API's JSON writer (`api`) and the access log (`accesslog`), so the three travel together as one identity concern. `githubapp` also calls the architecture notes package (`internal/dispatch/architecture/notes`, `dispatch-architecture`): its `Dir` lists only the entries of a notes directory that `notes.IsNote` keeps, and its `DirFiles` holds each note to the 1 MiB bound with `notes.CheckSize`.

Dispatch's ordinary installation token requests only the permissions in `readPermissions` that its installation grants, narrowed to read.
With `DISPATCH_CLOSE_PULL_REQUESTS=on`, only the delivery reconcile's close step mints a separate installation token to comment on and close a stale pull request.
It reads the installation's grant first and verifies that the minted token covers one repository and grants only `pull_requests: write` and GitHub's implicit `metadata: read`.
The close token stays out of the ordinary read-token cache.

`githubreads` is the record of each GitHub read Dispatch makes under a lease, which `GET /healthz` names as `github`: the attempt one leased pass carries on its context, the failures noted on it, and each process's copy of the recorded attempts. `githubapp` imports it, because its `send`, the one function that sends anything to GitHub, marks each request on the attempt the request's context carries and notes the answers no caller takes as data. A pass's one `githubreads.Begin` names its read, which is both the read its attempt is recorded under and the caller kind its calls to GitHub are counted under (`githubrate.WithCaller`). `githubreads` imports only the standard library, `text` (`dispatch-text`), which makes a cause storable, and `githubrate`, which holds the standard library only, so that `githubapp` can import it.

A `githubapp` client built with `WithRateCounter` counts its calls to GitHub on a `githubrate.Counter` (`packages/envoy/githubrate`, outside `internal/` so the daemon reads the same package): its requests go through the counter's transport, and each installation token it mints is registered with its installation, so the calls made with that token count under that installation and the caller kind their context carries. Dispatch's two clients that call with installation tokens count on one Counter, which the rate reading in `cmd/dispatch` reports: the API's, which the architecture importer and the delivery intakes and reconcile share, and the CI reconcile's. The webhook redelivery sweep's client calls with the App's JWT alone, which GitHub charges to no installation, and counts on none.

Every `githubapp` client's requests also go through the request observer's transport, outside the counter's.
A context that carries an observer (`WithRequestObserver`) is told of each HTTP attempt sent under it, redirects and retries included, by method, path template, installation and status, `0` for an attempt with no answer.
The merge window's reconcile counts its requests this way (`dispatch-delivery`).
A context with no observer sends as before.

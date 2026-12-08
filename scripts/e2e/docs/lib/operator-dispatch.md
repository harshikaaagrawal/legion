# lib/operator-dispatch.sh

The operator's Dispatch, for a script run from the operator's shell.
`packages/pi-envoy/scripts/smoke-btw.sh` reads the Dispatch it asks as an agent through it.

```sh
. "$root/scripts/e2e/lib/operator-dispatch.sh"     # sourced, never run
operator_dispatch     # sets operator_dispatch_file, _url, _token and _notice
```

`operator_dispatch` runs `bun scripts/e2e/lib/operator-dispatch.ts <bearer file>`, which resolves Dispatch with `@legion/envoy-client` as every command does, so no script keeps its own copy of the which-file or the same-server rule:
the envoy.json `envoyConfigPath("command")` chooses (`ENVOY_CONFIG_FILE`, which the operator's own session sets, then a named omp profile's `PI_CODING_AGENT_DIR`, and `CLAUDE_CONFIG_DIR` only under `CLAUDE_CODE_CHILD_SESSION=1` (a Claude Code shell), then `${XDG_CONFIG_HOME:-~/.config}/legion/envoy.json`), the working directory's `.envoy/envoy.json`, and `dispatchSettings` over the environment as it is at the call (`DISPATCH_URL`, `DISPATCH_TOKEN_FILE`, `DISPATCH_TOKEN`;
a file's `dispatch.token` goes only with the server written beside it, and a `!` token runs).
With Dispatch on it sets the envoy.json's path, the URL and the bearer;
when nothing configures Dispatch or a file turns it off, the URL and bearer are empty and `operator_dispatch_notice` says why.
A relative path the rule would use, a file that cannot be read, or a URL or token that does not resolve fails the call through the caller's `fail`, naming it and never the token.
A checkout's `.opencode/envoy.json`, which is not read, is named on stderr with its rename while the working directory has no `.envoy/envoy.json`.
The TypeScript entry never prints the bearer, so an agent that runs it directly puts none in its transcript:
it prints `{"file","url"}` and writes the bearer to `<bearer file>`, which it creates owner-only (0600) and never over a file already there, and `operator_dispatch` passes a path in a private directory it makes with `mktemp -d`, reads the bearer from there and removes the directory.
The bearer then stays in the caller's unexported variable, so it reaches no argv and no process's environment.
The entry imports the checkout's `packages/envoy-client`, so the checkout's dependencies must be installed (`bun install`).

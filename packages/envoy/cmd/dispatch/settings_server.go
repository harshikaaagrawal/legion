package main

var _ = declareSettingGroup(settingGroup{
	Order: 30,
	Settings: []setting{
		{Name: "DISPATCH_LISTEN_HOST", Default: "every interface", Required: "no",
			Description: "Host the server binds; an IPv6 host may be written with or without brackets. With `DISPATCH_LISTEN_FD` set the server binds nothing, and a set host must be the IP address of the socket that names; an empty one is unset."},
		{Name: "DISPATCH_PORT", Default: "`" + defaultListenPort + "`", Required: "no",
			Description: "Port the server binds. With `DISPATCH_LISTEN_FD` set the server binds nothing, and a set port must be the port of the socket that names; an empty one is unset."},
		{Name: "DISPATCH_LISTEN_FD", Required: "no",
			Description: "An inherited listening TCP socket (descriptor number) the server serves on instead of binding; for test harnesses that hold the port. `DISPATCH_PORT` and `DISPATCH_LISTEN_HOST`, when set and not empty, must name the socket's address; `DISPATCH_SERVER_URL` is not derived from it. A descriptor that is not a listening TCP socket refuses startup, and the server binds nothing in its place."},
		{Name: "DISPATCH_PPROF_PORT", Required: "no",
			Description: "Port on `127.0.0.1` the Go profiler (`net/http/pprof`, under `/debug/pprof/`) and the process's `expvar` variables (`/debug/vars`, the document rooms' figures as `dispatch_rooms`) listen on, reachable only from inside the pod or through `kubectl port-forward`; unset or empty, nothing listens. `0` listens on a port the kernel chooses, which the `dispatch: pprof listening` line names; for test harnesses. Any other value that is not a port 1-65535 refuses startup."},
		{Name: "DISPATCH_MAX_LIVE_ROOMS", Default: "`1000`", Required: "no",
			Description: "Most document rooms the server holds in memory at once; a document socket that would open one more is refused (503) until a room goes. A positive integer."},
		{Name: "DISPATCH_MAX_DOC_CONNECTIONS", Default: "`1000`", Required: "no",
			Description: "Most browser connections to document rooms the server holds at once; one more document socket is refused (503) until one leaves. A positive integer."},
		{Name: "XDG_CONFIG_HOME", Default: "`~/.config`", Required: "no",
			Description: "Directory whose `legion/envoy.json` is the user `envoy.json`, which `DISPATCH_SERVER_URL` and `NATS_URLS` fall back to; set but empty, it is `~/.config` too, and a path that is not absolute refuses startup."},
		{Name: "DISPATCH_SERVER_URL", Default: "`dispatch.serverUrl` from `envoy.json`", Required: "no",
			Description: "The origin people open in a browser, and, where the `DISPATCH_SIGNIN_*` settings configure browser sign-in, the sign-in callback origin (`<origin>/auth/callback`): an absolute http(s) URL with no path. Set, it overrides `envoy.json`; set but empty, it refuses startup."},
		{Name: "DISPATCH_SERVED_ORIGINS", Required: "no",
			Description: "The other addresses Dispatch serves beside `DISPATCH_SERVER_URL`, which stays the canonical one: comma-separated origins, each an absolute `http` or `https` URL with no path, user, query or fragment, written as a browser writes an origin (a lowercase scheme and host, no default port); an entry refused is named by its position. A dashboard URL of one is read as a reference, wherever the server reads a Dispatch link; `rebuild-refs`, `backfill-block-ids` and `backfill-anchor-blocks` read it too. Refused when two addresses share a host name at any port, `DISPATCH_SERVER_URL`'s included (the names compared without case or a trailing dot), and with `DISPATCH_DEV_SIGNIN=1`."},
		{Name: "DISPATCH_FORMER_ORIGINS", Required: "no",
			Description: "Addresses Dispatch served before and serves no more: comma-separated origins, written as `DISPATCH_SERVED_ORIGINS` writes them; an entry refused is named by its position. A dashboard URL of one is read as a reference, wherever the server reads a Dispatch link, so a link written there keeps its target; `rebuild-refs`, `backfill-block-ids` and `backfill-anchor-blocks` read it too. Refused when one shares the host name, at any port, of `DISPATCH_SERVER_URL`, of a served address, of another former address or of a `DISPATCH_PROOF_ORIGINS` entry, and with `DISPATCH_DEV_SIGNIN=1`."},
		{Name: "DISPATCH_TRUSTED_PROXY_RANGES", Required: "no",
			Description: "The proxies whose `X-Forwarded-For` Dispatch trusts: comma-separated CIDRs, IPv4 or IPv6, each written as the network it names and none `/0`; unset, nothing is trusted. `auth.ForwardedAddress` reads it: the caller address every request is logged and keyed by, the request line's `address`, the previous-shared-token line's and the broker token check's per-address bucket. From a peer in them it is the entry second to last of the one `X-Forwarded-For` line, the client a proxy such as Google's internal Application Load Balancer appends before its forwarding rule's address (https://docs.cloud.google.com/load-balancing/docs/l7-internal), and for an IPv6 client its /64, never an entry to its left, which the caller wrote; a request from such a peer carrying other than one line, a line of fewer than two entries or a second-to-last entry that is no IP address is `400 FORWARDED_FOR_INVALID` before any credential is read, and its request line names the connection's own address. Any other peer keeps the rightmost entry, or the connection's own address when the header names none. An entry that is empty, no CIDR, an IPv4-mapped IPv6 prefix (which no peer is ever inside, since a peer's address is read as the IPv4 address it holds), not written as its network or `/0` refuses startup, named by its position."},
	},
})

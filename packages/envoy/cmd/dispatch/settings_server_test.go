package main

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/routes"
)

var _ = declareSettingReaderCases(map[string]func(t *testing.T){
	"DISPATCH_LISTEN_HOST": func(t *testing.T) {
		if boot := resolveWith(t, map[string]string{"DISPATCH_LISTEN_HOST": "[::1]"}); boot.ListenAddr != "[::1]:8766" {
			t.Errorf("ListenAddr = %q", boot.ListenAddr)
		}
		if boot := resolveWith(t, nil); boot.ListenAddr != ":8766" {
			t.Errorf("unset: ListenAddr = %q, want every interface", boot.ListenAddr)
		}
	},
	"DISPATCH_PORT": func(t *testing.T) {
		if boot := resolveWith(t, map[string]string{"DISPATCH_PORT": "9123"}); boot.ListenAddr != ":9123" {
			t.Errorf("ListenAddr = %q", boot.ListenAddr)
		}
		refusedWith(t, map[string]string{"DISPATCH_PORT": "0"}, "DISPATCH_PORT")
	},
	"DISPATCH_LISTEN_FD": func(t *testing.T) {
		descriptor, address := listeningFD(t, "tcp4", "127.0.0.1:0")
		port := strconv.Itoa(address.Port)
		// Unset, the server binds the address the other two settings build.
		if boot := resolveWith(t, nil); boot.ListenSocket != nil {
			t.Errorf("unset: ListenSocket = %v, want none", boot.ListenSocket)
		}
		// Set, the server serves on the socket at its own address, with neither other setting
		// set, with both naming that address, or with both empty, which is unset: an empty
		// DISPATCH_LISTEN_HOST does not ask for every interface of a socket on one address.
		for _, overrides := range []map[string]string{
			{"DISPATCH_LISTEN_FD": descriptor},
			{"DISPATCH_LISTEN_FD": descriptor, "DISPATCH_LISTEN_HOST": "127.0.0.1", "DISPATCH_PORT": port},
			{"DISPATCH_LISTEN_FD": descriptor, "DISPATCH_LISTEN_HOST": " [127.0.0.1] ", "DISPATCH_PORT": " " + port + " "},
			{"DISPATCH_LISTEN_FD": descriptor, "DISPATCH_LISTEN_HOST": "", "DISPATCH_PORT": ""},
			{"DISPATCH_LISTEN_FD": descriptor, "DISPATCH_LISTEN_HOST": " ", "DISPATCH_PORT": " "},
		} {
			boot := resolveWith(t, overrides)
			if boot.ListenSocket == nil || boot.ListenAddr != address.String() || boot.ListenSocket.Addr().String() != address.String() {
				t.Errorf("%v: ListenAddr = %q, ListenSocket = %v; want the socket on %s", overrides, boot.ListenAddr, boot.ListenSocket, address)
			}
		}
		// A setting that names another address than the socket's is refused, naming the
		// setting and the socket; so is port 0, which never names a socket's port.
		otherPort := strconv.Itoa(address.Port%65535 + 1)
		for name, value := range map[string]string{
			"DISPATCH_PORT":        otherPort,
			"DISPATCH_LISTEN_HOST": "127.0.0.2",
		} {
			_, err := resolveBootConfig(bootEnvironment(map[string]string{"DISPATCH_LISTEN_FD": descriptor, name: value}))
			if err == nil || !strings.Contains(err.Error(), name+"="+value) || !strings.Contains(err.Error(), "DISPATCH_LISTEN_FD="+descriptor) {
				t.Errorf("%s=%s with the socket on %s: err = %v, want a refusal naming both", name, value, address, err)
			}
		}
		refusedWith(t, map[string]string{"DISPATCH_LISTEN_FD": descriptor, "DISPATCH_PORT": "0"}, "DISPATCH_PORT=0")
		// A descriptor that is not a listening socket is refused, and nothing is bound in its
		// place.
		notASocket, err := os.Open(os.DevNull)
		if err != nil {
			t.Fatal(err)
		}
		defer notASocket.Close()
		refusedWith(t, map[string]string{"DISPATCH_LISTEN_FD": strconv.Itoa(int(notASocket.Fd()))}, "DISPATCH_LISTEN_FD")
	},
	"DISPATCH_PPROF_PORT": func(t *testing.T) {
		if boot := resolveWith(t, map[string]string{"DISPATCH_PPROF_PORT": "6060"}); boot.PprofAddr != "127.0.0.1:6060" {
			t.Errorf("PprofAddr = %q, want 127.0.0.1:6060", boot.PprofAddr)
		}
		if boot := resolveWith(t, nil); boot.PprofAddr != "" {
			t.Errorf("unset: PprofAddr = %q, want none", boot.PprofAddr)
		}
		if boot := resolveWith(t, map[string]string{"DISPATCH_PPROF_PORT": "0"}); boot.PprofAddr != "127.0.0.1:0" {
			t.Errorf("0: PprofAddr = %q, want 127.0.0.1:0, a port the kernel chooses", boot.PprofAddr)
		}
		refusedWith(t, map[string]string{"DISPATCH_PPROF_PORT": "65536"}, "DISPATCH_PPROF_PORT")
	},
	"DISPATCH_MAX_LIVE_ROOMS": func(t *testing.T) {
		documentCapReachesTheService(t, "DISPATCH_MAX_LIVE_ROOMS", func(rooms, _ int) int { return rooms })
	},
	"DISPATCH_MAX_DOC_CONNECTIONS": func(t *testing.T) {
		documentCapReachesTheService(t, "DISPATCH_MAX_DOC_CONNECTIONS", func(_, connections int) int { return connections })
	},
	"DISPATCH_SERVER_URL": func(t *testing.T) {
		if cfg, err := envoyJSON(t, map[string]string{"DISPATCH_SERVER_URL": "https://from-the-table.example"}); err != nil || cfg.Dispatch.ServerURL != "https://from-the-table.example" {
			t.Errorf("set: %+v, %v; want the variable over envoy.json", cfg, err)
		}
		if cfg, err := envoyJSON(t, nil); err != nil || cfg.Dispatch.ServerURL != "https://from-envoy-json.example" {
			t.Errorf("unset: %+v, %v; want envoy.json's", cfg, err)
		}
		if _, err := envoyJSON(t, map[string]string{"DISPATCH_SERVER_URL": ""}); err == nil || !strings.Contains(err.Error(), "DISPATCH_SERVER_URL") {
			t.Errorf("set but empty: err = %v, want a refusal naming DISPATCH_SERVER_URL", err)
		}
	},
	"DISPATCH_SERVED_ORIGINS": servedOriginsReachTheirReaders,
	"DISPATCH_FORMER_ORIGINS": formerOriginsReachTheirReaders,
	// Boot parses each entry, trimmed, as a CIDR, and the router is handed them as boot parsed
	// them, under which it resolves every request's caller address
	// (TestAConfiguredPeerIsReadSecondFromTheRight drives that end to end, and
	// TestTheTrustedProxyRangesSettingRefusals each refusal).
	"DISPATCH_TRUSTED_PROXY_RANGES": func(t *testing.T) {
		boot := resolveWith(t, map[string]string{"DISPATCH_TRUSTED_PROXY_RANGES": " 192.0.2.0/24 , 2001:db8:100::/48 "})
		const want = "[192.0.2.0/24 2001:db8:100::/48]"
		if got := fmt.Sprint(boot.TrustedProxyRanges); got != want {
			t.Errorf("TrustedProxyRanges = %s, want %s", got, want)
		}
		if got := fmt.Sprint(appContextOptions(boot, routes.AppContextOptions{}).TrustedProxyRanges); got != want {
			t.Errorf("appContextOptions hands the router TrustedProxyRanges %s, want %s", got, want)
		}
		if unset := resolveWith(t, map[string]string{"DISPATCH_TRUSTED_PROXY_RANGES": " "}); unset.TrustedProxyRanges != nil {
			t.Errorf("a value of whitespace: TrustedProxyRanges = %s, want none", unset.TrustedProxyRanges)
		}
		refusedWith(t, map[string]string{"DISPATCH_TRUSTED_PROXY_RANGES": "192.0.2.0/24,example.com"}, "DISPATCH_TRUSTED_PROXY_RANGES entry 2 of 2 must be a CIDR")
	},
	"XDG_CONFIG_HOME": func(t *testing.T) {
		configHome := filepath.Dir(filepath.Dir(writeFile(t, filepath.Join("legion", "envoy.json"),
			`{"envoy": {"natsUrls": ["nats://from-config-home:4222"]}, "dispatch": {"serverUrl": "https://from-config-home.example"}}`)))
		if cfg, err := envoyJSON(t, map[string]string{"XDG_CONFIG_HOME": configHome}); err != nil || cfg.Dispatch.ServerURL != "https://from-config-home.example" || !slices.Equal(cfg.Envoy.NatsURLs, []string{"nats://from-config-home:4222"}) {
			t.Errorf("set: %+v, %v; want %s/legion/envoy.json's", cfg, err, configHome)
		}
		for name, values := range map[string]map[string]string{"unset": nil, "set but empty": {"XDG_CONFIG_HOME": ""}} {
			if cfg, err := envoyJSON(t, values); err != nil || cfg.Dispatch.ServerURL != "https://from-envoy-json.example" {
				t.Errorf("%s: %+v, %v; want ~/.config/legion/envoy.json's", name, cfg, err)
			}
		}
		if _, err := envoyJSON(t, map[string]string{"XDG_CONFIG_HOME": "relative"}); err == nil || err.Error() != `XDG_CONFIG_HOME is "relative", which is not an absolute path` {
			t.Errorf("relative: err = %v, want a refusal naming XDG_CONFIG_HOME and its value", err)
		}
	},
})

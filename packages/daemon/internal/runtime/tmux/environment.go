package tmux

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/sjawhar/legion/daemon/internal/leakguard"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/runtime/workerbin"
)

// paneEnvAllowList is every variable a pane process reads from the daemon's own environment: Oh My
// Pi and its plugins (HOME, the XDG base directories, OMP_PROFILE/PI_PROFILE,
// SECRETSD_SOCK for the secretsd OMP extension), jj/git/gh, mise and the `mise x` every pane runs,
// tmux itself (TMUX_TMPDIR, SHELL), locale and proxy policy. Nothing else the daemon was started
// with reaches the private server or a pane — not its provider keys (those reach OMP alone, as
// daemon-held files: readProviderKeyNames), not the secret store's config or age identity, not an
// operator's TMUX or SSH agent, not a LEGION_* value inherited from an outer pane. A name joins
// this list with the process that reads it named above, never as a prefix or a wildcard.
var paneEnvAllowList = []string{
	// identity, locale, terminal
	"HOME", "USER", "LOGNAME", "SHELL", "TERM", "TZ", "LANG", "LANGUAGE",
	"LC_ADDRESS", "LC_ALL", "LC_COLLATE", "LC_CTYPE", "LC_IDENTIFICATION", "LC_MEASUREMENT",
	"LC_MESSAGES", "LC_MONETARY", "LC_NAME", "LC_NUMERIC", "LC_PAPER", "LC_TELEPHONE", "LC_TIME",
	// directories
	"TMPDIR", "TMUX_TMPDIR", "XDG_CACHE_HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME",
	"XDG_RUNTIME_DIR", "XDG_STATE_HOME",
	// OMP profile selection
	"OMP_PROFILE", "PI_PROFILE",
	// mise's tool store
	"MISE_CACHE_DIR", "MISE_CONFIG_DIR", "MISE_DATA_DIR", "MISE_STATE_DIR",
	// the secretsd socket override
	"SECRETSD_SOCK",
	// outbound network policy
	"HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "no_proxy",
	"SSL_CERT_DIR", "SSL_CERT_FILE", "NODE_EXTRA_CA_CERTS",
	// the PATH panes run under
	"PATH",
}

// xdgHome is the home the four XDG base directories of every pane live under: the daemon's own,
// never the operator's (LEGION-206 P1 — a pane that read the operator's XDG_CONFIG_HOME would run
// with their jj, gh, and mise configuration).
func xdgHome(stateDir string) string { return filepath.Join(stateDir, "home") }

// resolveLeakCheck is the shared public leak check of the machine this daemon runs on, found the
// way the check itself says to find it and in the daemon's own environment (Options.Environ, the
// `os.Environ()` form this process was started with): PUBLIC_LEAK_CHECK, then
// public-leak-check.sh on PATH, then the pointer file under the configuration home. It is the
// guard's own resolution (leakguard's Resolve) rather than a second copy of those three places,
// and it is given the daemon's environment through the one seam the guard has for a caller that
// holds its own (leakguard.Options.Env).
//
// The daemon resolves it because a pane cannot: PUBLIC_LEAK_CHECK is no allow-listed name
// (paneEnvAllowList), a pane's XDG_CONFIG_HOME is the daemon's own rather than the operator's
// (xdgHome, deliberately), and the check's installer puts its files on no PATH a pane has — so
// all three places are closed in a pane, and a pane told nothing would resolve no check at all.
// A launch resolves again rather than reading an answer taken at boot: the check is installed,
// moved and republished on an operator's machine while the daemon runs, and the pane is told
// where it is now.
//
// A machine that carries none answers an error, which is no launch failure (the launch says what
// the pane is then told). Legion installs none there: the pinned install is a pod's, which the
// pod's launcher makes from the check the daemon reads at the worker image's pin and pushes to
// it. So the cure is the check's own installer, on the machine the daemon runs on.
func resolveLeakCheck(environ []string) (string, error) {
	return leakguard.New(leakguard.Options{Env: environ}).Resolve()
}

// readProviderKeyNames is the key names in the provider-env directory, which the runtime reads once
// at construction — boot, before any pane. Every entry must be a file named for an environment
// variable that no pane already carries: the shim refuses to start over a name its environment
// holds, and skips without a word a name whose NAME_FILE pointer it holds
// (internal/shim/config.go:59-98), so either would open panes whose OMP lacks the key. A composed
// name (composed) is carried by every pane as surely as a runtime-owned one — panePairs sets it
// whatever the operator wrote — so a provider key of that name is refused here as well, at boot,
// rather than at each pane's shim. A name only a pod's launcher sets (launcherOwned) is refused
// too: the shim would export it into the agent's environment, where the pane's guard reads it.
// It also refuses, with runtime.PaneVariableRefusal's reason, every name that function refuses
// with no value, since the shim exports a provider key into the agent's environment, where it acts
// as the pane variable of that name; the shim of a pane told such a name itself would also refuse
// to start over the key.
func readProviderKeyNames(dir string, dispatchConfigured bool) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("tmux runtime: read the provider-env directory: %w", err)
	}
	carried := map[string]bool{}
	for _, name := range paneEnvAllowList {
		carried[name] = true
	}
	owned := func(name string) bool {
		if composed[name] {
			return true
		}
		return runtimeOwned[name] && (dispatchConfigured || (name != "DISPATCH_URL" && name != "DISPATCH_TOKEN_FILE"))
	}
	var names []string
	for _, entry := range entries {
		name := entry.Name()
		why := runtime.PaneVariableRefusal(name, "")
		switch {
		case !entry.Type().IsRegular() || !runtime.IsEnvName(name):
			return nil, fmt.Errorf("tmux runtime: provider-env entry %q is not named for an environment variable", name)
		case carried[name] || owned(name):
			return nil, fmt.Errorf("tmux runtime: provider key %s is a variable every pane already carries", name)
		case launcherOwned[name]:
			return nil, fmt.Errorf("tmux runtime: provider key %s is one only a pod's launcher sets, which no pane is told", name)
		case why != "":
			return nil, fmt.Errorf("tmux runtime: provider key %s: %s", name, why)
		case owned(name + "_FILE"):
			return nil, fmt.Errorf("tmux runtime: provider key %s would not reach OMP: every pane carries %s_FILE", name, name)
		}
		names = append(names, name)
	}
	return names, nil
}

// checkPaneEnv refuses an operator's pane variable (Options.PaneEnv, `runtime.tmux.pane_env`) that
// would change what a pane is told by anything but the operator: a name the runtime sets on a tree
// or controller pane itself, PATH, which the runtime composes, a name only a pod's launcher sets
// (launcherOwned), the git identity each launch sets for
// its role (runtime.GitIdentity.Env), a credential-shaped name, since a secret reaches a pane as a
// file and never as a value on tmux's command line, every variable runtime.PaneVariableRefusal
// refuses, and a provider key or its pointer, which the shim would then refuse to start over or
// skip (internal/shim/config.go). It reads runtimeOwned and controllerOwned and not the composed
// names (composed), which the operator may set because the runtime writes this launch's share into
// the value the operator wrote rather than over it. The loader refuses what it can see without the
// runtime (config.readPaneEnv); this refuses that again and the rest, at boot, before any pane
// opens. A refusal names the variable and why, never its value.
func checkPaneEnv(env map[string]string, providerKeys []string) error {
	identity := runtime.GitIdentity{}.Env()
	for _, name := range slices.Sorted(maps.Keys(env)) {
		_, isIdentity := identity[name]
		why := runtime.PaneVariableRefusal(name, env[name])
		switch {
		case !runtime.IsEnvName(name):
			return fmt.Errorf("tmux runtime: pane variable %q is not an environment variable name", name)
		case name == "PATH" || runtimeOwned[name] || controllerOwned[name]:
			return fmt.Errorf("tmux runtime: pane variable %s is one the runtime sets on every pane itself", name)
		case launcherOwned[name]:
			return fmt.Errorf("tmux runtime: pane variable %s is one only a pod's launcher sets, which no pane is told", name)
		case isIdentity:
			return fmt.Errorf("tmux runtime: pane variable %s is part of the git identity each launch sets for its role", name)
		case runtime.HoldsSecretValue(name):
			return fmt.Errorf("tmux runtime: pane variable %s is credential-shaped: a secret reaches a pane as a file (provider_keys), never as a value", name)
		case why != "":
			return fmt.Errorf("tmux runtime: pane variable %s: %s", name, why)
		}
		for _, key := range providerKeys {
			if name == key || name == key+"_FILE" {
				return fmt.Errorf("tmux runtime: pane variable %s would keep provider key %s from OMP: the shim refuses a key its environment already carries, and skips one whose pointer it carries", name, key)
			}
		}
	}
	return nil
}

// xdgDirectories are the four XDG base directories under the daemon's home, in the order the
// panes' -e pairs carry them, at the standard offsets from a home directory.
func xdgDirectories(stateDir string) [][2]string {
	home := xdgHome(stateDir)
	return [][2]string{
		{"XDG_CONFIG_HOME", filepath.Join(home, ".config")},
		{"XDG_CACHE_HOME", filepath.Join(home, ".cache")},
		{"XDG_DATA_HOME", filepath.Join(home, ".local", "share")},
		{"XDG_STATE_HOME", filepath.Join(home, ".local", "state")},
	}
}

// PaneEnvironment is the environment the daemon's private tmux server is forked under, every tmux
// command runs with, and every pane therefore inherits beneath its -e pairs: the allow-listed
// names read from environ (the daemon's own, `os.Environ()` form), less any credential-shaped
// name, with the four XDG base directories moved under `<state_dir>/home`
// (environment.ts:270-294). A boot probe that must see what a pane sees runs under it too.
func PaneEnvironment(environ []string, stateDir string) map[string]string {
	allowed := make(map[string]bool, len(paneEnvAllowList))
	for _, name := range paneEnvAllowList {
		allowed[name] = true
	}
	env := map[string]string{}
	for _, entry := range environ {
		name, value, ok := strings.Cut(entry, "=")
		if !ok || !allowed[name] || runtime.IsSecretLikeName(name) {
			continue
		}
		env[name] = value
	}
	env["PATH"] = workerbin.Path(env["PATH"], stateDir)
	for _, dir := range xdgDirectories(stateDir) {
		env[dir[0]] = dir[1]
	}
	return env
}

// shellEscaped is the set of characters tmux's `-s` output escapes inside a value with a backslash
// (tmux 3.7c, cmd-show-environment.c): dollar, backtick, double quote, backslash.
func shellEscaped(c byte) bool { return c == '$' || c == '`' || c == '"' || c == '\\' }

// parseShellEnvironment reads `show-environment -s` output — the whole text, never line by line —
// into the names of the table's entries (tmux.ts:62-120). tmux prints each entry as
// `NAME="value"; export NAME;` and a newline, escaping each dollar, backtick, double quote, and
// backslash inside the value with a backslash; a value's own newlines are left in place for a
// UTF-8 client and printed as `_` for any other. A variable unset for new panes prints as
// `unset NAME;` — a marker that reaches no pane, so not a name here. A name is everything up to
// the first `=`: tmux refuses `=` in a name, but a space, `"`, or `;` in one is fine.
//
// Marker or entry is decided by structure, never by the `unset ` prefix alone: a line is a marker
// only when it is exactly `unset <NAME>;` and a newline and holds no `=`, so an entry named
// `unset X` is the entry it is and a marker missing its `;` swallows nothing. The value closes at
// the first unescaped `"`, and the entry only on the exact `"; export <the same NAME>;` — so a
// multi-line value's continuation line, whatever it holds (`HOME;=x`, `key = value`, a PEM's
// `=`-padded last line, even the escaped text `"; export X;`), is never read as a name. Anything
// else is a refusal naming the table and the byte offset, never the text there, which is a value.
func parseShellEnvironment(dump string, table envTable) ([]string, error) {
	names := []string{}
	fail := func(offset int, what string) ([]string, error) {
		return nil, fmt.Errorf("tmux show-environment -s (%s): %s at byte %d, cannot read the table", table, what, offset)
	}
	i := 0
	for i < len(dump) {
		lineEnd := strings.IndexByte(dump[i:], '\n')
		line := dump[i:]
		if lineEnd >= 0 {
			lineEnd += i
			line = dump[i:lineEnd]
		}
		if strings.HasPrefix(line, "unset ") && !strings.Contains(line, "=") {
			// No `=` on the line, so it cannot open an entry: it is a marker or nothing.
			if lineEnd < 0 || !strings.HasSuffix(line, ";") || line == "unset ;" {
				return fail(i, "malformed unset marker")
			}
			i = lineEnd + 1
			continue
		}
		eq := strings.IndexByte(dump[i:], '=')
		if eq >= 0 {
			eq += i
		}
		if eq < 0 || eq == i || (lineEnd >= 0 && lineEnd < eq) {
			return fail(i, "expected NAME=")
		}
		name := dump[i:eq]
		if eq+1 >= len(dump) || dump[eq+1] != '"' {
			return fail(eq+1, "expected `\"` after NAME=")
		}
		j := eq + 2
		for {
			if j >= len(dump) {
				return fail(j, "unterminated value")
			}
			if dump[j] == '\\' {
				if j+1 >= len(dump) || !shellEscaped(dump[j+1]) {
					return fail(j, "unknown escape in value")
				}
				j += 2
				continue
			}
			if dump[j] == '"' {
				break
			}
			j++
		}
		trailer := "\"; export " + name + ";\n"
		if !strings.HasPrefix(dump[j:], trailer) {
			return fail(j, "expected `\"; export NAME;` closing the entry")
		}
		names = append(names, name)
		i = j + len(trailer)
	}
	return names, nil
}

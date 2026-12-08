package leakguard

import (
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/cipheraddr"
	"github.com/sjawhar/legion/daemon/internal/fixtureenv"
	"github.com/sjawhar/legion/daemon/internal/fixturegit"
	"github.com/sjawhar/legion/daemon/internal/ghconfig"
	"github.com/sjawhar/legion/daemon/internal/leakguard/leakguardtest"
	"github.com/sjawhar/legion/daemon/internal/redact"
	"github.com/sjawhar/legion/daemon/internal/workspace"
)

const (
	heldMain    = "refs/heads/main"
	heldLine    = "the runner answers at " + leakguardtest.RulesHost + "\n"
	heldReport  = "notes.md: " + leakguardtest.RulesHostClass
	heldReadWhy = "the destination's refs could not be read"
)

// A commit a rehearsal holds is still one the real push publishes. A push to origin/rehearsal,
// or to origin with its push URL temporarily pointed at a rehearsal bare, files a tracking ref
// under refs/remotes/origin/. The destination holds only the commit before it, so the real push
// reads the commit and is refused. A push to the rehearsal itself reads none of what it holds.
func TestACommitARehearsalHoldsIsReadAtThePushToTheDestination(t *testing.T) {
	for _, tc := range []struct {
		name, remote, tracked string
		pushURL               bool
	}{
		{name: "a remote named origin/rehearsal", remote: "origin/rehearsal", tracked: "refs/remotes/origin/rehearsal/rehearsal"},
		{name: "origin's push URL pointed at the rehearsal for one push", remote: "origin", tracked: "refs/remotes/origin/rehearsal", pushURL: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture, req := pushOverHeldBase(t)
			repo, head := req.Dir, req.Updates[0].LocalSHA
			rehearsal := destinationAt(t, fixture, repo)
			fixture.Run(repo, "git", "remote", "add", "origin", req.URL)
			if tc.pushURL {
				fixture.Run(repo, "git", "remote", "set-url", "--push", "origin", rehearsal)
			} else {
				// Recent git refuses to add a nested remote by name, but still reads it from config.
				fixture.Run(repo, "git", "config", "remote.origin/rehearsal.url", rehearsal)
				fixture.Run(repo, "git", "config", "remote.origin/rehearsal.fetch", "+refs/heads/*:refs/remotes/origin/rehearsal/*")
			}
			fixture.Run(repo, "git", "push", "--quiet", tc.remote, "HEAD:refs/heads/rehearsal")
			if tc.pushURL {
				fixture.Run(repo, "git", "config", "--unset", "remote.origin.pushurl")
			}
			if at := fixture.Run(repo, "git", "rev-parse", tc.tracked); at != head {
				t.Fatalf("the rehearsal wrote %s at %s, want %s", tc.tracked, at, head)
			}
			t.Run("the push to origin", func(t *testing.T) {
				guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public)
				wantReport(t, guard.Push(bound(t), req), heldReport)
			})
			t.Run("the push to the rehearsal", func(t *testing.T) {
				guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public)
				err := guard.Push(bound(t), mainPush(repo, noSHA, head, tc.remote, rehearsal))
				wantReport(t, err)
			})
		})
	}
}

// What holds a commit for the rules is a branch or tag the destination advertises at the push,
// an annotated tag by the commit it peels to. A ref in the clone does not say what the
// destination holds: it can be written by hand, left after origin's URL changes, or filed by
// a different repository's fetch, even under refs/remotes/origin/. The commit here adds a line
// the rules refuse. The destination's main is at the commit before it.
func TestOnlyWhatTheDestinationAdvertisesHoldsACommit(t *testing.T) {
	for _, tc := range []struct {
		name, tracked string
		passes        bool
		hold          func(t *testing.T, fixture fixturegit.Runner, req PushRequest)
	}{
		{
			name: "a ref written by hand under origin's remote-tracking refs", tracked: "refs/remotes/origin/x",
			hold: func(_ *testing.T, f fixturegit.Runner, req PushRequest) {
				f.Run(req.Dir, "git", "remote", "add", "origin", req.URL)
				f.Run(req.Dir, "git", "update-ref", "refs/remotes/origin/x", req.Updates[0].LocalSHA)
			},
		},
		{
			name: "origin made at a local bare, pushed to, and pointed at the destination", tracked: "refs/remotes/origin/main",
			hold: func(t *testing.T, f fixturegit.Runner, req PushRequest) {
				rehearsal := destinationAt(t, f, req.Dir)
				f.Run(req.Dir, "git", "remote", "add", "origin", rehearsal)
				f.Run(req.Dir, "git", "push", "--quiet", "origin", "main")
				f.Run(req.Dir, "git", "remote", "set-url", "origin", req.URL)
			},
		},
		{
			name: "an annotated tag of the destination's", passes: true,
			hold: func(_ *testing.T, f fixturegit.Runner, req PushRequest) {
				f.Run(req.Dir, "git", "tag", "--annotate", "--message", "a release", "v1")
				f.Run(req.Dir, "git", "push", "--quiet", req.URL, "refs/tags/v1")
			},
		},
		{
			name: "another remote's tracking ref", tracked: "refs/remotes/other/main",
			hold: func(t *testing.T, f fixturegit.Runner, req PushRequest) {
				other := destinationAt(t, f, req.Dir, "main")
				f.Run(req.Dir, "git", "remote", "add", "origin", req.URL)
				f.Run(req.Dir, "git", "remote", "add", "other", other)
				f.Run(req.Dir, "git", "fetch", "--quiet", "other")
			},
		},
		{
			name: "a remote named origin/private", tracked: "refs/remotes/origin/private/main",
			hold: func(t *testing.T, f fixturegit.Runner, req PushRequest) {
				other := destinationAt(t, f, req.Dir, "main")
				f.Run(req.Dir, "git", "remote", "add", "origin", req.URL)
				f.Run(req.Dir, "git", "config", "remote.origin/private.url", other)
				f.Run(req.Dir, "git", "config", "remote.origin/private.fetch", "+refs/heads/*:refs/remotes/origin/private/*")
				f.Run(req.Dir, "git", "fetch", "--quiet", "origin/private")
			},
		},
		{
			name: "a mirror remote whose refspec files a ref among origin's", tracked: "refs/remotes/origin/topic",
			hold: func(t *testing.T, f fixturegit.Runner, req PushRequest) {
				other := destinationAt(t, f, req.Dir, "main")
				f.Run(req.Dir, "git", "remote", "add", "origin", req.URL)
				f.Run(req.Dir, "git", "config", "remote.mirror.url", other)
				f.Run(req.Dir, "git", "config", "remote.mirror.fetch", "+refs/heads/main:refs/remotes/origin/topic")
				f.Run(req.Dir, "git", "fetch", "--quiet", "mirror")
			},
		},
		{
			name: "origin fetches from another repository and pushes to the destination", tracked: "refs/remotes/origin/main",
			hold: func(t *testing.T, f fixturegit.Runner, req PushRequest) {
				other := destinationAt(t, f, req.Dir, "main")
				f.Run(req.Dir, "git", "remote", "add", "origin", other)
				f.Run(req.Dir, "git", "remote", "set-url", "--push", "origin", req.URL)
				f.Run(req.Dir, "git", "fetch", "--quiet", "origin")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture, req := pushOverHeldBase(t)
			tc.hold(t, fixture, req)
			guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public)
			if tc.tracked != "" {
				if at, head := fixture.Run(req.Dir, "git", "rev-parse", tc.tracked), req.Updates[0].LocalSHA; at != head {
					t.Fatalf("%s is at %s, want %s", tc.tracked, at, head)
				}
			}
			if tc.passes {
				wantReport(t, guard.Push(bound(t), req))
				return
			}
			wantReport(t, guard.Push(bound(t), req), heldReport)
		})
	}
}

// The read of what the destination holds is made outside the clone so the clone's configuration
// cannot redirect it. Git hands the hook the URL after pushInsteadOf, which insteadOf can rewrite
// again during a read in the clone. The decoy holds the refused commit, but the destination does
// not, even when the hook inherits GIT_DIR from a push made with git --git-dir, as jj makes one.
// A relative path is resolved from the clone, where it reaches the destination that holds the
// commit. A URL that only the clone's insteadOf can reach fails rather than counting as empty, and
// an empty URL fails rather than reading the clone's own refs.
func TestTheReadOfWhatTheDestinationHoldsIsMadeOutsideTheClone(t *testing.T) {
	for _, tc := range []struct {
		name                                 string
		gitDir, relative, unreachable, empty bool
	}{
		{name: "a push URL the clone's pushInsteadOf names and its insteadOf rewrites"},
		{name: "the same push made with git --git-dir, as jj makes one", gitDir: true},
		{name: "a URL that is a relative local path", relative: true},
		{name: "a destination the clone's own insteadOf alone reaches", unreachable: true},
		{name: "an empty URL", empty: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := aPushOf(t, map[string]string{"notes.md": heldLine}).req
			if tc.empty {
				req.URL = ""
				guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public)
				wantSetupFailure(t, guard.Push(bound(t), req), req.Remote, "the hook was handed no URL, so there is no destination to read")
				return
			}
			fixture := fixturegit.Isolated(t, t.TempDir())
			repo, head := req.Dir, req.Updates[0].LocalSHA
			destination := filepath.Join(filepath.Dir(repo), "destination.git")
			fixture.Run(repo, fixturegit.InitBare(destination, "main")...)
			noAutoMaintenance(fixture, "git", destination)
			req.URL = destination
			var extra []string
			switch {
			case tc.relative:
				req.URL = "../destination.git"
				fixture.Run(repo, "git", "push", "--quiet", req.URL, "HEAD:refs/heads/held")
			case tc.unreachable:
				fixture.Run(repo, "git", "push", "--quiet", destination, "HEAD:refs/heads/held")
				fixture.Run(repo, "git", "config", "url.file://"+destination+".insteadOf", theURL)
				req.URL = theURL
			default:
				decoy := destinationAt(t, fixture, repo, "main")
				const fork = "https://example.invalid/fork"
				fixture.Run(repo, "git", "remote", "add", "origin", fork)
				fixture.Run(repo, "git", "config", "url."+destination+".pushInsteadOf", fork)
				fixture.Run(repo, "git", "config", "url."+decoy+".insteadOf", destination)
				if pushed := fixture.Run(repo, "git", "remote", "get-url", "--push", "origin"); pushed != destination {
					t.Fatalf("origin pushes to %s, want %s", pushed, destination)
				}
				if tc.gitDir {
					extra = append(extra, "GIT_DIR="+filepath.Join(repo, ".git"))
				}
			}
			if listed := fixture.With(extra...).Run(repo, "git", "ls-remote", "--heads", req.URL); !strings.HasPrefix(listed, head+"\t") {
				t.Fatalf("git ls-remote in the clone lists %q, want a ref at %s", listed, head)
			}
			guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public, extra...)
			err := guard.Push(bound(t), req)
			switch {
			case tc.relative:
				wantReport(t, err)
			case tc.unreachable:
				wantSetupFailure(t, err, req.Remote, "git ls-remote "+req.URL+" exited 128: fatal: transport 'https' not allowed")
			default:
				wantReport(t, err, heldReport)
			}
		})
	}
}

// The read of what the destination holds reads no configuration but its own command line's.
// Each case places an insteadOf in a different file or environment setting. A plain ls-remote
// would follow it to a decoy that holds the refused commit. The destination holds only the
// preceding commit, so the push is read and refused.
func TestTheReadOfWhatTheDestinationHoldsReadsNoConfigurationButItsCommandLine(t *testing.T) {
	for _, tc := range []struct {
		name string
		env  func(dir string, config func(string) string, key, value string) []string
	}{
		{"the global file GIT_CONFIG_GLOBAL names", func(dir string, config func(string) string, _, _ string) []string {
			return []string{"GIT_CONFIG_GLOBAL=" + config(filepath.Join(dir, "gitconfig"))}
		}},
		{"the system file GIT_CONFIG_SYSTEM names, under GIT_CONFIG_NOSYSTEM=0", func(dir string, config func(string) string, _, _ string) []string {
			return []string{"GIT_CONFIG_NOSYSTEM=0", "GIT_CONFIG_SYSTEM=" + config(filepath.Join(dir, "gitconfig"))}
		}},
		{"a GIT_CONFIG_COUNT block", func(_ string, _ func(string) string, key, value string) []string {
			return []string{"GIT_CONFIG_COUNT=1", "GIT_CONFIG_KEY_0=" + key, "GIT_CONFIG_VALUE_0=" + value}
		}},
		{"GIT_CONFIG_PARAMETERS", func(_ string, _ func(string) string, key, value string) []string {
			return []string{"GIT_CONFIG_PARAMETERS=" + shQuote(key) + "=" + shQuote(value)}
		}},
		{"the user's file under HOME", func(dir string, config func(string) string, _, _ string) []string {
			config(filepath.Join(dir, ".gitconfig"))
			return []string{"HOME=" + dir}
		}},
		{"the user's file under XDG_CONFIG_HOME", func(dir string, config func(string) string, _, _ string) []string {
			config(filepath.Join(dir, "git", "config"))
			return []string{"XDG_CONFIG_HOME=" + dir}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture, req := pushOverHeldBase(t)
			decoy := destinationAt(t, fixture, req.Dir, "main")
			key := "url." + decoy + ".insteadOf"
			config := func(path string) string {
				if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
					t.Fatal(err)
				}
				fixture.Run(filepath.Dir(path), "git", "config", "--file", path, key, req.URL)
				return path
			}
			// Without the fixture's global override, Git reads the files under HOME and XDG_CONFIG_HOME.
			env := slices.DeleteFunc(slices.Clone(fixture.Env), func(entry string) bool {
				return strings.HasPrefix(entry, "GIT_CONFIG_GLOBAL=")
			})
			env = append(env, tc.env(t.TempDir(), config, key, req.URL)...)
			control := fixturegit.Runner{TB: t, Env: env}
			if listed, head := control.Run("/", "git", "ls-remote", "--heads", req.URL), req.Updates[0].LocalSHA; !strings.HasPrefix(listed, head+"\t") {
				t.Fatalf("git ls-remote under the case's environment lists %q, want the decoy's main at %s", listed, head)
			}
			guard := New(Options{Check: leakguardtest.Write(t, t.TempDir(), passes), Visibility: answers(Public, nil), Env: withRules(t, env)})
			wantReport(t, guard.Push(bound(t), req), heldReport)
		})
	}
}

// The read of what the destination holds carries the pod's GitHub credential on its own command
// line. It resets the helper for github.com, names the pod's helper, and enables useHttpPath in
// that order. The stand-in records the arguments and environment before running the real Git.
// The destination is local, so Git never uses the helper. The read ignores the other helpers
// named in the environment, and the push's new commit is read and refused.
func TestTheReadOfWhatTheDestinationHoldsCarriesThePodsCredentialOnItsCommandLine(t *testing.T) {
	_, req := pushOverHeldBase(t)
	bin, record := t.TempDir(), filepath.Join(t.TempDir(), "record")
	writeProgram(t, bin, "git", recordsItsCall(record)+"exec "+shQuote(fixturegit.CompiledGit(t))+" \"$@\"\n")
	global := filepath.Join(t.TempDir(), "gitconfig")
	if err := os.WriteFile(global, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public, pathWith(bin),
		"GIT_DIR="+filepath.Join(req.Dir, ".git"),
		"GIT_CONFIG_NOSYSTEM=0", "GIT_CONFIG_SYSTEM=/dev/null", "GIT_CONFIG_GLOBAL="+global,
		"GIT_CONFIG_COUNT=1", "GIT_CONFIG_KEY_0=credential.https://github.com.helper", "GIT_CONFIG_VALUE_0=!invented git-credential",
		"GIT_CONFIG_PARAMETERS="+shQuote("credential.helper")+"="+shQuote("!invented git-credential"))
	wantReport(t, guard.Push(bound(t), req), heldReport)
	var reads []map[string]string
	for _, call := range readCalls(t, record) {
		if strings.Contains(" "+call["argv"]+" ", " ls-remote ") {
			reads = append(reads, call)
		}
	}
	if len(reads) != 1 {
		t.Fatalf("git ran ls-remote %d times, want once: %v", len(reads), reads)
	}
	read := reads[0]
	want := strings.Join(gitArgv(
		"-c", "credential.https://github.com.helper=",
		"-c", "credential.https://github.com.helper="+workspace.GitHubCredentialHelper,
		"-c", "credential.https://github.com.useHttpPath=true",
		"ls-remote", "--heads", "--tags", "--", req.URL)[1:], " ")
	if read["argv"] != want {
		t.Errorf("the read ran as git %s, want git %s", read["argv"], want)
	}
	for _, entry := range []struct{ key, variable, want string }{
		{"nosystem", "GIT_CONFIG_NOSYSTEM", "1"},
		{"global", "GIT_CONFIG_GLOBAL", "/dev/null"},
		{"count", "GIT_CONFIG_COUNT", "unset"},
		{"key0", "GIT_CONFIG_KEY_0", "unset"},
		{"parameters", "GIT_CONFIG_PARAMETERS", "unset"},
		{"gitdir", "GIT_DIR", "unset"},
	} {
		if read[entry.key] != entry.want {
			t.Errorf("the read ran with %s %q, want %q", entry.variable, read[entry.key], entry.want)
		}
	}
}

// The held read selects the directory helper even under caller GH_TOKEN or GITHUB_TOKEN variables.
// It applies TokenChildKeeps with DirectoryToken and an empty token, without reading the directory token.
// See TokenChildKeeps for the transport policy. It excludes GIT_DIR and GIT_CONFIG* and preserves
// variables outside the transport subset. The stand-in records argv and env without networking or
// running the helper.
func TestHeldReadTransportEnvironment(t *testing.T) {
	airlock := "http://" + cipheraddr.AirlockProxyUser + ":placeholder@broker.internal.example:13381"
	const (
		directoryPlaceholder = cipheraddr.PlaceholderPrefix + "directory-not-a-secret"
		callerPlaceholder    = cipheraddr.PlaceholderPrefix + "callers-not-a-secret"
		httpsProxy           = "http://proxy.internal.example:3128"
		httpsLower           = "http://proxy.internal.example:3129"
		httpProxy            = "http://proxy.internal.example:3130"
		httpLower            = "http://proxy.internal.example:3131"
	)
	proxyNames := []string{"HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy", "NO_PROXY", "no_proxy"}
	// proxies is the caller's proxy variables: HTTPS_PROXY, https_proxy, HTTP_PROXY and http_proxy
	// as the arguments name them, and the same ALL_PROXY, all_proxy, NO_PROXY and no_proxy in
	// every case.
	proxies := func(https, httpsLowercase, http, httpLowercase string) map[string]string {
		return map[string]string{
			"HTTPS_PROXY": https, "https_proxy": httpsLowercase, "HTTP_PROXY": http, "http_proxy": httpLowercase,
			"ALL_PROXY": "socks5://proxy.internal.example:1080", "all_proxy": "socks5://proxy.internal.example:1081",
			"NO_PROXY": "localhost,.internal", "no_proxy": "localhost,.svc",
		}
	}
	// trust is the trust stores, the switch of git's certificate check and the TLS key log, which
	// no case keeps.
	trust := []string{
		"SSL_CERT_FILE=/invented/airlock-bundle.pem", "SSL_CERT_DIR=/invented/certs", "CURL_CA_BUNDLE=/invented/airlock-bundle.pem",
		"GIT_SSL_CAINFO=/invented/airlock-bundle.pem", "GIT_SSL_CAPATH=/invented/certs", "GIT_SSL_NO_VERIFY=1",
		"SSLKEYLOGFILE=/invented/keys",
	}
	// configuration is the GIT_CONFIG* entries, which no case keeps.
	configuration := []string{
		"GIT_CONFIG=/invented/config", "GIT_CONFIG_NOSYSTEM=0", "GIT_CONFIG_SYSTEM=/invented/gitconfig",
		"GIT_CONFIG_GLOBAL=/invented/global", "GIT_CONFIG_COUNT=1",
		"GIT_CONFIG_KEY_0=credential.https://github.com.helper", "GIT_CONFIG_VALUE_0=!invented git-credential",
		"GIT_CONFIG_PARAMETERS=" + shQuote("credential.helper") + "=" + shQuote("!invented git-credential"),
	}
	for _, tc := range []struct {
		name string
		// proxies holds the caller's proxies. dropped names the ones git must not see.
		// token is the caller's GH_TOKEN or GITHUB_TOKEN entry.
		proxies map[string]string
		dropped []string
		token   string
	}{
		{name: "no proxy variable names the airlock", proxies: proxies(httpsProxy, httpsLower, httpProxy, httpLower)},
		{
			name: "HTTPS_PROXY names the airlock", proxies: proxies(airlock, httpsLower, airlock, httpLower),
			dropped: []string{"HTTPS_PROXY", "HTTP_PROXY", "ALL_PROXY", "all_proxy"},
		},
		{
			name: "https_proxy names the airlock", proxies: proxies(httpsProxy, airlock, httpProxy, airlock),
			dropped: []string{"https_proxy", "http_proxy", "ALL_PROXY", "all_proxy"},
		},
		{
			name: "both name the airlock and the caller's GH_TOKEN is its placeholder", proxies: proxies(airlock, airlock, httpProxy, httpLower),
			dropped: []string{"HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"}, token: "GH_TOKEN=" + callerPlaceholder,
		},
		{
			name: "both name the airlock and the caller's GITHUB_TOKEN is its placeholder", proxies: proxies(airlock, airlock, httpProxy, httpLower),
			dropped: []string{"HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"}, token: "GITHUB_TOKEN=" + callerPlaceholder,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bin, records, owners, dir := t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()
			calls, argv, environ := filepath.Join(records, "calls"), filepath.Join(records, "argv"), filepath.Join(records, "environ")
			writeProgram(t, bin, "git", "printf 'call\\n' >> "+shQuote(calls)+"\n"+
				"printf '%s\\0' \"$@\" > "+shQuote(argv)+"\n"+
				"env -0 > "+shQuote(environ)+"\n"+
				cannotConnect)
			gh := ghconfig.Dir(owners, "invented-org")
			if _, err := ghconfig.Write(gh, ghconfig.Render(directoryPlaceholder, "implement", time.Time{})); err != nil {
				t.Fatal(err)
			}
			kept := slices.Concat(fixtureenv.Home(t.TempDir()), []string{
				"PATH=" + strings.Join([]string{bin, "/usr/bin", "/bin"}, string(os.PathListSeparator)),
				"LANG=C.UTF-8", "LEGION_GH_OWNERS_DIR=" + owners, "GH_CONFIG_DIR=" + gh, "GIT_ALLOW_PROTOCOL=file",
				"GIT_SSH_COMMAND=ssh -o BatchMode=yes", "SSH_AUTH_SOCK=/invented/ssh-agent.sock", "LEGION_TEST_HELD_READ=kept",
			})
			if tc.token != "" {
				kept = append(kept, tc.token)
			}
			gone := slices.Concat(trust, []string{"GIT_DIR=" + filepath.Join(dir, ".git")})
			for _, name := range proxyNames {
				if entry := name + "=" + tc.proxies[name]; slices.Contains(tc.dropped, name) {
					gone = append(gone, entry)
				} else {
					kept = append(kept, entry)
				}
			}
			guard := New(Options{Env: slices.Concat(kept, gone, configuration)})
			_, err := guard.destinationTips(bound(t), dir, theURL)
			if err == nil || !strings.HasPrefix(err.Error(), "git ls-remote "+theURL+" exited 128: ") {
				t.Fatalf("the read answered %v, want the stand-in git's exit 128", err)
			}
			if ran := countLines(t, calls); ran != 1 {
				t.Fatalf("git ran %d times, want once", ran)
			}
			read := func(path string) string {
				t.Helper()
				content, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				return string(content)
			}
			args := forkNULFields(read(argv))
			var helpers []string
			reset := false
			for i := 0; i+1 < len(args); i++ {
				if args[i] != "-c" {
					continue
				}
				i++
				key, helper, _ := strings.Cut(args[i], "=")
				if key != "credential.helper" && key != "credential.https://github.com.helper" {
					continue
				}
				if helper == "" {
					helpers = nil
					reset = true
				} else {
					helpers = append(helpers, helper)
				}
			}
			if !reset || !slices.Equal(helpers, []string{workspace.GitHubCredentialHelper}) {
				t.Errorf("the read's helper overrides reset preceding values: %t, effective helpers %q, want only %q after a reset: %q",
					reset, helpers, workspace.GitHubCredentialHelper, args)
			}
			env := map[string]string{}
			for _, entry := range forkNULFields(read(environ)) {
				name, value, _ := strings.Cut(entry, "=")
				env[name] = value
			}
			for _, entry := range kept {
				name, set, _ := strings.Cut(entry, "=")
				if got, ok := env[name]; !ok || got != set {
					t.Errorf("the read ran with %s=%q (set: %t), want %q as the caller set it", name, got, ok, set)
				}
			}
			for _, entry := range gone {
				name, _, _ := strings.Cut(entry, "=")
				if got, ok := env[name]; ok {
					t.Errorf("the read ran with %s=%q, want it unset", name, got)
				}
			}
			for _, name := range proxyNames {
				if got := env[name]; cipheraddr.NamesAirlockProxy(got) {
					t.Errorf("the read ran with %s=%q, which names the airlock", name, got)
				}
			}
			config := map[string]string{}
			for name, value := range env {
				if strings.HasPrefix(name, "GIT_CONFIG") {
					config[name] = value
				}
			}
			if own := map[string]string{"GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null"}; !maps.Equal(config, own) {
				t.Errorf("the read ran with the configuration %v, want its own alone, %v", config, own)
			}
		})
	}
}

// heldURLUserinfo is a user and a token a URL can carry, theToken the invented one of
// visibility_transport_test.go, and heldCredentialedURL theURL carrying them. The userinfo is built
// apart from the URL, as push_test.go builds its token URL, so no line of this file is a URL with a
// credential, which the shared check refuses at the push.
const heldURLUser = "invented-user"

const heldURLUserinfo = heldURLUser + ":" + theToken

var heldCredentialedURL = "https://" + heldURLUserinfo + "@github.com/" + theRepo + ".git"

// A failed read refuses the push as a setup failure rather than treating the destination as
// empty. The error names the remote and URL without the credentials in the URL's userinfo or
// query, even when the URL is also the remote's name and Git quotes it on standard error.
// The stand-in fails the URL reads and runs the real Git for everything else.
func TestAFailedReadNamesItsURLWithoutItsCredential(t *testing.T) {
	queriedURL := theURL + "?access_token=" + theToken
	for _, tc := range []struct{ name, remote, url string }{
		{"a push to a remote", "origin", heldCredentialedURL},
		{"a push to a URL", heldCredentialedURL, heldCredentialedURL},
		{"a push to a URL whose query carries a token", queriedURL, queriedURL},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, req := pushOverHeldBase(t)
			req.Remote, req.URL = tc.remote, tc.url
			guard := gitFirst(t, `for arg; do
  case "$arg" in
  *://*@*|*://*[?]*) printf "fatal: unable to access '%s/': Could not resolve host: github.com\n" "$arg" >&2; exit 128 ;;
  esac
done
exec `+shQuote(fixturegit.CompiledGit(t))+` "$@"
`)
			cause := "git ls-remote " + redact.URLCredentials(tc.url) + " exited 128: " +
				redact.URLCredentials("fatal: unable to access '"+tc.url+"/': Could not resolve host: github.com")
			failed := wantSetupFailure(t, guard.Push(bound(t), req), tc.remote, cause)
			wantNoHeldCredential(t, failed)
		})
	}
}

// A read of what the destination holds that does not answer ends at its own bound, even when
// the caller's context has no deadline. The stand-in never answers ls-remote but runs the real
// Git for all other calls. The setup failure names the URL without its credential and Git's stop.
func TestAReadOfWhatTheDestinationHoldsThatDoesNotAnswerEndsAtItsBound(t *testing.T) {
	shorten(t, &heldReadBound, 2*time.Second)
	_, req := pushOverHeldBase(t)
	req.URL = heldCredentialedURL
	guard := gitFirst(t, `case " $* " in
*" ls-remote "*) exec sleep 86400 ;;
esac
exec `+shQuote(fixturegit.CompiledGit(t))+` "$@"
`)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	var err error
	answered(t, "the push whose read of the destination's refs never answers", func() {
		err = guard.Push(ctx, req)
	})
	failed := setupFailure(t, err)
	want := (&SetupFailure{What: PushName(req.Remote), Why: heldReadWhy,
		Err: errors.New("git ls-remote " + redact.URLCredentials(req.URL) + ": git ran ")}).Error()
	says(t, failed, strings.TrimSpace(want), "and was stopped by its bound")
	if got := stopBound(t, err); got > 2 {
		t.Errorf("git was stopped by a bound of %d s, want at most %s", got, heldReadBound)
	}
	wantNoHeldCredential(t, failed)
}

// A line whose first field is no object ID of the clone's own hash (40 or 64 lower-case hex
// digits that cat-file resolves to themselves) holds nothing. In the clone, cat-file can resolve
// a revision name, a revision expression, an abbreviated SHA, an upper-case SHA or a branch named
// like a full-length ID of the other hash to the pushed commit. The stand-in advertises each in
// turn, but the commit must still be read and refused. The head's full SHA-256 ID counts as held,
// so the same push passes.
func TestALineOfTheDestinationsRefsWhoseFieldIsNoObjectIDHoldsNothing(t *testing.T) {
	for _, tc := range []struct {
		name           string
		field          func(string) string
		sha256, branch bool
	}{
		{name: "a revision name", field: func(string) string { return "HEAD" }},
		{name: "a revision expression", field: func(string) string { return "main~0" }},
		{name: "an abbreviated sha", field: func(head string) string { return head[:12] }},
		{name: "an upper-case sha", field: strings.ToUpper},
		{name: "a 64-digit field that a local branch of a SHA-1 clone is named", field: func(string) string { return strings.Repeat("ab", 32) }, branch: true},
		{name: "a 40-digit field that a local branch of a SHA-256 clone is named", field: func(string) string { return strings.Repeat("cd", 20) }, sha256: true, branch: true},
		{name: "a full SHA-256 ID", field: func(head string) string { return head }, sha256: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var fixture fixturegit.Runner
			var req PushRequest
			if tc.sha256 {
				repo := t.TempDir()
				fixture = fixturegit.Isolated(t, t.TempDir())
				fixture.Run(repo, "git", "init", "--quiet", "--object-format=sha256", "--initial-branch=main")
				noAutoMaintenance(fixture, "git", repo)
				base := commitHeldFile(t, fixture, repo, "README.md", "one\n")
				head := commitHeldFile(t, fixture, repo, "notes.md", heldLine)
				if len(head) != 64 {
					t.Fatalf("HEAD has %d hex digits, want 64", len(head))
				}
				req = mainPush(repo, base, head, "origin", filepath.Join(repo, "destination.git"))
			} else {
				fixture, req = pushOverHeldBase(t)
			}
			head := req.Updates[0].LocalSHA
			field := tc.field(head)
			if tc.branch {
				fixture.Run(req.Dir, "git", "branch", field, head)
				resolved := fixture.Run(req.Dir, "sh", "-c", `printf '%s\n' "$1" | GIT_NO_LAZY_FETCH=1 git cat-file --batch-check`, "_", field)
				if !strings.HasPrefix(resolved, head+" commit ") {
					t.Fatalf("the case would prove nothing: cat-file resolved %s as %q, want %s commit", field, resolved, head)
				}
			}
			guard := gitFirst(t, `case " $* " in
*" ls-remote "*) printf '%s\trefs/heads/main\n' `+shQuote(field)+`; exit 0 ;;
esac
exec `+shQuote(fixturegit.CompiledGit(t))+` "$@"
`)
			err := guard.Push(bound(t), req)
			if tc.sha256 && !tc.branch {
				wantReport(t, err)
				return
			}
			wantReport(t, err, heldReport)
		})
	}
}

// The read of what the destination holds fetches nothing. In a partial clone, Git normally
// asks the promisor for a missing commit. Both a destination's advertised tip and the update's
// remote side count as held only when the clone already has the commit. The destination's
// later branch points to a commit the clone lacks. Whether the push moves main or later, it
// must read and refuse the push's own commit without fetching the missing one.
func TestTheReadOfWhatTheDestinationHoldsFetchesNothing(t *testing.T) {
	for _, tc := range []struct {
		name    string
		atLater bool
	}{
		{"a branch of the destination's", false},
		{"the commit the update's remote side names", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			fixture := fixturegit.Isolated(t, t.TempDir())
			seed, repo := filepath.Join(root, "seed"), filepath.Join(root, "repo")
			fixture.Run(root, fixturegit.InitWorkTree(seed, "main")...)
			noAutoMaintenance(fixture, "git", seed)
			base := commitHeldFile(t, fixture, seed, "README.md", "one\n")
			promisor := destinationAt(t, fixture, seed, "main")
			fixture.Run(promisor, "git", "config", "uploadpack.allowFilter", "true")
			fixture.Run(promisor, "git", "config", "uploadpack.allowAnySHA1InWant", "true")
			// The clone and its lazy fetch both use file transport, which the fixture allows.
			fixture.Run(root, "git", "clone", "--quiet", "--filter=blob:none", "file://"+promisor, repo)
			noAutoMaintenance(fixture, "git", repo)
			later := commitHeldFile(t, fixture, seed, "README.md", "one\ntwo\n")
			const laterRef = "refs/heads/later"
			fixture.Run(seed, "git", "push", "--quiet", promisor, later+":"+laterRef)
			destination := destinationAt(t, fixture, seed, base+":"+heldMain, later+":"+laterRef)
			head := commitHeldFile(t, fixture, repo, "notes.md", heldLine)

			bin, log := t.TempDir(), filepath.Join(t.TempDir(), "upload-pack.log")
			uploadPack := filepath.Join(fixture.Run(repo, "git", "--exec-path"), "git-upload-pack")
			writeProgram(t, bin, "upload-pack", "echo called >> "+shQuote(log)+"\nexec "+shQuote(uploadPack)+" \"$@\"\n")
			fixture.Run(repo, "git", "config", "remote.origin.uploadpack", shQuote(filepath.Join(bin, "upload-pack")))
			lacks := func() bool {
				_, err := fixture.With("GIT_NO_LAZY_FETCH=1").Try(repo, "git", "cat-file", "-e", later)
				return err != nil
			}
			objects := func() string { return fixture.Run(repo, "git", "count-objects", "-v") }
			if !lacks() {
				t.Fatalf("the clone has %s before the push is read", short(later))
			}
			before := objects()
			req := mainPush(repo, base, head, "origin", destination)
			if tc.atLater {
				req.Updates[0].RemoteRef, req.Updates[0].RemoteSHA = laterRef, later
			}
			guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public)
			err := guard.Push(bound(t), req)
			missingAfter := lacks()
			if !missingAfter {
				t.Errorf("the read of the push fetched %s into the clone", short(later))
			}
			calls := countLines(t, log)
			if calls != 0 {
				t.Errorf("the read of the push invoked the promisor's upload-pack %d times, want none", calls)
			}
			if after := objects(); after != before {
				t.Errorf("the read of the push changed the clone's objects from %q to %q", before, after)
			}
			// If the guard left the commit missing, this read must reach the recorder.
			fixture.Run(repo, "git", "cat-file", "-e", later)
			if missingAfter && countLines(t, log) <= calls {
				t.Error("the control read fetched the later commit but did not invoke the recording upload-pack")
			}
			wantReport(t, err, heldReport)
		})
	}
}

// The commit an update's remote side names holds the commits it reaches if the clone has it,
// even when the destination advertises no refs. A missing remote side holds nothing, so the
// ancestral commit with the refused line is read. The pushed tip itself names nothing private.
func TestAnUpdatesRemoteSideHoldsWhatTheCloneHas(t *testing.T) {
	basePush := aPushOf(t, map[string]string{"held.md": heldLine})
	other := aPushOf(t, map[string]string{"README.md": "one\n"})
	fixture := fixturegit.Isolated(t, t.TempDir())
	repo, base := basePush.req.Dir, basePush.req.Updates[0].LocalSHA
	head := commitHeldFile(t, fixture, repo, "notes.md", "a line of ordinary prose\n")
	destination := destinationAt(t, fixture, repo)
	for _, tc := range []struct {
		name, remoteSHA string
		want            []string
	}{
		{name: "a remote side the clone has", remoteSHA: base},
		{name: "a remote side the clone does not have", remoteSHA: other.req.Updates[0].LocalSHA, want: []string{"held.md: " + leakguardtest.RulesHostClass}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			guard := guardWith(t, leakguardtest.Write(t, t.TempDir(), passes), Public)
			wantReport(t, guard.Push(bound(t), mainPush(repo, tc.remoteSHA, head, "origin", destination)), tc.want...)
		})
	}
}

// destinationAt seeds a bare by path so the push writes no remote-tracking refs in repo.
func destinationAt(t *testing.T, fixture fixturegit.Runner, repo string, refspecs ...string) string {
	t.Helper()
	bare := filepath.Join(t.TempDir(), "destination.git")
	fixture.Run(repo, fixturegit.InitBare(bare, "main")...)
	noAutoMaintenance(fixture, "git", bare)
	if len(refspecs) > 0 {
		fixture.Run(repo, append([]string{"git", "push", "--quiet", bare}, refspecs...)...)
	}
	return bare
}

// commitHeldFile commits one file and returns its commit ID.
func commitHeldFile(t *testing.T, fixture fixturegit.Runner, repo, name, content string) string {
	t.Helper()
	if err := os.WriteFile(filepath.Join(repo, name), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	fixture.Run(repo, "git", "add", "--", name)
	fixture.Run(repo, "git", "commit", "--quiet", "-m", "update "+name)
	return fixture.Run(repo, "git", "rev-parse", "HEAD")
}

// pushOverHeldBase builds a push whose destination holds main at the base, but not the commit
// with the line the rules refuse.
func pushOverHeldBase(t *testing.T) (fixturegit.Runner, PushRequest) {
	t.Helper()
	seed := aPushOf(t, map[string]string{"README.md": "one\n"})
	repo, base := seed.req.Dir, seed.req.Updates[0].LocalSHA
	fixture := fixturegit.Isolated(t, t.TempDir())
	fixture.Run(repo, "git", "push", "--quiet", seed.req.URL, "main")
	head := commitHeldFile(t, fixture, repo, "notes.md", heldLine)
	return fixture, mainPush(repo, base, head, "origin", seed.req.URL)
}

// mainPush describes an update of main from base to head.
func mainPush(repo, base, head, remote, url string) PushRequest {
	return PushRequest{Dir: repo, Remote: remote, URL: url,
		Updates: []Update{{LocalRef: heldMain, LocalSHA: head, RemoteRef: heldMain, RemoteSHA: base}}}
}

// wantReport checks that the push passes with no want, or is refused with exactly the
// requested report otherwise.
func wantReport(t *testing.T, err error, want ...string) {
	t.Helper()
	if len(want) > 0 {
		reports(t, refusal(t, err).Lines, want...)
	} else if err != nil {
		t.Errorf("got %v, want the push to pass", err)
	}
}

// wantSetupFailure checks the destination-read error and returns it for further checks.
func wantSetupFailure(t *testing.T, err error, remote, cause string) *SetupFailure {
	t.Helper()
	failed := setupFailure(t, err)
	want := (&SetupFailure{What: PushName(remote), Why: heldReadWhy, Err: errors.New(cause)}).Error()
	if got := failed.Error(); got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	return failed
}

// wantNoHeldCredential checks that both error layers omit the fixture's URL credential.
func wantNoHeldCredential(t *testing.T, failed *SetupFailure) {
	t.Helper()
	if failed.Err == nil {
		t.Fatal("the setup failure has no underlying error")
	}
	for _, secret := range []string{heldURLUser, theToken} {
		if strings.Contains(failed.Error(), secret) || strings.Contains(failed.Err.Error(), secret) {
			t.Error("the setup failure or its underlying error contains a URL credential")
		}
	}
}

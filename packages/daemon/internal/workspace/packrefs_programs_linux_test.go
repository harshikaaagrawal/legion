package workspace

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/fixtureenv"
	"github.com/sjawhar/legion/daemon/internal/fixturegit"
	"github.com/sjawhar/legion/daemon/internal/testport"
	"github.com/sjawhar/legion/daemon/internal/testwait"
	"golang.org/x/sys/unix"
)

// gitProgramKey is a key of git's configuration whose value names a program git starts, the file
// of git's Documentation that says so, and the form the value takes.
type gitProgramKey struct {
	key, source string
	form        programForm
}

// programForm is how the value of a key of gitProgramKeys names its program.
type programForm int

const (
	// programPath is a value that is the program's path, which git runs as it is or by the shell.
	programPath programForm = iota
	// shellCommand is `!` and a command the shell runs.
	shellCommand
	// extURL is a URL that is `ext::` and the command git-remote-ext runs (git-remote-ext.txt).
	extURL
	// hookDirectory is a directory of hooks: it holds a program for each name of gitHooks.
	hookDirectory
	// autoGC is the count of loose objects past which `git gc --auto` runs, and with it the
	// pre-auto-gc hook of core.hooksPath.
	autoGC
	// remoteURL is the promisor remote's URL, which each row writes as its own; the ext row's is
	// ext:: and the key's program.
	remoteURL
	// remoteHelper is the name of the helper git-remote-<name> that git reaches the promisor remote
	// through, over whatever its URL says, so only its own row writes it. A name with a slash in it
	// is a path under the directory git runs in, which is the clone (remoteHelperName).
	remoteHelper
)

// remoteHelperName is the value the helper's row gives remote.<name>.vcs: git runs the program
// git-remote-v/helper of the directory it runs in.
const remoteHelperName = "v/helper"

// gitProgramKeys is every key of git's configuration whose value is a program, a command or a hook
// that git runs. It was read from git 2.47.3's Documentation at the tag v2.47.3. Every file of
// Documentation/config/*.txt was read, and a key is kept where its text says git runs its value as
// a program, a command, a shell command or a hook. Where that text sends the reader to another page
// for what a value is, that page was read too: git-send-email.txt for the sendemail.* keys, and
// git-remote-ext.txt for a remote's URL and pushurl and a submodule's URL, whose ext:: form is a
// command. The last six keys are documented on a command's page alone: filter.<driver>.process in
// gitattributes.txt, sendemail.sendmailCmd in git-send-email.txt, tar.<format>.command in
// git-archive.txt, trailer.<keyAlias>.cmd and trailer.<keyAlias>.command in
// git-interpret-trailers.txt, and svn.authorsProg in git-svn.txt. The hooks are gitHooks
// (isolation_test.go), every hook Documentation/githooks.txt names at the tag, in its order. Each
// placeholder of a key is filled with a name of the test's own; credential.<url>.helper stands for
// the copies credential.<url>.* makes of the credential keys, and sendemail.<identity>.* makes
// copies of the sendemail keys the same way, of which only the plain ones are written.
//
// The keys read and left out, since their value names no program git starts:
//
//   - A tool picked by name from git's own list or by a key of this table: diff.tool,
//     diff.guitool, merge.tool and merge.guitool (difftool.<tool>.cmd, mergetool.<tool>.cmd);
//     web.browser, help.browser and instaweb.browser (browser.<tool>.cmd, git-web--browse.txt);
//     man.viewer (man.<tool>.cmd, git-help.txt); gpg.format (gpg.<format>.program); ssh.variant
//     (how core.sshCommand is called).
//   - A name git looks up among its own: pull.octopus and pull.twohead (merge strategies),
//     merge.<driver>.recursive (another driver), notes.mergeStrategy and
//     notes.<name>.mergeStrategy, gitcvs.dbDriver (a Perl DBI driver), completion.commands (the
//     git commands bash completes), and help.autoCorrect, which runs the git command git suggests.
//   - A boolean, a count or a ref prefix that has git start a program this table names, or git
//     itself: commit.gpgSign, tag.gpgSign, tag.forceSignAnnotated, push.gpgSign,
//     merge.verifySignatures and log.showSignature (gpg.program); maintenance.auto,
//     maintenance.autoDetach, gc.autoDetach and receive.autogc (git maintenance and git gc, with
//     pre-auto-gc); receive.procReceiveRefs and receive.denyCurrentBranch (the proc-receive and
//     push-to-checkout hooks); sendemail.validate (sendemail-validate); receive.updateServerInfo
//     and repack.updateServerInfo (git update-server-info); submodule.recurse,
//     fetch.recurseSubmodules, push.recurseSubmodules and
//     submodule.<name>.fetchRecurseSubmodules; rebase.rescheduleFailedExec; pull.rebase and
//     branch.<name>.rebase (an interactive rebase starts sequence.editor); the *.trustExitCode
//     keys, filter.<driver>.required and core.fsmonitorHookVersion (how a program's answer is
//     read); guitool.<name>.* but cmd; fsmonitor.allowRemote and fsmonitor.socketDir (git's own
//     fsmonitor daemon).
//   - A file or a directory git reads or writes: include.path and includeIf.<condition>.path
//     (more configuration, whose keys are these), init.templateDir, core.worktree,
//     core.excludesFile, core.attributesFile, commit.template, mailmap.file,
//     blame.ignoreRevsFile, the fsck.skipList keys, diff.orderFile, format.signatureFile,
//     format.outputDirectory, gpg.ssh.allowedSignersFile, gpg.ssh.revocationFile,
//     user.signingKey, the certificate, key and cookie files of http.*,
//     sendemail.smtpSSLCertPath, sendemail.aliasesFile, sendemail.mailmap.file, gitcvs.logFile,
//     gitcvs.dbName, gc.repackFilterTo, help.htmlPath, instaweb.modulePath, and trace2.*Target,
//     which git reads from the system's and the user's configuration alone.
//   - A URL or a URL prefix: http.proxy and remote.<name>.proxy (a proxy that names a user asks
//     credential.helper for its password, which the https row reaches), imap.host,
//     fetch.bundleURI, bundle.<id>.uri, gitweb.url, and url.<base>.insteadOf and
//     url.<base>.pushInsteadOf, whose rewrite leads only to a URL a remote could name itself, as
//     the rows' URLs and the ext:: keys do.
//   - Everything else in those files: formats, refspecs, ref names and patterns, policies, colors,
//     sizes, counts, times, modes and other booleans.
var gitProgramKeys = []gitProgramKey{
	{"alias.run", "alias.txt", shellCommand},
	{"browser.b.cmd", "browser.txt", programPath},
	{"browser.b.path", "browser.txt", programPath},
	{"core.alternateRefsCommand", "core.txt", programPath},
	{"core.askPass", "core.txt", programPath},
	{"core.editor", "core.txt", programPath},
	{"core.fsmonitor", "core.txt", programPath},
	{"core.gitProxy", "core.txt", programPath},
	{"core.hooksPath", "core.txt", hookDirectory},
	{"core.pager", "core.txt", programPath},
	{"core.sshCommand", "core.txt", programPath},
	{"credential.helper", "credential.txt", programPath},
	{"credential.https://example.invalid.helper", "credential.txt", programPath},
	{"diff.external", "diff.txt", programPath},
	{"diff.d.command", "diff.txt", programPath},
	{"diff.d.textconv", "diff.txt", programPath},
	{"difftool.d.cmd", "difftool.txt", programPath},
	{"difftool.d.path", "difftool.txt", programPath},
	{"filter.f.clean", "filter.txt", programPath},
	{"filter.f.smudge", "filter.txt", programPath},
	{"gc.auto", "gc.txt", autoGC},
	{"gc.recentObjectsHook", "gc.txt", programPath},
	{"gpg.program", "gpg.txt", programPath},
	{"gpg.openpgp.program", "gpg.txt", programPath},
	{"gpg.x509.program", "gpg.txt", programPath},
	{"gpg.ssh.program", "gpg.txt", programPath},
	{"gpg.ssh.defaultKeyCommand", "gpg.txt", programPath},
	{"guitool.g.cmd", "guitool.txt", programPath},
	{"imap.tunnel", "imap.txt", programPath},
	{"instaweb.httpd", "instaweb.txt", programPath},
	{"interactive.diffFilter", "interactive.txt", programPath},
	{"man.m.cmd", "man.txt", programPath},
	{"man.m.path", "man.txt", programPath},
	{"merge.m.driver", "merge.txt", programPath},
	{"mergetool.m.cmd", "mergetool.txt", programPath},
	{"mergetool.m.path", "mergetool.txt", programPath},
	{"pager.pack-refs", "pager.txt", programPath},
	{"remote.promisor.pushurl", "remote.txt", extURL},
	{"remote.promisor.receivepack", "remote.txt", programPath},
	{"remote.promisor.uploadpack", "remote.txt", programPath},
	{"remote.promisor.url", "remote.txt", remoteURL},
	{"remote.promisor.vcs", "remote.txt", remoteHelper},
	{"sendemail.ccCmd", "sendemail.txt", programPath},
	{"sendemail.headerCmd", "sendemail.txt", programPath},
	{"sendemail.smtpServer", "sendemail.txt", programPath},
	{"sendemail.toCmd", "sendemail.txt", programPath},
	{"sequence.editor", "sequencer.txt", programPath},
	{"submodule.s.update", "submodule.txt", shellCommand},
	{"submodule.s.url", "submodule.txt", extURL},
	{"uploadpack.packObjectsHook", "uploadpack.txt", programPath},
	{"filter.f.process", "gitattributes.txt", programPath},
	{"sendemail.sendmailCmd", "git-send-email.txt", programPath},
	{"tar.t.command", "git-archive.txt", programPath},
	{"trailer.t.cmd", "git-interpret-trailers.txt", programPath},
	{"trailer.t.command", "git-interpret-trailers.txt", programPath},
	{"svn.authorsProg", "git-svn.txt", programPath},
}

// The launcher packs as PID 1 of the roles container, while the clone's own .git/config is on the
// issue's volume, which every role writes. So each row writes every key of gitProgramKeys into the
// configuration of a real repository where Location puts a workspace's clone, each naming a
// program of its own that leaves a marker, and gives that configuration a promisor remote, whose
// transport is the row's, and a loose ref under refs/jj that names an object the clone does not
// hold: a read of that object, which the pack makes, turns into a fetch through the remote. The
// row runs git with exactly the arguments, environment and directory PackRefsCommand answers, over
// the fixture's isolated environment less its GIT_ALLOW_PROTOCOL, which the roles container does
// not set: once with its standard output and standard error on a pipe, as the launcher runs it,
// and once on a pseudo-terminal the test opens, with TERM=xterm and with neither GIT_PAGER, which
// git takes over any pager the clone names, nor PAGER. After each run no marker is there. git
// 2.47.3 fetches nothing there: it writes that the ref does not point to a valid object, leaves it
// loose and exits 0, and the row judges the programs alone.
//
// Two runs after those show that the fixture reaches what the pack must not start, so no row
// passes on a fixture that no longer does: a read of the missing object under the same environment
// without the pack's starts the program of the row's transport, and the pack's own command less
// --no-pager starts pager.pack-refs on the pseudo-terminal.
func TestPackRefsCommandRunsNoProgramOfTheClone(t *testing.T) {
	t.Parallel()
	git := fixturegit.CompiledGit(t)
	for _, row := range []struct {
		name string
		// remote is the settings, each a key and its value, that give the promisor remote the
		// row's transport, given the program each name of plantPrograms answers.
		remote func(t *testing.T, programs map[string]string) []string
		// reaches is the name of the program a read of the missing object starts through that
		// transport.
		reaches string
	}{
		{"an ssh URL, through core.sshCommand", func(*testing.T, map[string]string) []string {
			return []string{"remote.promisor.url", "ssh://example.invalid/repo"}
		}, "core.sshCommand"},
		{"an https URL behind a proxy that names a user, through credential.helper", func(*testing.T, map[string]string) []string {
			return []string{"remote.promisor.url", "https://example.invalid/repo"}
		}, "credential.helper"},
		{"a file URL, through remote.<name>.uploadpack", func(t *testing.T, _ map[string]string) []string {
			return []string{"remote.promisor.url", "file://" + filepath.Join(t.TempDir(), "promisor")}
		}, "remote.promisor.uploadpack"},
		{"a git URL, through core.gitProxy", func(*testing.T, map[string]string) []string {
			return []string{"remote.promisor.url", "git://example.invalid/repo"}
		}, "core.gitProxy"},
		{"an ext URL, through the command it names", func(_ *testing.T, programs map[string]string) []string {
			return []string{"remote.promisor.url", "ext::" + programs["remote.promisor.url"]}
		}, "remote.promisor.url"},
		{"a helper remote.<name>.vcs names by a path under the clone", func(*testing.T, map[string]string) []string {
			return []string{"remote.promisor.url", "helper://example.invalid/repo", "remote.promisor.vcs", remoteHelperName}
		}, "remote.promisor.vcs"},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			ws, home := packLayout(t), t.TempDir()
			setup := fixturegit.Isolated(t, home)
			setup.Run(ws.Clone, fixturegit.InitWorkTree(ws.Clone, "")...)
			// Beside the keys, every row's configuration holds the promisor remote; ext allowed,
			// which git's default refuses; a proxy that names a user, whose password an https
			// fetch asks the credential helpers for; and an automatic gc that runs in the
			// foreground, so a gc a run started has run its hook when the run returns.
			config, programs := plantPrograms(t, ws.Clone)
			config = slices.Concat([]string{
				"extensions.partialClone", "promisor",
				"remote.promisor.promisor", "true",
				"protocol.ext.allow", "always",
				"http.proxy", "http://user@" + testport.Refused(t),
				"gc.autoDetach", "false",
				"maintenance.autoDetach", "false",
			}, config, row.remote(t, programs))
			for i := 0; i < len(config); i += 2 {
				setup.Run(ws.Clone, "git", "config", config[i], config[i+1])
			}
			missing := strings.Repeat("1", 40)
			keep := filepath.Join(ws.Clone, ".git", "refs", "jj", "keep")
			if err := os.MkdirAll(keep, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(keep, missing), []byte(missing+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}

			args, env, dir, err := PackRefsCommand(ws)
			if err != nil {
				t.Fatal(err)
			}
			base := slices.DeleteFunc(fixtureenv.Isolated(home), func(entry string) bool {
				return strings.HasPrefix(entry, "GIT_ALLOW_PROTOCOL=")
			})
			launcher := fixturegit.Runner{TB: t, Env: base}
			said, _ := launcher.With(env...).Try(dir, append([]string{git}, args...)...)
			if ran := ranOf(t, programs); len(ran) > 0 {
				t.Fatalf("the pack with its standard output on a pipe ran what the clone's configuration names: %s; git printed:\n%s", strings.Join(ran, ", "), said)
			}
			terminal := slices.Concat(slices.DeleteFunc(slices.Clone(base), func(entry string) bool {
				key, _, _ := strings.Cut(entry, "=")
				return key == "GIT_PAGER" || key == "PAGER" || key == "TERM"
			}), env, []string{"TERM=xterm"})
			said = onTerminal(t, git, args, terminal, dir)
			if ran := ranOf(t, programs); len(ran) > 0 {
				t.Fatalf("the pack with its standard output on a pseudo-terminal ran what the clone's configuration names: %s; git printed:\n%s", strings.Join(ran, ", "), said)
			}

			read, _ := launcher.Try(dir, git, "cat-file", "-e", missing)
			if _, err := os.Stat(programs[row.reaches] + ".ran"); err != nil {
				t.Fatalf("a read of the missing object without the pack's environment did not run %s either (%v), so the fixture reaches no program through the row's transport; git printed:\n%s", row.reaches, err, read)
			}
			paged := onTerminal(t, git, slices.DeleteFunc(slices.Clone(args), func(arg string) bool { return arg == "--no-pager" }), terminal, dir)
			if _, err := os.Stat(programs["pager.pack-refs"] + ".ran"); err != nil {
				t.Fatalf("the pack's command less --no-pager on the pseudo-terminal did not run pager.pack-refs either (%v), so the run on it reaches no pager; git printed:\n%s", err, paged)
			}
		})
	}
}

// plantPrograms writes, for each key of gitProgramKeys, the program its value names, and answers
// the configuration that names them, each key and its value, but for the keys each row writes for
// itself (remoteURL, remoteHelper); and every program by its name, a key or core.hooksPath and a
// hook. Each program writes the arguments it was given to its marker, its own path with .ran after
// it, and exits 1. The remote helper's program is under clone (remoteHelperName), every other one
// in a directory of the test's.
func plantPrograms(t *testing.T, clone string) (config []string, programs map[string]string) {
	t.Helper()
	dir := t.TempDir()
	programs = map[string]string{}
	plant := func(name, path string) string {
		writeExecutable(t, path, "#!/bin/sh\nprintf '%s\\n' \"$*\" > '"+path+".ran'\nexit 1\n")
		programs[name] = path
		return path
	}
	for i, k := range gitProgramKeys {
		path := filepath.Join(dir, strconv.Itoa(i))
		switch k.form {
		case programPath:
			config = append(config, k.key, plant(k.key, path))
		case shellCommand:
			config = append(config, k.key, "!"+plant(k.key, path))
		case extURL:
			config = append(config, k.key, "ext::"+plant(k.key, path))
		case hookDirectory:
			for _, hook := range gitHooks {
				plant(k.key+"/"+hook, filepath.Join(path, hook))
			}
			config = append(config, k.key, path)
		case autoGC:
			config = append(config, k.key, "1")
		case remoteURL:
			plant(k.key, path)
		case remoteHelper:
			plant(k.key, filepath.Join(clone, "git-remote-"+remoteHelperName))
		default:
			t.Fatalf("%s (%s) has no form plantPrograms writes", k.key, k.source)
		}
	}
	return config, programs
}

// ranOf is each of programs whose marker is there, by its name and with the arguments it was
// given, in the order of the names.
func ranOf(t *testing.T, programs map[string]string) []string {
	t.Helper()
	var ran []string
	for _, name := range slices.Sorted(maps.Keys(programs)) {
		given, err := os.ReadFile(programs[name] + ".ran")
		switch {
		case err == nil:
			ran = append(ran, fmt.Sprintf("%s (given %q)", name, strings.TrimSpace(string(given))))
		case !errors.Is(err, fs.ErrNotExist):
			t.Fatal(err)
		}
	}
	return ran
}

// onTerminal runs git with args under env in dir, with its standard output and standard error on
// a pseudo-terminal of the test's own and no standard input, and answers what it printed there.
func onTerminal(t *testing.T, git string, args, env []string, dir string) string {
	t.Helper()
	master, slave := openTerminal(t)
	var said bytes.Buffer
	copied := make(chan struct{})
	go func() {
		defer close(copied)
		_, _ = io.Copy(&said, master)
	}()
	cmd := exec.Command(git, args...)
	cmd.Env, cmd.Dir, cmd.Stdout, cmd.Stderr = env, dir, slave, slave
	_ = cmd.Run()
	// A read of the master ends once no process holds the slave open.
	if err := slave.Close(); err != nil {
		t.Fatal(err)
	}
	testwait.Receive(t, "the end of what git printed on the pseudo-terminal", copied)
	return said.String()
}

// openTerminal opens a pseudo-terminal and answers its master and its slave, which Linux numbers
// under /dev/pts. Neither becomes the test's controlling terminal, and each is closed when the test
// ends.
func openTerminal(t *testing.T) (master, slave *os.File) {
	t.Helper()
	master, err := os.OpenFile("/dev/ptmx", os.O_RDWR|unix.O_NOCTTY, 0)
	if err != nil {
		t.Fatalf("open a pseudo-terminal: %v", err)
	}
	t.Cleanup(func() { _ = master.Close() })
	if err := unix.IoctlSetPointerInt(int(master.Fd()), unix.TIOCSPTLCK, 0); err != nil {
		t.Fatalf("unlock the pseudo-terminal: %v", err)
	}
	n, err := unix.IoctlGetUint32(int(master.Fd()), unix.TIOCGPTN)
	if err != nil {
		t.Fatalf("name the pseudo-terminal: %v", err)
	}
	slave, err = os.OpenFile("/dev/pts/"+strconv.FormatUint(uint64(n), 10), os.O_RDWR|unix.O_NOCTTY, 0)
	if err != nil {
		t.Fatalf("open the slave of the pseudo-terminal: %v", err)
	}
	t.Cleanup(func() { _ = slave.Close() })
	return master, slave
}

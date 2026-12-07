package main

import (
	"bufio"
	"bytes"
	"context"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/execfile"
	"github.com/sjawhar/legion/daemon/internal/launcher"
	"github.com/sjawhar/legion/daemon/internal/redact"
	"github.com/sjawhar/legion/daemon/internal/shimwire"
	"github.com/sjawhar/legion/daemon/internal/testlog"
	"github.com/sjawhar/legion/daemon/internal/testwait"
)

// syncBuffer is a bytes.Buffer the launcher writes from its role goroutines while a test reads it.
type syncBuffer = testlog.Buffer

// An issue pod's one container runs `legion launcher --roles-dir <dir> --role <r>…`, the command
// the daemon's pod builder renders: one connection per role, each with the token in that role's
// own directory, the pod's uid from POD_UID as the single-role launcher always took it, and a
// log whose lines each name their role.
func TestTheLauncherCommandServesEveryRoleOfARolesDirectory(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process; it runs `legion launcher` in this process, which points the process's standard logger at the test's own stderr (podLogs).
	rolesDir := t.TempDir()
	for _, role := range []string{"tester", "reviewer"} {
		for _, name := range []string{"launcher", "private"} {
			if err := os.MkdirAll(filepath.Join(rolesDir, role, name), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(rolesDir, role, "launcher", "LAUNCHER_TOKEN"), []byte("token-"+role+"\n"), 0o400); err != nil {
			t.Fatal(err)
		}
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	// Each wait below for what the launcher does has no span of its own: its one bound is what is
	// left of the test binary's deadline less 30 s (testwait), so a launcher a loaded machine makes
	// slow passes, and one that never dials, never logs its connection or never leaves fails by name.
	if err := listener.(*net.TCPListener).SetDeadline(time.Now().Add(testwait.Bounded(t, 1<<60, 30*time.Second))); err != nil {
		t.Fatal(err)
	}
	t.Setenv("POD_UID", "pod-7")
	ctx, cancel := context.WithCancel(context.Background())
	var stdout, stderr syncBuffer
	exited := make(chan int, 1)
	go func() {
		exited <- run(ctx, []string{
			"legion", "launcher", "--connect", "tcp://" + listener.Addr().String(), "--sandbox", "legion-acme-1",
			"--roles-dir", rolesDir, "--role", "tester", "--role", "reviewer", "--stop-grace", "2s",
		}, &stdout, &stderr)
	}()

	hellos := map[string]shimwire.LauncherHello{}
	for range 2 {
		conn, err := listener.Accept()
		if err != nil {
			t.Fatalf("accept: %v; the launcher's log: %s", err, stderr.String())
		}
		t.Cleanup(func() { _ = conn.Close() })
		line, err := bufio.NewReader(conn).ReadBytes('\n')
		if err != nil {
			t.Fatal(err)
		}
		frame, err := shimwire.Decode(line)
		if err != nil {
			t.Fatal(err)
		}
		hello, ok := frame.(shimwire.LauncherHello)
		if !ok {
			t.Fatalf("first frame = %#v, want a launcher hello", frame)
		}
		hellos[hello.Role] = hello
		if err := shimwire.NewWriter(conn).WriteFrame(shimwire.LauncherHelloAck{}); err != nil {
			t.Fatal(err)
		}
	}
	for _, role := range []string{"tester", "reviewer"} {
		hello := hellos[role]
		if hello.Token != "token-"+role || hello.Sandbox != "legion-acme-1" || hello.PodUID != "pod-7" {
			t.Fatalf("role %s hello = %#v, want its own token, the sandbox and POD_UID's pod", role, hello)
		}
	}
	if !testwait.Holds(testwait.Bounded(t, 1<<60, 30*time.Second), testwait.Poll, func() bool {
		return strings.Contains(stderr.String(), "tester: launcher: connected") && strings.Contains(stderr.String(), "reviewer: launcher: connected")
	}) {
		t.Fatalf("the launcher logged %q, want each role's acknowledged hello behind its role's name", stderr.String())
	}
	cancel()
	if code := testwait.Receive(t, "the launcher's exit at the container's stop", exited); code != 0 {
		t.Fatalf("exit %d at the container's stop; stderr: %s", code, stderr.String())
	}
}

// The two forms do not mix: a roles directory holds every role's own token and private
// directory, and the controller pod's single form names one role. Each mixture is a usage error
// before anything is dialled.
func TestTheLauncherCommandRefusesAMixOfItsTwoForms(t *testing.T) {
	// Not parallel: it runs `legion launcher` in this process, which points the process's standard logger at the test's own stderr (podLogs).
	token := filepath.Join(t.TempDir(), "LAUNCHER_TOKEN")
	if err := os.WriteFile(token, []byte("token"), 0o400); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"a roles directory and a token file", []string{"--roles-dir", t.TempDir(), "--role", "tester", "--token-file", token}, "no --token-file or --private-dir"},
		{"a roles directory and a private directory", []string{"--roles-dir", t.TempDir(), "--role", "tester", "--private-dir", t.TempDir()}, "no --token-file or --private-dir"},
		{"two roles without a roles directory", []string{"--token-file", token, "--role", "tester", "--role", "reviewer", "--private-dir", t.TempDir()}, "several roles need --roles-dir"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A launcher that took the mixture would dial the unreachable daemon until its
			// context ends; the bound makes that a failure of this test, not a hung run.
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var stdout, stderr bytes.Buffer
			args := append([]string{"legion", "launcher", "--connect", "tcp://127.0.0.1:1", "--sandbox", "s", "--pod-uid", "p"}, tc.args...)
			if code := run(ctx, args, &stdout, &stderr); code != 2 || !strings.Contains(stderr.String(), tc.want) {
				t.Fatalf("exit %d, stderr %q; want 2 naming %q", code, stderr.String(), tc.want)
			}
		})
	}
}

// A word under `legion launcher` names a command of its or is a usage error naming the word, even
// when a flag the launcher does not have follows it: `launcher role-inix --generation 1` is a
// mistyped role-init, and naming --generation would send the reader to the wrong word.
func TestTheLauncherCommandRefusesAWordItDoesNotKnowByTheWord(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{
		{"role-inix"},
		{"role-inix", "--generation", "1"},
		{"--connect", "tcp://127.0.0.1:1", "role-inix", "--status-fd", "3"},
	} {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		var stdout, stderr bytes.Buffer
		code := run(ctx, append([]string{"legion", "launcher"}, args...), &stdout, &stderr)
		cancel()
		if want := `legion launcher: unknown command "role-inix" for "legion launcher"`; code != 2 || !strings.Contains(stderr.String(), want) || strings.Contains(stderr.String(), "unknown flag") {
			t.Errorf("legion launcher %q = %d, stderr %q; want 2 naming the word: %q", args, code, stderr.String(), want)
		}
	}
}

// A service account to impersonate names a session database, so the launcher told one without the
// instance, the database and the login refuses before it dials anything. A launcher that did not
// know the flag would exit 2 on its usage, and one that parsed it and dropped it would take the
// configuration for the other stores and dial the unreachable daemon until its context ends.
func TestTheLauncherCommandRefusesAServiceAccountWithoutItsSessionDatabase(t *testing.T) {
	// Not parallel: it runs `legion launcher` in this process, which points the process's standard logger at the test's own stderr (podLogs).
	token := filepath.Join(t.TempDir(), "LAUNCHER_TOKEN")
	if err := os.WriteFile(token, []byte("token"), 0o400); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := refusalContext(t)
	defer cancel()
	var stdout, stderr bytes.Buffer
	code := run(ctx, []string{
		"legion", "launcher", "--connect", "tcp://127.0.0.1:1", "--sandbox", "s", "--pod-uid", "p",
		"--token-file", token, "--role", "tester", "--private-dir", t.TempDir(),
		"--session-impersonate-service-account", "legion-sessions@example-project.iam.gserviceaccount.com",
	}, &stdout, &stderr)
	const want = "the session database is named in part: no --session-instance, no --session-database, no --session-user"
	if code != 1 || !strings.Contains(stderr.String(), want) {
		t.Fatalf("exit %d, stderr %q; want 1 naming %q", code, stderr.String(), want)
	}
}

// A writer audience needs the roles-dir form: the single-role form runs its agent in the
// container's own namespaces, where the writer token would be in the agent's view. So the
// single-role form told the four other session flags and a writer audience of the right form
// refuses before it dials anything, and names the roles-dir form. A launcher that did not know
// the flag would exit 2 on its usage, and one that parsed it and dropped it would dial the
// unreachable daemon until its context ends.
func TestTheLauncherCommandRefusesAWriterAudienceInTheSingleRoleForm(t *testing.T) {
	// Not parallel: it runs `legion launcher` in this process, which points the process's standard logger at the test's own stderr (podLogs).
	token := filepath.Join(t.TempDir(), "LAUNCHER_TOKEN")
	if err := os.WriteFile(token, []byte("token"), 0o400); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := refusalContext(t)
	defer cancel()
	var stdout, stderr bytes.Buffer
	code := run(ctx, []string{
		"legion", "launcher", "--connect", "tcp://127.0.0.1:1", "--sandbox", "s", "--pod-uid", "p",
		"--token-file", token, "--role", "controller", "--private-dir", t.TempDir(),
		"--session-instance", "example-project:us-central1:example-instance", "--session-database", "legion_sessions",
		"--session-user", "legion-sessions@example-project.iam",
		"--session-impersonate-service-account", "legion-sessions@example-project.iam.gserviceaccount.com",
		"--session-writer-audience", "//iam.googleapis.com/projects/123456789012/locations/global/workloadIdentityPools/example-pool/providers/example-provider",
	}, &stdout, &stderr)
	const want = "launcher: --session-writer-audience needs the roles-dir form (--roles-dir)"
	if code != 1 || !strings.Contains(stderr.String(), want) {
		t.Fatalf("exit %d, stderr %q; want 1 naming %q", code, stderr.String(), want)
	}
}

// A flag that means nothing without another is refused before anything is dialled or listened
// on, with exit 1 and a message naming what it lacks, which proves each flag reaches the
// launcher: one it did not know would exit 2 on its usage, and one it dropped would change the
// refusal or dial the unreachable daemon until the context ends and exit 0.
//
// The metadata endpoint is a microVM pod's alone, in either of the launcher's forms, and named
// whole: both of its flags, with --microvm, and each other mixture is refused. The controller's
// form without --microvm is refused as an issue pod's is, so the metadata flags reach that form
// too. Its acceptance with --microvm is TestMetadataIsRefusedOutsideAMicroVMPodOrNamedInPart's
// (internal/launcher), through the configuration's own check: an accepted run here would start
// the launcher, which listens on the endpoint's fixed address and names it in this process's
// environment.
//
// --test-postgres-disk tells the launcher that the test database's directory is a disk of its
// own, which means nothing without the test database: in either form, an issue pod's or the
// controller's, the flag without --test-postgres is refused. That refusal is launcher.Config's,
// read from the field the flag sets.
func TestTheLauncherCommandRefusesAFlagWithoutTheOneItNeeds(t *testing.T) {
	// Not parallel: it runs `legion launcher` in this process, which points the process's standard logger at the test's own stderr (podLogs).
	token := filepath.Join(t.TempDir(), "LAUNCHER_TOKEN")
	if err := os.WriteFile(token, []byte("token"), 0o400); err != nil {
		t.Fatal(err)
	}
	const (
		pool     = "example-project.svc.id.goog"
		provider = "https://container.googleapis.com/v1/projects/example-project/locations/example-location/clusters/example-cluster"
		disk     = "launcher: --test-postgres-disk says the test database's directory is a disk of its own: it needs --test-postgres"
	)
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"the pool alone", []string{"--roles-dir", t.TempDir(), "--role", "tester", "--microvm", "--metadata-workload-pool", pool},
			"the metadata endpoint is named in part: no --metadata-identity-provider"},
		{"the identity provider alone", []string{"--roles-dir", t.TempDir(), "--role", "tester", "--microvm", "--metadata-identity-provider", provider},
			"the metadata endpoint is named in part: no --metadata-workload-pool"},
		{"a gVisor pod", []string{"--roles-dir", t.TempDir(), "--role", "tester", "--metadata-workload-pool", pool, "--metadata-identity-provider", provider},
			"the metadata endpoint serves a microVM's pod: it needs --microvm"},
		{"the controller's form in a gVisor pod", []string{"--token-file", token, "--role", "controller", "--private-dir", t.TempDir(), "--metadata-workload-pool", pool, "--metadata-identity-provider", provider},
			"the metadata endpoint serves a microVM's pod: it needs --microvm"},
		{"the disk in an issue pod's form", []string{"--roles-dir", t.TempDir(), "--role", "tester", "--test-postgres-disk"}, disk},
		{"the disk in the controller's form", []string{"--token-file", token, "--role", "tester", "--private-dir", t.TempDir(), "--test-postgres-disk"}, disk},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := refusalContext(t)
			defer cancel()
			var stdout, stderr bytes.Buffer
			args := append([]string{"legion", "launcher", "--connect", "tcp://127.0.0.1:1", "--sandbox", "s", "--pod-uid", "p"}, tc.args...)
			if code := run(ctx, args, &stdout, &stderr); code != 1 || !strings.Contains(stderr.String(), tc.want) {
				t.Fatalf("exit %d, stderr %q; want 1 naming %q", code, stderr.String(), tc.want)
			}
		})
	}
}

// `legion launcher role-init` is the launcher's own, hidden from its usage, and refuses to run
// anywhere but as the first process of a role's new namespaces: run by hand it would otherwise
// mount a role's private view over the caller's own. Its help is read on stdout, where cobra prints
// it (newRoot), and on stderr. Every refusal, its usage's included, is a failure before the shim
// started, so it exits launcher.RoleInitSetupFailedExit, the one status the launcher reports as a
// setup failure, never the 2 a panic exits with. Run by hand in a gVisor pod's form it is no init
// of a PID namespace; with --microvm, a microVM pod's, it has no PID namespace of its own to be
// the init of, and this test process's user namespace maps no single uid as the launcher's clone
// does (0 0 4294967295 on a CI runner, 1000 0 1 in a role of an issue pod), so it refuses naming
// the launcher.
func TestRoleInitIsHiddenAndRefusesToRunOutsideARolesNamespaces(t *testing.T) {
	t.Parallel()
	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), []string{"legion", "launcher", "--help"}, &stdout, &stderr); code != 0 || !strings.Contains(stdout.String(), "Usage:") || strings.Contains(stdout.String()+stderr.String(), "role-init") {
		t.Fatalf("launcher --help: exit %d, stdout %q, stderr %q; want its usage on stdout without the hidden role-init", code, stdout.String(), stderr.String())
	}
	stderr.Reset()
	if code := run(context.Background(), []string{"legion", "launcher", "role-init", "--roles-dir", "/r", "--role", "a", "--status-fd", "3"}, &stdout, &stderr); code != launcher.RoleInitSetupFailedExit {
		t.Fatalf("role-init with no shim argv: exit %d, %q; want its usage and exit %d", code, stderr.String(), launcher.RoleInitSetupFailedExit)
	}
	stderr.Reset()
	if code := run(context.Background(), []string{"legion", "launcher", "role-init", "--no-such-flag"}, &stdout, &stderr); code != launcher.RoleInitSetupFailedExit {
		t.Fatalf("role-init with a flag it does not know: exit %d, %q; want %d", code, stderr.String(), launcher.RoleInitSetupFailedExit)
	}
	stderr.Reset()
	code := run(context.Background(), []string{"legion", "launcher", "role-init", "--roles-dir", t.TempDir(), "--role", "a", "--generation", "1", "--status-fd", "3", "--", "/bin/true"}, &stdout, &stderr)
	if code != launcher.RoleInitSetupFailedExit || !strings.Contains(stderr.String(), "role-init: not the init of a PID namespace of its own") {
		t.Fatalf("role-init outside a role's namespaces: exit %d, %q; want a refusal with exit %d", code, stderr.String(), launcher.RoleInitSetupFailedExit)
	}
	stderr.Reset()
	code = run(context.Background(), []string{"legion", "launcher", "role-init", "--roles-dir", t.TempDir(), "--role", "a", "--generation", "1", "--microvm", "--status-fd", "3", "--", "/bin/true"}, &stdout, &stderr)
	if code != launcher.RoleInitSetupFailedExit || !strings.Contains(stderr.String(), "role-init: runs only under the launcher") {
		t.Fatalf("role-init --microvm outside a role's namespaces: exit %d, %q; want a refusal naming the launcher with exit %d", code, stderr.String(), launcher.RoleInitSetupFailedExit)
	}
}

// role-init's own lines pass the URL rule, though the stderr it is handed goes to the role's shim
// as it is (newRoleInitCommand): a flag's value it cannot read, quoted in its refusal, is quoted as
// the URL rule writes it (redact.URLCredentials, read from the rule, never written out here), so a
// URL with a token in its userinfo or its query reaches the launcher's log with neither.
func TestRoleInitsOwnLinesPrintNoCredentialAURLCarries(t *testing.T) {
	t.Parallel()
	const token = "FAKEtok3nZQ9x"
	for _, value := range []string{
		"https://legion-reader:" + token + "@d.example/status",
		"https://d.example/status?token=" + token,
	} {
		var stdout, stderr bytes.Buffer
		code := run(context.Background(), []string{"legion", "launcher", "role-init", "--status-fd", value}, &stdout, &stderr)
		printed := stdout.String() + stderr.String()
		shown := strings.ReplaceAll(printed, token, "<the token>")
		if code != launcher.RoleInitSetupFailedExit {
			t.Errorf("role-init --status-fd <a URL> = exit %d, %q; want %d", code, shown, launcher.RoleInitSetupFailedExit)
		}
		if strings.Contains(printed, token) {
			t.Errorf("role-init printed the token its flag's value carries: %s", shown)
		}
		if strings.Contains(printed, "legion-reader") {
			t.Errorf("role-init printed the user name its flag's value carries: %s", shown)
		}
		if want := redact.URLCredentials(`"` + value + `"`); !strings.Contains(stderr.String(), want) {
			t.Errorf("role-init printed %q, want it to quote the value as %s", shown, want)
		}
	}
}

// `legion launcher volume-trim-delete` is the launcher's second hidden subcommand, the deleter
// one sweep of the pod's cache trimmer makes its removals through. It takes every directory it
// covers — the roles directory, the directory the container mounts the home's volumes under and
// the home, which the trimmer passes it as role-init is given them — and it refuses to run
// anywhere but where the trimmer starts it: run by hand it holds no descriptor of the volume, and
// a flag it does not know would end it with its usage and exit 2 instead of the refusal below. It
// is no init of a PID namespace of its own in a gVisor pod's form, and with --microvm this test
// process's user namespace maps no single uid as the launcher's clone does, which it refuses
// naming the launcher. Its help is read on stdout, where cobra prints it (newRoot), and on stderr.
// The command line the launcher itself writes, with all four directories of the cover, is the
// case after this one.
func TestVolumeTrimDeleteIsHiddenAndTakesEveryDirectoryItCovers(t *testing.T) {
	t.Parallel()
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"legion", "launcher", "--help"}, &stdout, &stderr)
	if code != 0 || !strings.Contains(stdout.String(), "Usage:") || strings.Contains(stdout.String()+stderr.String(), "volume-trim-delete") {
		t.Fatalf("launcher --help: exit %d, stdout %q, stderr %q; want its usage on stdout without the hidden volume-trim-delete", code, stdout.String(), stderr.String())
	}
	covered := []string{
		"legion", "launcher", "volume-trim-delete",
		"--roles-dir", "/var/run/legion/roles", "--home-mounts", "/var/run/legion/home", "--home", "/home/legion",
	}
	stderr.Reset()
	code = run(context.Background(), covered, &stdout, &stderr)
	if code != 1 || !strings.Contains(stderr.String(), "volume-trim-delete: not the init of a PID namespace of its own") {
		t.Fatalf("volume-trim-delete outside its own namespaces: exit %d, %q; want exit 1 and that refusal, with every directory it covers taken as a flag", code, stderr.String())
	}
	stderr.Reset()
	code = run(context.Background(), append(covered, "--microvm"), &stdout, &stderr)
	if code != 1 || !strings.Contains(stderr.String(), "volume-trim-delete: runs only under the launcher") {
		t.Fatalf("volume-trim-delete --microvm outside its own namespaces: exit %d, %q; want exit 1 and a refusal naming the launcher", code, stderr.String())
	}
}

// The command line the launcher runs its deleter with is read by `legion launcher
// volume-trim-delete` whole: every flag the trimmer writes for the pod's cover and, in a microVM
// pod, --microvm (launcher.VolumeTrimDeleteArgv, which answers what trimDeleteLaunch builds) is
// one cobra reads for that command, so the words after `launcher volume-trim-delete` reach the
// refusal of a process run by hand, exit 1: a gVisor pod's deleter is not the init of a PID
// namespace of its own, and a microVM pod's refuses naming the launcher, which it does only once
// it has read --microvm. A flag the command does not register would end it with its usage and exit
// 2, and every sweep of the pod would then delete nothing. The launcher package reads the same
// command line back with RoleCoverFlags on a flag.FlagSet
// (TestTheDeletersCommandLineNamesEveryDirectoryItCovers); this case reads it through the command
// itself.
func TestTheLaunchersCommandLineForItsDeleterIsOneVolumeTrimDeleteReads(t *testing.T) {
	t.Parallel()
	cover := launcher.RoleCover{
		RolesDir: "/var/run/legion/roles", Home: "/home/legion",
		HomeMounts: "/var/run/legion/home", FixedRoot: "/var/run/legion",
	}
	for _, tc := range []struct {
		name    string
		microVM bool
		refusal string
	}{
		{"a gVisor pod", false, "volume-trim-delete: not the init of a PID namespace of its own"},
		{"a microVM pod", true, "volume-trim-delete: runs only under the launcher"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			argv, err := launcher.VolumeTrimDeleteArgv(cover, tc.microVM)
			if err != nil {
				t.Fatal(err)
			}
			if len(argv) < 3 || argv[1] != "launcher" || argv[2] != launcher.VolumeTrimDeleteSubcommand {
				t.Fatalf("the launcher runs its deleter as %q, want this binary's launcher %s", argv, launcher.VolumeTrimDeleteSubcommand)
			}
			var stdout, stderr bytes.Buffer
			code := run(context.Background(), append([]string{"legion", "launcher", launcher.VolumeTrimDeleteSubcommand}, argv[3:]...), &stdout, &stderr)
			if code != 1 || !strings.Contains(stderr.String(), tc.refusal) {
				t.Fatalf("legion launcher volume-trim-delete %q, the launcher's own command line: exit %d, %q; want exit 1 and the refusal %q, every flag read", argv[3:], code, stderr.String(), tc.refusal)
			}
		})
	}
}

// The command line the launcher runs a generation's role-init with (launcher.RoleInitArgv, which
// answers what roleInitLaunch builds) is read by `legion launcher role-init` back to the very
// configuration it was written from, in a microVM pod, with --microvm, as in a gVisor pod, without
// it: the cover, the role, the generation, the status descriptor, the shim's argv after `--` and
// the sandbox. A flag the writer drops or the command does not register would start every role of
// the pod in the other sandbox's namespaces, or end it with role-init's usage. The command is the
// one `legion launcher role-init` runs, handed a stand-in for launcher.RoleInit that records what
// it is given and sets nothing up (newRoleInitCommandRunning).
func TestTheLaunchersCommandLineForRoleInitIsOneRoleInitReads(t *testing.T) {
	t.Parallel()
	for _, microVM := range []bool{false, true} {
		t.Run(map[bool]string{false: "a gVisor pod", true: "a microVM pod"}[microVM], func(t *testing.T) {
			written := launcher.RoleInitConfig{
				RoleCover: launcher.RoleCover{
					RolesDir: "/var/run/legion/roles", Home: "/home/legion",
					HomeMounts: "/var/run/legion/home", FixedRoot: "/var/run/legion",
				},
				Role: "tester", Generation: 7, StatusFD: 3, MicroVM: microVM,
				Argv: []string{"legion", "worker-shim", "--connect", "tcp://127.0.0.1:1", "--", "omp"},
			}
			argv, err := launcher.RoleInitArgv(written)
			if err != nil {
				t.Fatal(err)
			}
			if len(argv) < 3 || argv[1] != "launcher" || argv[2] != launcher.RoleInitSubcommand {
				t.Fatalf("the launcher runs role-init as %q, want this binary's launcher %s", argv, launcher.RoleInitSubcommand)
			}
			var read *launcher.RoleInitConfig
			var stdout, stderr bytes.Buffer
			cmd := newRoleInitCommandRunning(&stdout, &stderr, func(_ context.Context, cfg launcher.RoleInitConfig) error {
				read = &cfg
				return nil
			})
			cmd.SetArgs(argv[3:])
			cmd.SetOut(&stdout)
			cmd.SetErr(&stderr)
			if err := cmd.ExecuteContext(context.Background()); err != nil || read == nil {
				t.Fatalf("legion launcher role-init %q, the launcher's own command line: %v, %q; want it read whole and handed on", argv[3:], err, stderr.String())
			}
			got := *read
			got.Stdout, got.Stderr = nil, nil
			if !reflect.DeepEqual(got, written) {
				t.Errorf("legion launcher role-init %q read back as %+v, want the configuration it was written from, %+v", argv[3:], got, written)
			}
		})
	}
}

// The command line the launcher runs its workspace read with is read by `legion launcher
// workspace-read` whole (launcher.WorkspaceReadArgv, which answers what workspaceReadLaunch
// builds): the cover, in a microVM pod --microvm, the all-head scope, each merged head the read
// leaves out, the issue, the workspace and the budget all reach the refusal of a process run by
// hand, exit 1: a gVisor pod's read is not the init of a PID namespace of its own, and a microVM
// pod's refuses naming the launcher, which it does only once it has read --microvm. A flag the
// command did not register would end it with its usage. `legion launcher --help` does not offer it.
// The control is a workspace given as a relative path, a budget of none and a merged head that is
// no commit id, each refused by name before that check, so the flags are read and not merely
// parsed past.
func TestTheLaunchersCommandLineForItsWorkspaceReadIsOneWorkspaceReadReads(t *testing.T) {
	t.Parallel()
	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), []string{"legion", "launcher", "--help"}, &stdout, &stderr); code != 0 || strings.Contains(stdout.String()+stderr.String(), launcher.WorkspaceReadSubcommand) {
		t.Fatalf("launcher --help: exit %d, stdout %q, stderr %q; want its usage without the hidden %s", code, stdout.String(), stderr.String(), launcher.WorkspaceReadSubcommand)
	}
	cover := launcher.RoleCover{
		RolesDir: "/var/run/legion/roles", Home: "/home/legion",
		HomeMounts: "/var/run/legion/home", FixedRoot: "/var/run/legion",
	}
	mergedHeads := []string{strings.Repeat("a", 40), strings.Repeat("b", 40)}
	for _, mode := range []struct {
		name    string
		microVM bool
		refusal string
	}{
		{"a gVisor pod", false, "workspace-read: not the init of a PID namespace of its own"},
		{"a microVM pod", true, "workspace-read: runs only under the launcher"},
	} {
		t.Run(mode.name, func(t *testing.T) {
			argv, err := launcher.WorkspaceReadArgv(cover, mode.microVM, "/legion/workspaces/acme/widgets/acme-4", "ACME-4", 2*time.Minute, true, mergedHeads)
			if err != nil {
				t.Fatal(err)
			}
			if len(argv) < 3 || argv[1] != "launcher" || argv[2] != launcher.WorkspaceReadSubcommand {
				t.Fatalf("the launcher runs its workspace read as %q, want this binary's launcher %s", argv, launcher.WorkspaceReadSubcommand)
			}
			for _, head := range mergedHeads {
				if !slices.Contains(argv, head) {
					t.Fatalf("the launcher runs its workspace read as %q, which names no merged head %s", argv, head)
				}
			}
			for _, tc := range []struct {
				name, says string
				args       []string
			}{
				{"the launcher's own command line", mode.refusal, argv[3:]},
				{"a relative workspace", `workspace-read: the workspace "acme-4" is no absolute path`,
					append(slices.Clone(argv[3:len(argv)-4]), "--workspace", "acme-4", "--budget-ms", "1000")},
				{"no budget", "workspace-read: the budget 0s is no budget",
					append(slices.Clone(argv[3:len(argv)-4]), "--workspace", "/legion/workspaces/acme/widgets/acme-4")},
				{"a merged head that is no commit id", `workspace-read: the merged head "main" is not a commit id`,
					append(slices.Clone(argv[3:]), "--"+launcher.MergedHeadFlag, "main")},
			} {
				var stdout, stderr bytes.Buffer
				code := run(context.Background(), append([]string{"legion", "launcher", launcher.WorkspaceReadSubcommand}, tc.args...), &stdout, &stderr)
				if code != 1 || !strings.Contains(stderr.String(), tc.says) || stdout.Len() != 0 {
					t.Errorf("%s (%q): exit %d, stdout %q, stderr %q; want exit 1, %q and no answer", tc.name, tc.args, code, stdout.String(), stderr.String(), tc.says)
				}
			}
		})
	}
}

// The command line the launcher runs its pack's init with is read by `legion launcher pack-refs`
// whole (launcher.PackRefsArgv, which answers what packLaunch builds): the cover, the reviews
// directory, the clone, the status descriptor and git's argv after -- all reach the refusal of a
// process that is not the init of a PID namespace of its own, where a flag the command did not
// register would end it with its usage, and a microVM pod's, with --microvm, reaches the refusal
// naming the launcher, which it makes only once it has read --microvm. Every refusal is a failure
// before git started, so each exits launcher.PackRefsSetupFailedExit, the one status the launcher
// reads as a pack that did not start. `legion launcher --help` does not offer it. The controls are
// the launcher's own command lines for a reviews directory or a clone given as a relative path, a
// status descriptor of none and no git argv, each refused by name before that check, so every flag
// and the argv are read and not merely parsed past.
func TestTheLaunchersCommandLineForItsPackIsOnePackRefsReads(t *testing.T) {
	t.Parallel()
	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), []string{"legion", "launcher", "--help"}, &stdout, &stderr); code != 0 || strings.Contains(stdout.String()+stderr.String(), launcher.PackRefsSubcommand) {
		t.Fatalf("launcher --help: exit %d, stdout %q, stderr %q; want its usage without the hidden %s", code, stdout.String(), stderr.String(), launcher.PackRefsSubcommand)
	}
	pack := launcher.PackRefsConfig{
		RoleCover: launcher.RoleCover{
			RolesDir: "/var/run/legion/roles", Home: "/home/legion",
			HomeMounts: "/var/run/legion/home", FixedRoot: "/var/run/legion",
		},
		ReviewsDir: "/legion/reviews",
		Clone:      "/legion/repos/github.com/acme/widgets", StatusFD: 3,
		Argv: []string{"git", "--git-dir=/legion/repos/github.com/acme/widgets/.git", "--no-pager", "pack-refs", "--include", "refs/jj/*"},
	}
	relativeReviews, relativeClone, noStatus, noGit, microVM := pack, pack, pack, pack, pack
	relativeReviews.ReviewsDir, relativeClone.Clone, noStatus.StatusFD, noGit.Argv, microVM.MicroVM = "reviews", "widgets", 0, nil, true
	for _, tc := range []struct {
		name, says string
		cfg        launcher.PackRefsConfig
	}{
		{"the launcher's own command line", "pack-refs: not the init of a PID namespace of its own", pack},
		{"a microVM pod's command line", "pack-refs: runs only under the launcher", microVM},
		{"a relative reviews directory", `pack-refs: the reviews directory "reviews" is no absolute path`, relativeReviews},
		{"a relative clone", `pack-refs: the clone "widgets" is no absolute path`, relativeClone},
		{"no status descriptor", "pack-refs: status descriptor 0 is not one the launcher passes", noStatus},
		{"no git argv", "usage: legion launcher pack-refs", noGit},
	} {
		argv, err := launcher.PackRefsArgv(tc.cfg)
		if err != nil {
			t.Fatal(err)
		}
		if len(argv) < 3 || argv[1] != "launcher" || argv[2] != launcher.PackRefsSubcommand {
			t.Fatalf("the launcher runs its pack's init as %q, want this binary's launcher %s", argv, launcher.PackRefsSubcommand)
		}
		stdout.Reset()
		stderr.Reset()
		code := run(context.Background(), append([]string{"legion", "launcher", launcher.PackRefsSubcommand}, argv[3:]...), &stdout, &stderr)
		if code != launcher.PackRefsSetupFailedExit || !strings.Contains(stderr.String(), tc.says) || stdout.Len() != 0 {
			t.Errorf("%s (%q): exit %d, stdout %q, stderr %q; want exit %d, %q and nothing on stdout", tc.name, argv[3:], code, stdout.String(), stderr.String(), launcher.PackRefsSetupFailedExit, tc.says)
		}
	}
}

// Every line the launcher writes passes the URL rule. A far side at --connect that is no daemon
// answers the hello with a line that is no frame, which the launcher quotes in the line that says
// the connection failed: in the controller pod's container on the launcher's own stderr, in an
// issue pod's behind the role's name. There the test database's script also writes a DSN with a
// user name and a query, which the launcher copies into the container's log behind the script's
// name. And a --token-file the launcher cannot read is quoted in its refusal. Each line is the
// line as the URL rule writes it (redact.URLCredentials, read from the rule, never written out
// here), and no user name or query reaches the container's log.
func TestTheLauncherCommandWritesNoURLCredentials(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process; it runs `legion launcher` in this process, which points the process's standard logger at the test's own stderr (podLogs).
	const farSide = "moved to https://legion-reader@d.example/launch?token=planted-query-token-4"
	connect := notADaemon(t, farSide)
	token := filepath.Join(t.TempDir(), "LAUNCHER_TOKEN")
	if err := os.WriteFile(token, []byte("token"), 0o400); err != nil {
		t.Fatal(err)
	}
	rolesDir := t.TempDir()
	for _, name := range []string{"launcher", "private"} {
		if err := os.MkdirAll(filepath.Join(rolesDir, "tester", name), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(rolesDir, "tester", "launcher", "LAUNCHER_TOKEN"), []byte("token-tester\n"), 0o400); err != nil {
		t.Fatal(err)
	}
	// The test database's script, first on PATH: it names a server that does not answer, by a DSN
	// with a user name and a query, and fails.
	const dsnLine = "the test database at postgresql://legion-reader@127.0.0.1:5433/legion_test?token=planted-query-token-5 does not answer"
	bin := t.TempDir()
	script := "#!/bin/sh\necho '" + dsnLine + "'\nexit 1\n"
	if err := execfile.Write(filepath.Join(bin, "legion-testpg"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	const notAFrame = `hello acknowledgement: shimwire: line is not a JSON object: "` + farSide + `"`
	const tokenFile = "https://legion-reader@d.example/token?token=planted-query-token-6"
	for _, tc := range []struct {
		name string
		args []string
		// until is what stderr holds once every line under test is written, after which the
		// container is stopped; "" for a refusal, which ends the command by itself.
		until string
		code  int
		// shown is each line as the log must show it; planted is each query's token.
		shown, planted []string
	}{
		{
			name:    "the controller pod's container",
			args:    []string{"--connect", connect, "--token-file", token, "--role", "controller", "--private-dir", t.TempDir()},
			until:   "launcher: daemon connection:",
			shown:   []string{redact.URLCredentials("launcher: daemon connection: " + notAFrame)},
			planted: []string{"planted-query-token-4"},
		},
		{
			name:  "an issue pod's container",
			args:  []string{"--connect", connect, "--roles-dir", rolesDir, "--role", "tester", "--test-postgres"},
			until: "tester: launcher: daemon connection:",
			shown: []string{
				redact.URLCredentials("tester: launcher: daemon connection: " + notAFrame),
				redact.URLCredentials("legion-testpg: " + dsnLine),
			},
			planted: []string{"planted-query-token-4", "planted-query-token-5"},
		},
		{
			name:    "a token file it cannot read",
			args:    []string{"--connect", connect, "--token-file", tokenFile, "--role", "controller", "--private-dir", t.TempDir()},
			code:    1,
			shown:   []string{redact.URLCredentials("launcher: token file " + tokenFile + ": open " + tokenFile + ": no such file")},
			planted: []string{"planted-query-token-6"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var stdout, stderr syncBuffer
			exited := make(chan int, 1)
			go func() {
				exited <- run(ctx, append([]string{"legion", "launcher", "--sandbox", "s", "--pod-uid", "p", "--stop-grace", "2s"}, tc.args...), &stdout, &stderr)
			}()
			// The log and the exit are each waited for with no span of their own (testwait), so a
			// launcher a loaded machine makes slow passes and one that never gets there fails by
			// name before the test binary's deadline.
			if tc.until != "" {
				if !testwait.Holds(testwait.Bounded(t, 1<<60, 30*time.Second), testwait.Poll, func() bool { return strings.Contains(stderr.String(), tc.until) }) {
					t.Fatalf("the launcher logged %q, want %q", stderr.String(), tc.until)
				}
				cancel()
			}
			code := testwait.Receive(t, "the launcher's exit", exited)
			logged := stdout.String() + stderr.String()
			if code != tc.code {
				t.Fatalf("exit %d, want %d; the launcher wrote %q", code, tc.code, logged)
			}
			for _, want := range tc.shown {
				if !strings.Contains(logged, want) {
					t.Errorf("the launcher wrote %q, want %q", logged, want)
				}
			}
			for _, credential := range append([]string{"legion-reader"}, tc.planted...) {
				if strings.Contains(logged, credential) {
					t.Errorf("the launcher wrote %q, which holds %q", logged, credential)
				}
			}
		})
	}
}

// A line the launcher quotes is cut to 80 runes (shimwire.Decode's refusal of a line that is no
// frame). A cut made before the URL rule would stop inside a URL's userinfo, before its "@", where
// the rule finds no userinfo in what is left and keeps the start of the user name and the password
// as the URL's host. The launcher writes no part of either.
func TestTheLauncherCommandWritesNoPartOfAUserinfoCutBeforeItsAt(t *testing.T) {
	// Not parallel: it runs `legion launcher` in this process, which points the process's standard logger at the test's own stderr (podLogs).
	// The user name and the password go into the URL as the other tests of this package build one,
	// so the pre-push leak check reads no credential in the source. The line's first 80 runes end
	// inside the password, before the "@".
	const user, pass = "legion-reader", "demopass-not-a-secret-48c1-48c1-48c1-48c1-48c1-48c1"
	connect := notADaemon(t, strings.Replace("moved to https://d.example/launch", "://", "://"+user+":"+pass+"@", 1))
	token := filepath.Join(t.TempDir(), "LAUNCHER_TOKEN")
	if err := os.WriteFile(token, []byte("token"), 0o400); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var stdout, stderr syncBuffer
	exited := make(chan int, 1)
	go func() {
		exited <- run(ctx, []string{"legion", "launcher", "--sandbox", "s", "--pod-uid", "p", "--stop-grace", "2s",
			"--connect", connect, "--token-file", token, "--role", "controller", "--private-dir", t.TempDir()}, &stdout, &stderr)
	}()
	// The log and the exit are each waited for with no span of their own (testwait), so a launcher
	// a loaded machine makes slow passes and one that never gets there fails by name before the
	// test binary's deadline.
	if !testwait.Holds(testwait.Bounded(t, 1<<60, 30*time.Second), testwait.Poll, func() bool {
		return strings.Contains(stderr.String(), "launcher: daemon connection:")
	}) {
		t.Fatalf("the launcher logged %q, want its failed daemon connection", stderr.String())
	}
	cancel()
	testwait.Receive(t, "the launcher's exit", exited)
	logged := stdout.String() + stderr.String()
	for _, credential := range []string{user, pass[:12]} {
		if strings.Contains(logged, credential) {
			t.Errorf("the launcher wrote %q, which holds %q", logged, credential)
		}
	}
}

// refusalContext is the context of a launcher run that must refuse what launcher.Run refuses. The
// command writes that refusal only while its context is live: an error once the context has ended
// is the container's stop, which exits 0 (newLauncherCommand). So the context has no span of its
// own, which a refusal a loaded machine makes slow would outlast; its one bound is what is left of
// the test binary's deadline less 30 s (testwait.Bounded), so a launcher that dials the unreachable
// daemon instead of refusing still ends, and the row fails naming the refusal it wanted.
func refusalContext(t *testing.T) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), testwait.Bounded(t, 1<<60, 30*time.Second))
}

// notADaemon is a far side at a launcher's --connect that is no daemon: it answers every hello
// with answer, a line that is no frame, and hangs up. It answers the tcp:// address to dial.
func notADaemon(t *testing.T, answer string) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				if _, err := bufio.NewReader(conn).ReadBytes('\n'); err == nil {
					_, _ = conn.Write([]byte(answer + "\n"))
				}
			}()
		}
	}()
	return "tcp://" + listener.Addr().String()
}

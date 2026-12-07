package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/sjawhar/legion/daemon/internal/launcher"
	"github.com/sjawhar/legion/daemon/internal/ompsessions"
	"github.com/sjawhar/legion/daemon/internal/redact"
)

// newLauncherCommand has no workflow policy.
func newLauncherCommand(stdout, stderr io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:    "launcher --connect tcp://host:port --sandbox <name> [--pod-uid <uid>] [--stop-grace <duration>] [--test-postgres [--test-postgres-disk]] [--microvm [--metadata-workload-pool <project>.svc.id.goog --metadata-identity-provider <url>]] [--session-instance <project:region:instance> --session-database <name> --session-user <login> [--session-impersonate-service-account <email> [--session-writer-audience <audience>]]] (--roles-dir <dir> --role <role> [--role <role>…] | --token-file <path> --role <role> --private-dir <dir>)",
		Short:  "PID 1 of an issue pod's roles container or the controller's pod: starts and stops each role's worker-shim on the daemon's command",
		Hidden: true,
	}
	wordFirst(cmd)
	flags := cmd.Flags()
	connect := flags.String("connect", "", "the daemon launcher stream: tcp://host:port")
	tokenFile := flags.String("token-file", "", "the role-private launcher token file (the controller pod's one role)")
	sandbox := flags.String("sandbox", "", "the issue Sandbox name")
	roles := flags.StringArray("role", nil, "a role this launcher serves; repeated with --roles-dir for an issue pod's roles")
	rolesDir := flags.String("roles-dir", "", "an issue pod's container-level per-slot root: each slot's launcher token, gh bundle and private, state and agent-secrets directories under <dir>/<slot>, a slot being named for the agent that runs in it")
	podUID := flags.String("pod-uid", os.Getenv("POD_UID"), "the current Kubernetes pod UID (POD_UID by default)")
	privateDir := flags.String("private-dir", "", "the controller container's own memory-backed directory for each generation's credentials")
	stopGrace := flags.Duration("stop-grace", 0, "container shutdown grace (30s when unset)")
	sessionInstance := flags.String("session-instance", "", "the Cloud SQL instance holding the session database: project:region:instance")
	sessionDatabase := flags.String("session-database", "", "the session database in that instance")
	sessionUser := flags.String("session-user", "", "the IAM login this pod signs in to the session database as")
	sessionAccount := flags.String("session-impersonate-service-account", "", "the Google service account the session proxy impersonates and signs in as, with this pod's own credentials or, with --session-writer-audience, with the launcher's writer token; optional, and given only with the three other session flags")
	sessionWriterAudience := flags.String("session-writer-audience", "", "the audience of the session writer token that only this launcher reads, a workload identity provider's full resource name: the session proxy exchanges that token to impersonate the service account, in place of this pod's own credentials, and admits only this launcher and the generation's agent; optional, and given only with the four other session flags and --roles-dir")
	testPostgres := flags.Bool("test-postgres", false, "serve the pod's own PostgreSQL for tests from the worker image's legion-testpg, before any role starts and again whenever its postmaster exits (an issue pod's container, with --roles-dir)")
	testPostgresDisk := flags.Bool("test-postgres-disk", false, "the test database's directory is a disk of its own (runtime.kubernetes.test_postgres_disk), whose free bytes are the cluster's alone; given only with --test-postgres")
	microVM := flags.Bool(launcher.MicroVMFlag, false, launcher.MicroVMFlagUsage)
	metadataPool := flags.String("metadata-workload-pool", "", "serve the pod-local metadata endpoint of a microVM pod's container, with --microvm, for this Workload Identity pool, <project>.svc.id.goog, given with --metadata-identity-provider")
	metadataProvider := flags.String("metadata-identity-provider", "", "the cluster's identity provider the metadata endpoint exchanges the pod's ServiceAccount token with: https://container.googleapis.com/v1/projects/<project>/locations/<location>/clusters/<cluster>")
	cmd.RunE = runs(func(ctx context.Context, _ []string) int {
		defer podLogs(stderr)()
		cfg := launcher.Config{
			Connect: *connect, Sandbox: *sandbox, PodUID: *podUID, StopGrace: *stopGrace,
			Stdout: stdout, Stderr: stderr, MicroVM: *microVM,
			// Set in either form, so a disk given without the test database is refused rather
			// than dropped.
			TestPostgresDisk: *testPostgresDisk,
			SessionDatabase: ompsessions.Database{
				Instance: *sessionInstance, Name: *sessionDatabase, User: *sessionUser, ImpersonateServiceAccount: *sessionAccount,
				WriterAudience: *sessionWriterAudience,
			},
		}
		// Either metadata flag names the endpoint, so one given without the other is refused, as
		// are both outside a microVM pod.
		if *metadataPool != "" || *metadataProvider != "" {
			cfg.Metadata = &launcher.MetadataConfig{WorkloadPool: *metadataPool, IdentityProvider: *metadataProvider}
		}
		if *rolesDir != "" {
			cfg.RolesDir, cfg.Roles, cfg.TestPostgres = *rolesDir, *roles, *testPostgres
			if *tokenFile != "" || *privateDir != "" {
				fmt.Fprintln(stderr, "launcher: --roles-dir holds every role's own launcher token and private directory: no --token-file or --private-dir")
				return 2
			}
		} else if *testPostgres {
			// The controller's pod runs no tests, and its container is not where the server belongs.
			fmt.Fprintln(stderr, "launcher: --test-postgres is an issue pod's container: it needs --roles-dir")
			return 2
		} else {
			if len(*roles) > 1 {
				fmt.Fprintln(stderr, "launcher: several roles need --roles-dir, which holds each one's own token and private directory")
				return 2
			}
			if len(*roles) == 1 {
				cfg.Role = (*roles)[0]
			}
			token, err := os.ReadFile(*tokenFile)
			if err != nil {
				printRefusal(stderr, "launcher", fmt.Errorf("token file %s: %w", *tokenFile, err))
				return 1
			}
			cfg.Token, cfg.PrivateDir = strings.TrimSpace(string(token)), *privateDir
		}
		if err := launcher.Run(ctx, cfg); err != nil && ctx.Err() == nil {
			// Run's error names itself (`launcher: …`), so it is written as it is, through the
			// URL rule.
			fmt.Fprintln(stderr, redact.URLCredentials(err.Error()))
			return 1
		}
		return 0
	})
	cmd.AddCommand(newRoleInitCommand(stdout, stderr), newVolumeTrimDeleteCommand(stdout, stderr), newWorkspaceReadCommand(stdout, stderr), newPackRefsCommand(stdout, stderr))
	return cmd
}

const roleInitUsage = "usage: legion launcher role-init --roles-dir <dir> --role <role> --generation <n> [--home <dir>] [--home-mounts <dir>] [--fixed-root <dir>] [--microvm] --status-fd <n> -- <shim argv…>"

// A failure before the shim started exits launcher.RoleInitSetupFailedExit, the one status the
// launcher reports as a setup failure. Role-init's own lines pass the URL rule; stderr itself goes
// to the role's shim as that child's own stream.
func newRoleInitCommand(stdout, stderr io.Writer) *cobra.Command {
	return newRoleInitCommandRunning(stdout, stderr, launcher.RoleInit)
}

// roleInit is launcher.RoleInit, but in the test that reads the configuration back from the
// launcher's own command line, where nothing may set a role's namespaces up.
func newRoleInitCommandRunning(stdout, stderr io.Writer, roleInit func(context.Context, launcher.RoleInitConfig) error) *cobra.Command {
	own := redact.Writer(stderr)
	cmd := &cobra.Command{
		Use:    strings.TrimPrefix(roleInitUsage, "usage: legion launcher "),
		Short:  "the init of one role generation's namespaces (the launcher runs it, never a person)",
		Hidden: true,
	}
	flags := cmd.Flags()
	// The cover is registered from the one table the deleter's own flags are registered from too,
	// so neither command can be given a directory the other is not.
	cover := launcher.RoleCoverFlags(flags)
	microVM := flags.Bool(launcher.MicroVMFlag, false, launcher.MicroVMFlagUsage)
	role := flags.String("role", "", "the role whose namespaces this process is the init of")
	generation := flags.Uint64("generation", 0, "the generation this role-init runs, which names its own overlay work directory")
	statusFD := flags.Int("status-fd", 0, "the descriptor to report the shim's own wait status on")
	// A role-init the launcher started with flags it cannot read failed before its shim as much as
	// one whose mounts failed, so it exits the same status; only --help, which nothing runs, exits 0.
	cmd.SetFlagErrorFunc(func(_ *cobra.Command, err error) error {
		fmt.Fprintf(own, "legion launcher role-init: %v\n%s\n", err, roleInitUsage)
		return exitCode(launcher.RoleInitSetupFailedExit)
	})
	cmd.RunE = runs(func(ctx context.Context, args []string) int {
		argv, err := afterDash(cmd, args)
		if err != nil || len(argv) == 0 {
			if err != nil {
				fmt.Fprintf(own, "legion launcher role-init: %v\n", err)
			}
			fmt.Fprintln(own, roleInitUsage)
			return launcher.RoleInitSetupFailedExit
		}
		if err := roleInit(ctx, launcher.RoleInitConfig{
			RoleCover: cover(), Role: *role, Generation: *generation, StatusFD: *statusFD,
			Argv: argv, MicroVM: *microVM, Stdout: stdout, Stderr: stderr,
		}); err != nil {
			fmt.Fprintln(own, err)
			return launcher.RoleInitSetupFailedExit
		}
		return 0
	})
	return cmd
}

const volumeTrimDeleteUsage = "usage: legion launcher volume-trim-delete --roles-dir <dir> [--home <dir>] [--home-mounts <dir>] [--fixed-root <dir>] [--microvm] (the cache trimmer's own deleter, which the launcher starts: run by hand, it refuses unless it is the init of a PID namespace of its own, or with --microvm unless it runs in the one-uid user namespace the launcher's clone makes)"

// The deleter reads one request per line on its standard input and answers one line on its standard
// output. Run by hand, the refusal its usage names is the whole of its check, so a person who makes
// it PID 1, or with --microvm runs it under `unshare --user --map-root-user --mount`, gets a
// deleter that runs. It gains nothing by that: it holds only the descriptors that person handed it,
// and its namespaces give it no privilege outside them, so what it can remove is what the uid that
// started it could remove anyway. It reads no context: the cache trimmer's sweep ends it by closing
// the requests, and kills it if it outlives the grace. Its own lines pass the URL rule; stdout
// carries its answers to the sweep as written.
func newVolumeTrimDeleteCommand(stdout, stderr io.Writer) *cobra.Command {
	stderr = redact.Writer(stderr)
	cmd := &cobra.Command{
		Use:    strings.TrimPrefix(volumeTrimDeleteUsage, "usage: legion launcher "),
		Short:  "the cache trimmer's deleter, which one sweep makes its removals through (the launcher runs it, never a person)",
		Hidden: true,
		Args:   noArguments,
	}
	// The same registration role-init makes, so the deleter is told the cover whole.
	cover := launcher.RoleCoverFlags(cmd.Flags())
	microVM := cmd.Flags().Bool(launcher.MicroVMFlag, false, launcher.MicroVMFlagUsage)
	cmd.RunE = runs(func(context.Context, []string) int {
		if err := launcher.VolumeTrimDelete(cover(), *microVM, os.Stdin, stdout); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	})
	return cmd
}

const workspaceReadUsage = "usage: legion launcher workspace-read --roles-dir <dir> [--home <dir>] [--home-mounts <dir>] [--fixed-root <dir>] [--microvm] [--all-heads] [--merged-head <id>]... [--issue <key>] --workspace <dir> --budget-ms <n> (the launcher's own read of the issue's workspace, which the launcher starts: run by hand, it refuses unless it is the init of a PID namespace of its own, or with --microvm unless it runs in the one-uid user namespace the launcher's clone makes)"

// The read runs in a namespace of its own where the roles directory, with every role's launcher
// token, and the volume's reviews directory beside the workspace are each an empty filesystem of
// its own, and each jj runs in the role's own user namespace nested in it, where those covers are
// locked, so no program a configuration names that jj runs reads what no role may or writes the
// reviewer's clone. Its own lines pass the URL rule; stdout carries its answer to the launcher as
// written.
func newWorkspaceReadCommand(stdout, stderr io.Writer) *cobra.Command {
	stderr = redact.Writer(stderr)
	cmd := &cobra.Command{
		Use:    strings.TrimPrefix(workspaceReadUsage, "usage: legion launcher "),
		Short:  "the launcher's read of the issue's workspace, in a namespace of its own (the launcher runs it, never a person)",
		Hidden: true,
		Args:   noArguments,
	}
	// The same registration role-init and the deleter make, so the read is told the cover whole.
	cover := launcher.RoleCoverFlags(cmd.Flags())
	microVM := cmd.Flags().Bool(launcher.MicroVMFlag, false, launcher.MicroVMFlagUsage)
	issue := cmd.Flags().String("issue", "", "the issue whose tasks' working copies, beside its workspace, the read records first")
	dir := cmd.Flags().String("workspace", "", "the issue's workspace to read, an absolute path")
	budget := cmd.Flags().Int64("budget-ms", 0, "the read's budget in milliseconds, which its jj commands hold")
	allHeads := cmd.Flags().Bool("all-heads", false, "read every head of the disk, as a pod a project's pause holds unused needs, in place of the read a role's shim makes")
	mergedHeads := cmd.Flags().StringArray(launcher.MergedHeadFlag, nil, "the final head of one of the issue's merged pull requests, a commit id, which the read leaves out with its ancestors; repeated for each")
	cmd.RunE = runs(func(context.Context, []string) int {
		if err := launcher.WorkspaceRead(cover(), *microVM, *dir, *issue, time.Duration(*budget)*time.Millisecond, *allHeads, *mergedHeads, stdout); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	})
	return cmd
}

const packRefsUsage = "usage: legion launcher pack-refs --roles-dir <dir> [--home <dir>] [--home-mounts <dir>] [--fixed-root <dir>] [--microvm] --reviews-dir <dir> --clone <dir> --status-fd <n> -- <git argv…> (the init of the namespaces the git lock sweep's pack runs git in, which the launcher starts: run by hand, it refuses unless it is the init of a PID namespace of its own, or with --microvm unless it runs in the one-uid user namespace the launcher's clone makes)"

// newPackRefsCommand is `legion launcher pack-refs`, the launcher's fourth hidden subcommand: the
// init of the user, mount, PID and IPC namespaces, or in a microVM pod the user, mount and IPC
// namespaces, the git lock sweep's pack of the clone's loose refs runs git in, built over the
// cover a role's namespace is built over, where every path a role's namespace covers — the roles
// directory with every role's credentials among them, and the pod's shared config home — and the
// volume's reviews directory (--reviews-dir) are each an empty filesystem of its own, and git runs
// in the role's own unprivileged user namespace nested in it, so a link a role planted in the
// clone reaches no file the role could not read itself and writes no reviewer's clone, and git can
// neither unmount nor remount a cover (launcher.PackRefs). It starts git, the argv after --, as
// its child in the clone, passes the stop's signals on to it, and reports git's own wait status on
// the launcher's pipe, --status-fd. git's output is stdout and stderr as this process was given
// them, which the launcher reads. --microvm tells it the pod runs in a GKE Sandbox microVM, which
// changes its namespaces' cover at /proc and the check below, as it does the workspace read's.
//
// Run by hand in the container it refuses before it starts anything: it is not the init of a PID
// namespace of its own, or, with --microvm, its user namespace is not the one-uid namespace the
// launcher's clone makes. Every refusal, its usage's included, is a failure before git started, so
// it exits launcher.PackRefsSetupFailedExit, the one status the launcher reads as a pack that did
// not start. Its own lines pass the URL rule; git's output reaches the launcher as written.
func newPackRefsCommand(stdout, stderr io.Writer) *cobra.Command {
	own := redact.Writer(stderr)
	cmd := &cobra.Command{
		Use:    strings.TrimPrefix(packRefsUsage, "usage: legion launcher "),
		Short:  "the init of the namespaces the git lock sweep's pack runs git in (the launcher runs it, never a person)",
		Hidden: true,
	}
	flags := cmd.Flags()
	// The same registration role-init, the deleter and the workspace read make, so the pack's
	// namespace is told the cover whole, and the pod's sandbox by the one name they are told it by.
	cover := launcher.RoleCoverFlags(flags)
	microVM := flags.Bool(launcher.MicroVMFlag, false, launcher.MicroVMFlagUsage)
	reviews := flags.String("reviews-dir", "", "the volume's reviews directory to cover, an absolute path")
	clone := flags.String("clone", "", "the clone git runs in, an absolute path")
	statusFD := flags.Int("status-fd", 0, "the descriptor to report git's own wait status on")
	cmd.SetFlagErrorFunc(func(_ *cobra.Command, err error) error {
		fmt.Fprintf(own, "legion launcher pack-refs: %v\n%s\n", err, packRefsUsage)
		return exitCode(launcher.PackRefsSetupFailedExit)
	})
	cmd.RunE = runs(func(_ context.Context, args []string) int {
		argv, err := afterDash(cmd, args)
		if err != nil || len(argv) == 0 {
			if err != nil {
				fmt.Fprintf(own, "legion launcher pack-refs: %v\n", err)
			}
			fmt.Fprintln(own, packRefsUsage)
			return launcher.PackRefsSetupFailedExit
		}
		if err := launcher.PackRefs(launcher.PackRefsConfig{
			RoleCover: cover(), ReviewsDir: *reviews, Clone: *clone, StatusFD: *statusFD,
			Argv: argv, MicroVM: *microVM, Stdout: stdout, Stderr: stderr,
		}); err != nil {
			fmt.Fprintln(own, err)
			return launcher.PackRefsSetupFailedExit
		}
		return 0
	})
	return cmd
}
